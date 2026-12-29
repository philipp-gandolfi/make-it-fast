// Command bench measures the order-log designs on this machine and checks,
// after every run, that each acknowledged order is on disk exactly once.
//
//	go run ./cmd/bench -profile quick
//
// Profiles: verify (seconds, used by CI), quick (about a minute) and
// full (seven paired runs per comparison, about seven minutes).
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/philipp-gandolfi/make-it-fast/modules/order-log/orderlog"
)

type variant struct {
	Key         string
	Description string
	Design      orderlog.Design
	Format      orderlog.Format
}

var (
	baseline    = variant{"baseline", "fsync per order, JSON", orderlog.SyncEach, orderlog.JSON}
	groupJSON   = variant{"group-json", "group commit, JSON", orderlog.GroupCommit, orderlog.JSON}
	groupBinary = variant{"group-binary", "group commit, binary", orderlog.GroupCommit, orderlog.Binary}
)

type scenario struct {
	Kind     string  `json:"kind"` // "saturated" or "light"
	Clients  int     `json:"clients,omitempty"`
	Rate     float64 `json:"rate_per_sec,omitempty"`
	Seconds  float64 `json:"seconds"`
	duration time.Duration
}

func (s scenario) label() string {
	if s.Kind == "saturated" {
		return fmt.Sprintf("saturated, %d concurrent clients", s.Clients)
	}
	return fmt.Sprintf("light load, %.0f orders/s", s.Rate)
}

type comparison struct {
	Key      string   `json:"key"`
	Title    string   `json:"title"`
	Scenario scenario `json:"scenario"`
	Before   string   `json:"before"`
	After    string   `json:"after"`
	before   variant
	after    variant
}

type profile struct {
	Pairs    int
	Duration time.Duration
	Clients  int
	Rate     float64
}

var profiles = map[string]profile{
	"verify": {Pairs: 1, Duration: 1 * time.Second, Clients: 16, Rate: 50},
	"quick":  {Pairs: 1, Duration: 4 * time.Second, Clients: 64, Rate: 100},
	"full":   {Pairs: 7, Duration: 10 * time.Second, Clients: 64, Rate: 100},
}

type runResult struct {
	Comparison   string  `json:"comparison"`
	Pair         int     `json:"pair"`
	RanFirst     bool    `json:"ran_first"`
	Variant      string  `json:"variant"`
	Orders       int64   `json:"orders"`
	Seconds      float64 `json:"seconds"`
	OrdersPerSec float64 `json:"orders_per_sec"`
	P50Micros    float64 `json:"latency_p50_us"`
	P99Micros    float64 `json:"latency_p99_us"`
	MaxMicros    float64 `json:"latency_max_us"`
	Fsyncs       int64   `json:"fsyncs"`
	FsyncsPer1k  float64 `json:"fsyncs_per_1000_orders"`
	CPUMsPer1k   float64 `json:"cpu_ms_per_1000_orders"`
	BytesPerOrd  float64 `json:"bytes_per_order"`
	AvgBatch     float64 `json:"avg_orders_per_fsync"`
	MaxBatch     int     `json:"max_orders_per_fsync"`
	Verified     bool    `json:"verified"`
}

type environment struct {
	Date           string  `json:"date_utc"`
	Profile        string  `json:"profile"`
	Pairs          int     `json:"pairs_per_comparison"`
	GoVersion      string  `json:"go_version"`
	OS             string  `json:"os"`
	Arch           string  `json:"arch"`
	Kernel         string  `json:"kernel"`
	CPU            string  `json:"cpu"`
	CPUs           int     `json:"cpus"`
	Filesystem     string  `json:"filesystem"`
	DataDir        string  `json:"data_dir"`
	FsyncP50Micros float64 `json:"fsync_probe_p50_us"`
	FsyncP99Micros float64 `json:"fsync_probe_p99_us"`
	Commit         string  `json:"commit,omitempty"`
}

type report struct {
	Environment environment  `json:"environment"`
	Comparisons []comparison `json:"comparisons"`
	Runs        []runResult  `json:"runs"`
}

func selectProfile(name string, clients int) (profile, error) {
	p, ok := profiles[name]
	if !ok {
		return profile{}, fmt.Errorf("unknown profile %q (use verify, quick or full)", name)
	}
	if clients < 0 {
		return profile{}, fmt.Errorf("-clients must be non-negative")
	}
	if clients > 0 {
		p.Clients = clients
	}
	return p, nil
}

func main() {
	profileName := flag.String("profile", "quick", "verify, quick or full")
	clients := flag.Int("clients", 0, "concurrent clients for saturated runs (0 keeps the profile default)")
	dataDir := flag.String("dir", ".benchdata", "directory for the log files (use a real disk, not tmpfs)")
	outDir := flag.String("out", filepath.Join("results", "runs"), "directory for the result files")
	flag.Parse()

	p, err := selectProfile(*profileName, *clients)
	if err != nil {
		fatalf("%v", err)
	}
	for _, d := range []string{*dataDir, *outDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			fatalf("%v", err)
		}
	}

	env := probeEnvironment(*profileName, p.Pairs, *dataDir)
	fmt.Fprintf(os.Stderr, "machine: %s · %d CPUs · %s %s · %s\n", env.CPU, env.CPUs, env.OS, env.Kernel, env.Filesystem)
	fmt.Fprintf(os.Stderr, "fsync probe: p50 %s, p99 %s\n", fmtLatency(env.FsyncP50Micros), fmtLatency(env.FsyncP99Micros))
	if env.Filesystem == "tmpfs" || env.FsyncP50Micros < 20 {
		fmt.Fprintln(os.Stderr, "warning: fsync looks almost free here (tmpfs or a cache that ignores flushes).")
		fmt.Fprintln(os.Stderr, "         The numbers will understate what group commit does on a real disk. Use -dir on a real disk.")
	}

	sat := scenario{Kind: "saturated", Clients: p.Clients, Seconds: p.Duration.Seconds(), duration: p.Duration}
	light := scenario{Kind: "light", Rate: p.Rate, Seconds: p.Duration.Seconds(), duration: p.Duration}
	comps := []comparison{
		{Key: "step1-saturated", Title: "Step 1 · commit strategy · " + sat.label(), Scenario: sat, before: baseline, after: groupJSON},
		{Key: "step1-light", Title: "Step 1 · commit strategy · " + light.label(), Scenario: light, before: baseline, after: groupJSON},
		{Key: "step2-saturated", Title: "Step 2 · record format · " + sat.label(), Scenario: sat, before: groupJSON, after: groupBinary},
	}

	var runs []runResult
	for i := range comps {
		c := &comps[i]
		c.Before, c.After = c.before.Key, c.after.Key
		fmt.Fprintf(os.Stderr, "\n%s\n", c.Title)
		for pair := 1; pair <= p.Pairs; pair++ {
			order := []variant{c.before, c.after}
			if pair%2 == 0 {
				order = []variant{c.after, c.before}
			}
			for j, v := range order {
				r, err := runOnce(*dataDir, v, c.Scenario)
				if err != nil {
					fatalf("%s, pair %d: %v", c.Key, pair, err)
				}
				r.Comparison, r.Pair, r.RanFirst = c.Key, pair, j == 0
				runs = append(runs, r)
				fmt.Fprintf(os.Stderr, "  pair %d/%d  %-13s %9.0f orders/s  p50 %-9s p99 %-9s %6.1f orders/fsync  verified\n",
					pair, p.Pairs, v.Key, r.OrdersPerSec, fmtLatency(r.P50Micros), fmtLatency(r.P99Micros), r.AvgBatch)
			}
		}
	}

	rep := report{Environment: env, Comparisons: comps, Runs: runs}
	stamp := time.Now().UTC().Format("20060102-150405")
	base := filepath.Join(*outDir, *profileName+"-"+stamp)
	raw, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		fatalf("%v", err)
	}
	if err := os.WriteFile(base+".json", raw, 0o644); err != nil {
		fatalf("%v", err)
	}
	md := summarize(rep)
	if err := os.WriteFile(base+".md", []byte(md), 0o644); err != nil {
		fatalf("%v", err)
	}
	fmt.Println(md)
	fmt.Fprintf(os.Stderr, "raw results: %s.json\nsummary:     %s.md\n", base, base)
}

// makeOrder derives every field from the ID, so any run can be checked
// against the data it should have written.
func makeOrder(id uint64) orderlog.Order {
	x := id * 0x9E3779B97F4A7C15
	return orderlog.Order{
		ID:         id,
		CustomerID: uint32(x>>40)%50_000 + 1,
		SKU:        uint32(x>>20)%20_000 + 1,
		Quantity:   uint32(x%10) + 1,
		PriceCents: (x>>8)%100_000 + 99,
		CreatedAt:  1_765_000_000_000_000_000 + int64(id),
	}
}

func runOnce(dir string, v variant, sc scenario) (runResult, error) {
	path := filepath.Join(dir, fmt.Sprintf("%s-%d.log", v.Key, time.Now().UnixNano()))
	defer os.Remove(path)
	l, err := orderlog.Open(path, v.Design, v.Format)
	if err != nil {
		return runResult{}, err
	}

	runtime.GC()
	cpu0 := cpuTime()
	start := time.Now()
	var lat []time.Duration
	var acked []uint64
	if sc.Kind == "saturated" {
		lat, acked, err = closedLoop(l, sc.Clients, start.Add(sc.duration))
	} else {
		lat, acked, err = openLoop(l, sc.Rate, sc.duration, start)
	}
	elapsed := time.Since(start)
	cpu := cpuTime() - cpu0
	if cerr := l.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return runResult{}, err
	}

	st := l.Stats()
	n := int64(len(acked))
	if n == 0 || st.Records != n {
		return runResult{}, fmt.Errorf("%s: %d acknowledged, log counted %d", v.Key, n, st.Records)
	}
	if err := verify(path, v.Format, acked); err != nil {
		return runResult{}, fmt.Errorf("%s: %w", v.Key, err)
	}

	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	return runResult{
		Variant:      v.Key,
		Orders:       n,
		Seconds:      elapsed.Seconds(),
		OrdersPerSec: float64(n) / elapsed.Seconds(),
		P50Micros:    micros(percentile(lat, 0.50)),
		P99Micros:    micros(percentile(lat, 0.99)),
		MaxMicros:    micros(lat[len(lat)-1]),
		Fsyncs:       st.Syncs,
		FsyncsPer1k:  1000 * float64(st.Syncs) / float64(n),
		CPUMsPer1k:   float64(cpu.Microseconds()) / float64(n),
		BytesPerOrd:  float64(st.Bytes) / float64(n),
		AvgBatch:     float64(n) / float64(st.Syncs),
		MaxBatch:     st.MaxBatch,
		Verified:     true,
	}, nil
}

// closedLoop: every client sends its next order as soon as the previous one
// is acknowledged, until the deadline. This finds the maximum throughput.
func closedLoop(l orderlog.Log, clients int, deadline time.Time) ([]time.Duration, []uint64, error) {
	var nextID atomic.Uint64
	lat := make([][]time.Duration, clients)
	ids := make([][]uint64, clients)
	errs := make(chan error, clients)
	var wg sync.WaitGroup
	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			for time.Now().Before(deadline) {
				id := nextID.Add(1)
				t0 := time.Now()
				if err := l.Append(makeOrder(id)); err != nil {
					errs <- err
					return
				}
				lat[c] = append(lat[c], time.Since(t0))
				ids[c] = append(ids[c], id)
			}
		}(c)
	}
	wg.Wait()
	close(errs)
	if err := <-errs; err != nil {
		return nil, nil, err
	}
	var allLat []time.Duration
	var allIDs []uint64
	for c := 0; c < clients; c++ {
		allLat = append(allLat, lat[c]...)
		allIDs = append(allIDs, ids[c]...)
	}
	return allLat, allIDs, nil
}

// openLoop: orders arrive on a fixed schedule, whether or not earlier ones
// are done. Latency is measured from the scheduled arrival, so waiting in a
// backlog counts.
func openLoop(l orderlog.Log, rate float64, d time.Duration, start time.Time) ([]time.Duration, []uint64, error) {
	interval := time.Duration(float64(time.Second) / rate)
	n := int(d / interval)
	lat := make([]time.Duration, n)
	ids := make([]uint64, n)
	errs := make(chan error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		scheduled := start.Add(time.Duration(i) * interval)
		if wait := time.Until(scheduled); wait > 0 {
			time.Sleep(wait)
		}
		wg.Add(1)
		go func(i int, scheduled time.Time) {
			defer wg.Done()
			id := uint64(i + 1)
			if err := l.Append(makeOrder(id)); err != nil {
				errs <- err
				return
			}
			lat[i] = time.Since(scheduled)
			ids[i] = id
		}(i, scheduled)
	}
	wg.Wait()
	close(errs)
	if err := <-errs; err != nil {
		return nil, nil, err
	}
	return lat, ids, nil
}

// verify reads the log back: every acknowledged order must be there once,
// unchanged, and nothing else may be there.
func verify(path string, f orderlog.Format, acked []uint64) error {
	got, err := orderlog.ReadFile(path, f)
	if err != nil {
		return err
	}
	if len(got) != len(acked) {
		return fmt.Errorf("log holds %d orders, %d were acknowledged", len(got), len(acked))
	}
	want := make(map[uint64]bool, len(acked))
	for _, id := range acked {
		want[id] = true
	}
	for _, o := range got {
		if !want[o.ID] {
			return fmt.Errorf("order %d is on disk twice or was never acknowledged", o.ID)
		}
		delete(want, o.ID)
		if o != makeOrder(o.ID) {
			return fmt.Errorf("order %d changed on disk", o.ID)
		}
	}
	return nil
}

func probeEnvironment(profileName string, pairs int, dir string) environment {
	abs, _ := filepath.Abs(dir)
	kernel, cpu := platformInfo()
	env := environment{
		Date:       time.Now().UTC().Format(time.RFC3339),
		Profile:    profileName,
		Pairs:      pairs,
		GoVersion:  runtime.Version(),
		OS:         runtime.GOOS,
		Arch:       runtime.GOARCH,
		Kernel:     kernel,
		CPU:        cpu,
		CPUs:       runtime.NumCPU(),
		Filesystem: filesystemType(dir),
		DataDir:    abs,
	}
	if out, err := exec.Command("git", "rev-parse", "--short", "HEAD").Output(); err == nil {
		env.Commit = strings.TrimSpace(string(out))
	}
	env.FsyncP50Micros, env.FsyncP99Micros = probeFsync(dir)
	return env
}

// probeFsync times 300 small write+fsync pairs in dir.
func probeFsync(dir string) (p50, p99 float64) {
	path := filepath.Join(dir, fmt.Sprintf("fsync-probe-%d", time.Now().UnixNano()))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return 0, 0
	}
	defer os.Remove(path)
	defer f.Close()
	rec := make([]byte, 64)
	var lat []time.Duration
	for i := 0; i < 300; i++ {
		t0 := time.Now()
		if _, err := f.Write(rec); err != nil {
			return 0, 0
		}
		if err := f.Sync(); err != nil {
			return 0, 0
		}
		lat = append(lat, time.Since(t0))
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	return micros(percentile(lat, 0.50)), micros(percentile(lat, 0.99))
}

func percentile(sorted []time.Duration, q float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	i := int(math.Ceil(q*float64(len(sorted)))) - 1
	if i < 0 {
		i = 0
	}
	if i >= len(sorted) {
		i = len(sorted) - 1
	}
	return sorted[i]
}

func micros(d time.Duration) float64 { return float64(d.Nanoseconds()) / 1000 }

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "bench: "+format+"\n", args...)
	os.Exit(1)
}
