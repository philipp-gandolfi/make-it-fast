// Command bench measures the order-pipeline designs against a PostgreSQL
// server and checks, after every run, that the database holds exactly what
// the clients were told.
//
//	go run ./cmd/bench -profile quick
//
// Profiles: verify (seconds, used by CI), quick (about two minutes) and
// full (seven paired runs per comparison, about twelve minutes).
//
// The server is read from -dsn, else from PGURL. The benchmark works in its
// own schema, which it creates at the start and drops at the end.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "github.com/lib/pq"

	"github.com/philipp-gandolfi/make-it-fast/modules/order-pipeline/reserve"
)

const defaultDSN = "postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable"

type variant struct {
	Key    string
	Design reserve.Design
}

var (
	rowByRow = variant{"row-by-row", reserve.RowByRow}
	oneCall  = variant{"one-call", reserve.OneCall}
	batched  = variant{"batched", reserve.Batched}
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
	Comparison     string  `json:"comparison"`
	Pair           int     `json:"pair"`
	RanFirst       bool    `json:"ran_first"`
	Variant        string  `json:"variant"`
	Orders         int64   `json:"orders"`
	Accepted       int64   `json:"accepted"`
	Seconds        float64 `json:"seconds"`
	OrdersPerSec   float64 `json:"orders_per_sec"`
	P50Micros      float64 `json:"latency_p50_us"`
	P99Micros      float64 `json:"latency_p99_us"`
	MaxMicros      float64 `json:"latency_max_us"`
	RoundTrips     float64 `json:"round_trips_per_order"`
	TxPer1k        float64 `json:"transactions_per_1000_orders"`
	OrdersPerTx    float64 `json:"orders_per_transaction"`
	MaxBatch       int     `json:"max_orders_per_transaction"`
	WALBytesPerOrd float64 `json:"wal_bytes_per_order"`
	WALSyncsPer1k  float64 `json:"wal_syncs_per_1000_orders"` // -1 if the server does not report it
	CPUMsPer1k     float64 `json:"machine_cpu_ms_per_1000_orders"`
	Verified       bool    `json:"verified"`
}

type environment struct {
	Date            string            `json:"date_utc"`
	Profile         string            `json:"profile"`
	Pairs           int               `json:"pairs_per_comparison"`
	GoVersion       string            `json:"go_version"`
	OS              string            `json:"os"`
	Arch            string            `json:"arch"`
	Kernel          string            `json:"kernel"`
	CPU             string            `json:"cpu"`
	CPUs            int               `json:"cpus"`
	Server          string            `json:"server_version"`
	Settings        map[string]string `json:"server_settings"`
	Host            string            `json:"server_host"`
	CommitP50Micros float64           `json:"commit_probe_p50_us"`
	CommitP99Micros float64           `json:"commit_probe_p99_us"`
	Checkpoint      bool              `json:"checkpoint_before_each_run"`
	Commit          string            `json:"commit,omitempty"`
}

type report struct {
	Environment environment  `json:"environment"`
	Comparisons []comparison `json:"comparisons"`
	Runs        []runResult  `json:"runs"`
}

var settingNames = []string{
	"synchronous_commit", "fsync", "wal_sync_method", "full_page_writes",
	"commit_delay", "shared_buffers", "max_connections", "wal_level",
}

func main() {
	profileName := flag.String("profile", "quick", "verify, quick or full")
	dsn := flag.String("dsn", "", "PostgreSQL URL (default: $PGURL, else "+defaultDSN+")")
	schema := flag.String("schema", "make_it_fast_order_pipeline", "schema the benchmark creates and drops")
	outDir := flag.String("out", filepath.Join("results", "runs"), "directory for the result files")
	render := flag.String("summarize", "", "print the summary of an earlier run's JSON file and exit")
	flag.Parse()

	if *render != "" {
		raw, err := os.ReadFile(*render)
		if err != nil {
			fatalf("%v", err)
		}
		var rep report
		if err := json.Unmarshal(raw, &rep); err != nil {
			fatalf("%s: %v", *render, err)
		}
		fmt.Print(summarize(rep))
		return
	}

	p, ok := profiles[*profileName]
	if !ok {
		fatalf("unknown profile %q (use verify, quick or full)", *profileName)
	}
	if *dsn == "" {
		*dsn = os.Getenv("PGURL")
	}
	if *dsn == "" {
		*dsn = defaultDSN
	}
	if err := os.MkdirAll(*outDir, 0o755); err != nil {
		fatalf("%v", err)
	}
	ctx := context.Background()

	admin, err := sql.Open("postgres", *dsn)
	if err == nil {
		err = admin.PingContext(ctx)
	}
	if err != nil {
		fatalf("cannot reach PostgreSQL (set -dsn or PGURL): %v", err)
	}
	defer admin.Close()
	if _, err := admin.ExecContext(ctx, `DROP SCHEMA IF EXISTS `+*schema+` CASCADE`); err != nil {
		fatalf("%v", err)
	}
	if _, err := admin.ExecContext(ctx, `CREATE SCHEMA `+*schema); err != nil {
		fatalf("%v", err)
	}
	defer admin.ExecContext(ctx, `DROP SCHEMA IF EXISTS `+*schema+` CASCADE`)

	schemaDSN := withSearchPath(*dsn, *schema)
	setup := openPool(schemaDSN, 2)
	if err := reserve.Install(ctx, setup); err != nil {
		fatalf("install schema: %v", err)
	}

	env := probeEnvironment(ctx, setup, *profileName, p.Pairs, *dsn)
	setup.Close()
	fmt.Fprintf(os.Stderr, "machine: %s · %d CPUs · %s %s\n", env.CPU, env.CPUs, env.OS, env.Kernel)
	fmt.Fprintf(os.Stderr, "server:  PostgreSQL %s on %s · synchronous_commit=%s · wal_sync_method=%s\n",
		env.Server, env.Host, env.Settings["synchronous_commit"], env.Settings["wal_sync_method"])
	fmt.Fprintf(os.Stderr, "commit probe: p50 %s, p99 %s\n", fmtLatency(env.CommitP50Micros), fmtLatency(env.CommitP99Micros))
	if env.Settings["synchronous_commit"] != "on" || env.Settings["fsync"] != "on" {
		fmt.Fprintln(os.Stderr, "warning: commits are not synced to disk on this server (synchronous_commit or fsync is off).")
		fmt.Fprintln(os.Stderr, "         Every design then promises less than the contract, and the comparison changes.")
	}
	if env.CommitP50Micros < 20 {
		fmt.Fprintln(os.Stderr, "warning: commits look almost free here (tmpfs or a cache that ignores flushes).")
	}
	if !env.Checkpoint {
		fmt.Fprintln(os.Stderr, "note: no permission for CHECKPOINT; runs start without a fresh checkpoint.")
	}

	sat := scenario{Kind: "saturated", Clients: p.Clients, Seconds: p.Duration.Seconds(), duration: p.Duration}
	light := scenario{Kind: "light", Rate: p.Rate, Seconds: p.Duration.Seconds(), duration: p.Duration}
	comps := []comparison{
		{Key: "step1-saturated", Title: "Step 1 · round trips · " + sat.label(), Scenario: sat, before: rowByRow, after: oneCall},
		{Key: "step2-saturated", Title: "Step 2 · commits · " + sat.label(), Scenario: sat, before: oneCall, after: batched},
		{Key: "overall-saturated", Title: "Both steps · " + sat.label(), Scenario: sat, before: rowByRow, after: batched},
		{Key: "overall-light", Title: "Both steps · " + light.label(), Scenario: light, before: rowByRow, after: batched},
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
				r, err := runOnce(ctx, admin, schemaDSN, env.Checkpoint, v, c.Scenario)
				if err != nil {
					fatalf("%s, pair %d, %s: %v", c.Key, pair, v.Key, err)
				}
				r.Comparison, r.Pair, r.RanFirst = c.Key, pair, j == 0
				runs = append(runs, r)
				fmt.Fprintf(os.Stderr, "  pair %d/%d  %-10s %8.0f orders/s  p50 %-9s p99 %-9s %5.2f round trips/order  %6.1f orders/tx  verified\n",
					pair, p.Pairs, v.Key, r.OrdersPerSec, fmtLatency(r.P50Micros), fmtLatency(r.P99Micros), r.RoundTrips, r.OrdersPerTx)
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

func runOnce(ctx context.Context, admin *sql.DB, schemaDSN string, checkpoint bool, v variant, sc scenario) (runResult, error) {
	setup := openPool(schemaDSN, 2)
	defer setup.Close()
	if err := reserve.Reset(ctx, setup); err != nil {
		return runResult{}, err
	}
	if checkpoint {
		if _, err := admin.ExecContext(ctx, `CHECKPOINT`); err != nil {
			return runResult{}, err
		}
	}
	before, err := readWAL(ctx, admin)
	if err != nil {
		return runResult{}, err
	}

	clients := sc.Clients
	if sc.Kind == "light" {
		clients = 64
	}
	pool := openPool(schemaDSN, clients)
	r, err := reserve.New(ctx, pool, v.Design)
	if err != nil {
		pool.Close()
		return runResult{}, err
	}

	runtime.GC()
	cpu0, cpuOK := machineCPU()
	start := time.Now()
	var res loadResult
	if sc.Kind == "saturated" {
		res, err = closedLoop(ctx, r, sc.Clients, start.Add(sc.duration))
	} else {
		res, err = openLoop(ctx, r, sc.Rate, sc.duration, start)
	}
	elapsed := time.Since(start)
	cpu1, _ := machineCPU()
	if cerr := r.Close(); err == nil {
		err = cerr
	}
	pool.Close() // the server backends exit and report their WAL statistics
	if err != nil {
		return runResult{}, err
	}

	after, err := readWAL(ctx, admin)
	if err != nil {
		return runResult{}, err
	}

	st := r.Stats()
	n := int64(len(res.decisions))
	if n == 0 || st.Orders != n {
		return runResult{}, fmt.Errorf("%d orders decided, reserver counted %d", n, st.Orders)
	}
	var accepted []reserve.Order
	for _, d := range res.decisions {
		o := reserve.MakeOrder(d.id)
		if d.accepted != reserve.ExpectAccepted(o) {
			return runResult{}, fmt.Errorf("order %d: accepted=%v, but the workload says %v", d.id, d.accepted, !d.accepted)
		}
		if d.accepted {
			accepted = append(accepted, o)
		}
	}
	if err := reserve.Verify(ctx, setup, accepted); err != nil {
		return runResult{}, err
	}

	lat := res.latencies
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	out := runResult{
		Variant:        v.Key,
		Orders:         n,
		Accepted:       int64(len(accepted)),
		Seconds:        elapsed.Seconds(),
		OrdersPerSec:   float64(n) / elapsed.Seconds(),
		P50Micros:      micros(percentile(lat, 0.50)),
		P99Micros:      micros(percentile(lat, 0.99)),
		MaxMicros:      micros(lat[len(lat)-1]),
		RoundTrips:     float64(st.RoundTrips) / float64(n),
		TxPer1k:        1000 * float64(st.Transactions) / float64(n),
		OrdersPerTx:    float64(n) / float64(st.Transactions),
		MaxBatch:       st.MaxBatch,
		WALBytesPerOrd: float64(after.bytes-before.bytes) / float64(n),
		WALSyncsPer1k:  -1,
		CPUMsPer1k:     -1,
		Verified:       true,
	}
	if before.syncs >= 0 && after.syncs >= 0 {
		out.WALSyncsPer1k = 1000 * float64(after.syncs-before.syncs) / float64(n)
	}
	if cpuOK {
		out.CPUMsPer1k = float64((cpu1 - cpu0).Microseconds()) / float64(n)
	}
	return out, nil
}

type decision struct {
	id       uint64
	accepted bool
}

type loadResult struct {
	latencies []time.Duration
	decisions []decision
}

// closedLoop: every client sends its next order as soon as the previous one
// is decided, until the deadline. This finds the maximum throughput.
func closedLoop(ctx context.Context, r reserve.Reserver, clients int, deadline time.Time) (loadResult, error) {
	var nextID atomic.Uint64
	lat := make([][]time.Duration, clients)
	dec := make([][]decision, clients)
	errs := make(chan error, clients)
	var wg sync.WaitGroup
	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			for time.Now().Before(deadline) {
				id := nextID.Add(1)
				t0 := time.Now()
				ok, err := r.Reserve(ctx, reserve.MakeOrder(id))
				if err != nil {
					errs <- fmt.Errorf("order %d: %w", id, err)
					return
				}
				lat[c] = append(lat[c], time.Since(t0))
				dec[c] = append(dec[c], decision{id, ok})
			}
		}(c)
	}
	wg.Wait()
	close(errs)
	if err := <-errs; err != nil {
		return loadResult{}, err
	}
	var out loadResult
	for c := 0; c < clients; c++ {
		out.latencies = append(out.latencies, lat[c]...)
		out.decisions = append(out.decisions, dec[c]...)
	}
	return out, nil
}

// openLoop: orders arrive on a fixed schedule, whether or not earlier ones
// are done. Latency is measured from the scheduled arrival, so waiting in a
// backlog counts.
func openLoop(ctx context.Context, r reserve.Reserver, rate float64, d time.Duration, start time.Time) (loadResult, error) {
	interval := time.Duration(float64(time.Second) / rate)
	n := int(d / interval)
	lat := make([]time.Duration, n)
	dec := make([]decision, n)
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
			ok, err := r.Reserve(ctx, reserve.MakeOrder(id))
			if err != nil {
				errs <- fmt.Errorf("order %d: %w", id, err)
				return
			}
			lat[i] = time.Since(scheduled)
			dec[i] = decision{id, ok}
		}(i, scheduled)
	}
	wg.Wait()
	close(errs)
	if err := <-errs; err != nil {
		return loadResult{}, err
	}
	return loadResult{latencies: lat, decisions: dec}, nil
}

type walCounters struct {
	bytes int64
	syncs int64 // -1 if unknown
}

// readWAL reads the WAL position and the server's count of WAL syncs. The
// sync counter is reported by server processes with a delay of up to a
// second, so it waits that long first.
func readWAL(ctx context.Context, db *sql.DB) (walCounters, error) {
	time.Sleep(1200 * time.Millisecond)
	var w walCounters
	if err := db.QueryRowContext(ctx, `SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::bigint`).Scan(&w.bytes); err != nil {
		return w, err
	}
	w.syncs = -1
	if err := db.QueryRowContext(ctx, `SELECT wal_sync FROM pg_stat_wal`).Scan(&w.syncs); err != nil {
		// PostgreSQL 18 moved the counter to pg_stat_io.
		if err := db.QueryRowContext(ctx, `SELECT coalesce(sum(fsyncs), 0)::bigint FROM pg_stat_io WHERE object = 'wal'`).Scan(&w.syncs); err != nil {
			w.syncs = -1
		}
	}
	return w, nil
}

func probeEnvironment(ctx context.Context, db *sql.DB, profileName string, pairs int, dsn string) environment {
	kernel, cpu := platformInfo()
	env := environment{
		Date:      time.Now().UTC().Format(time.RFC3339),
		Profile:   profileName,
		Pairs:     pairs,
		GoVersion: runtime.Version(),
		OS:        runtime.GOOS,
		Arch:      runtime.GOARCH,
		Kernel:    kernel,
		CPU:       cpu,
		CPUs:      runtime.NumCPU(),
		Settings:  map[string]string{},
	}
	if u, err := url.Parse(dsn); err == nil {
		env.Host = u.Hostname()
	}
	if out, err := exec.Command("git", "rev-parse", "--short", "HEAD").Output(); err == nil {
		env.Commit = strings.TrimSpace(string(out))
	}
	db.QueryRowContext(ctx, `SHOW server_version`).Scan(&env.Server)
	for _, name := range settingNames {
		var v string
		if err := db.QueryRowContext(ctx, `SELECT current_setting($1)`, name).Scan(&v); err == nil {
			env.Settings[name] = v
		}
	}
	_, err := db.ExecContext(ctx, `CHECKPOINT`)
	env.Checkpoint = err == nil
	env.CommitP50Micros, env.CommitP99Micros = probeCommits(ctx, db)
	return env
}

// probeCommits times 300 one-row commits: the price of one durable commit
// on this server, including the round trip.
func probeCommits(ctx context.Context, db *sql.DB) (p50, p99 float64) {
	if _, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS commit_probe (n int)`); err != nil {
		return 0, 0
	}
	defer db.ExecContext(ctx, `DROP TABLE IF EXISTS commit_probe`)
	var lat []time.Duration
	for i := 0; i < 300; i++ {
		t0 := time.Now()
		if _, err := db.ExecContext(ctx, `INSERT INTO commit_probe VALUES ($1)`, i); err != nil {
			return 0, 0
		}
		lat = append(lat, time.Since(t0))
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	return micros(percentile(lat, 0.50)), micros(percentile(lat, 0.99))
}

func withSearchPath(dsn, schema string) string {
	u, err := url.Parse(dsn)
	if err != nil {
		fatalf("cannot parse the PostgreSQL URL: %v", err)
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	return u.String()
}

func openPool(dsn string, size int) *sql.DB {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		fatalf("%v", err)
	}
	db.SetMaxOpenConns(size)
	db.SetMaxIdleConns(size)
	return db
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
