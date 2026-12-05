// Command bench measures the order-pipeline designs against a PostgreSQL
// server and checks, after every run, that the database holds exactly what
// the clients were told.
//
//	go run ./cmd/bench -profile quick
//
// Profiles: verify (seconds, used by CI), quick (about four minutes) and
// full (the reference run, about half an hour).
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

// adminApp names the benchmark's control session on the server.
const adminApp = "mif-op-admin"

// ---- what to run ----

type variant struct {
	Key     string `json:"key"`
	Design  string `json:"design"`
	Pool    int    `json:"pool_connections"`
	Writers int    `json:"writers,omitempty"`
	design  reserve.Design
}

func rowByRow(pool int) variant {
	return variant{Key: "row-by-row", Design: "row-by-row", Pool: pool, design: reserve.RowByRow}
}

func oneCall(pool int) variant {
	return variant{Key: "one-call", Design: "one-call", Pool: pool, design: reserve.OneCall}
}

func batched(writers int) variant {
	key := "batched"
	if writers > 1 {
		key = fmt.Sprintf("batched, %d writers", writers)
	}
	return variant{Key: key, Design: "batched", Pool: writers, Writers: writers, design: reserve.Batched}
}

// withPool names a variant by its pool size, for the pool sweep.
func withPool(v variant) variant {
	v.Key = fmt.Sprintf("%s, pool %d", v.Design, v.Pool)
	return v
}

// openPoolSize is the pool size of row-by-row and one-call under open load.
// Under closed load they get one connection per client.
const openPoolSize = 64

type scenario struct {
	Kind    string  `json:"kind"` // "closed" (saturated) or "open" (fixed arrival rate)
	Clients int     `json:"clients,omitempty"`
	Rate    float64 `json:"rate_per_sec,omitempty"`
	Seconds float64 `json:"seconds"`
}

func (s scenario) duration() time.Duration { return time.Duration(s.Seconds * float64(time.Second)) }

func (s scenario) label() string {
	if s.Kind == "closed" {
		return fmt.Sprintf("saturated, %d concurrent clients", s.Clients)
	}
	return fmt.Sprintf("open load, %s orders/s", fmtCount(s.Rate))
}

type section struct {
	Key      string    `json:"key"`
	Kind     string    `json:"kind"` // "paired": before and after, order alternating; "sweep": several settings
	Title    string    `json:"title"`
	Scenario scenario  `json:"scenario"`
	Variants []variant `json:"variants"`
	Repeats  int       `json:"repeats"`
}

type profile struct {
	Seconds   time.Duration
	Clients   int
	Light     float64   // orders/s of the light open load
	Pairs     int       // pairs per main comparison
	Rates     []float64 // open-load rates for the latency comparison
	RatePairs int
	SweepReps int // runs per setting in the sweeps; 0 skips them
}

var profiles = map[string]profile{
	"verify": {Seconds: 1 * time.Second, Clients: 16, Light: 50, Pairs: 1},
	"quick":  {Seconds: 4 * time.Second, Clients: 64, Light: 100, Pairs: 1, Rates: []float64{1000, 2000}, RatePairs: 1, SweepReps: 1},
	"full":   {Seconds: 10 * time.Second, Clients: 64, Light: 100, Pairs: 7, Rates: []float64{1000, 2000}, RatePairs: 3, SweepReps: 3},
}

func plan(p profile) []section {
	secs := p.Seconds.Seconds()
	sat := scenario{Kind: "closed", Clients: p.Clients, Seconds: secs}
	light := scenario{Kind: "open", Rate: p.Light, Seconds: secs}
	out := []section{
		{Key: "step1-saturated", Kind: "paired", Title: "Step 1 · round trips · " + sat.label(), Scenario: sat,
			Variants: []variant{rowByRow(p.Clients), oneCall(p.Clients)}, Repeats: p.Pairs},
		{Key: "step2-saturated", Kind: "paired", Title: "Step 2 · commits · " + sat.label(), Scenario: sat,
			Variants: []variant{oneCall(p.Clients), batched(1)}, Repeats: p.Pairs},
		{Key: "overall-saturated", Kind: "paired", Title: "Both steps · " + sat.label(), Scenario: sat,
			Variants: []variant{rowByRow(p.Clients), batched(1)}, Repeats: p.Pairs},
		{Key: "overall-light", Kind: "paired", Title: "Both steps · " + light.label(), Scenario: light,
			Variants: []variant{rowByRow(openPoolSize), batched(1)}, Repeats: p.Pairs},
	}
	for _, rate := range p.Rates {
		open := scenario{Kind: "open", Rate: rate, Seconds: secs}
		out = append(out, section{Key: fmt.Sprintf("overall-open-%.0f", rate), Kind: "paired", Title: "Both steps · " + open.label(),
			Scenario: open, Variants: []variant{rowByRow(openPoolSize), batched(1)}, Repeats: p.RatePairs})
	}
	if p.SweepReps > 0 {
		var pools []variant
		for _, v := range []func(int) variant{rowByRow, oneCall} {
			for _, n := range []int{8, 16, 32, 64} {
				pools = append(pools, withPool(v(n)))
			}
		}
		out = append(out,
			section{Key: "sweep-pool", Kind: "sweep", Title: "Baseline pool sizes · " + sat.label(), Scenario: sat,
				Variants: pools, Repeats: p.SweepReps},
			section{Key: "sweep-writers", Kind: "sweep", Title: "Batched writers · " + sat.label(), Scenario: sat,
				Variants: []variant{batched(1), batched(2), batched(4)}, Repeats: p.SweepReps})
	}
	return out
}

// ---- what a run measures ----

type runResult struct {
	Section  string `json:"section"`
	Repeat   int    `json:"repeat"`   // pair number, or round of a sweep
	Position int    `json:"position"` // 0 if it ran first in its pair or round
	Variant  string `json:"variant"`
	Pool     int    `json:"pool_connections"`
	Writers  int    `json:"writers,omitempty"`

	Orders       int64   `json:"orders"`
	Accepted     int64   `json:"accepted"`
	Seconds      float64 `json:"seconds"`
	OrdersPerSec float64 `json:"orders_per_sec"`
	PerSecond    []int   `json:"orders_answered_each_second"`
	P50Micros    float64 `json:"latency_p50_us"`
	P99Micros    float64 `json:"latency_p99_us"`
	MaxMicros    float64 `json:"latency_max_us"`

	RoundTrips  float64 `json:"round_trips_per_order"`
	TxPer1k     float64 `json:"transactions_per_1000_orders"`
	OrdersPerTx float64 `json:"orders_per_transaction"`
	MaxBatch    int     `json:"max_orders_per_transaction"`

	// WAL, from the end of warm-up to the last answer. Bytes come from the
	// insert position; syncs from the server's counter, read after the
	// run's sessions have exited; the breakdown from pg_walinspect (-1 if it
	// is not available).
	WALBytesPerOrd     float64              `json:"wal_bytes_per_order"`
	WALSyncsPer1k      float64              `json:"wal_syncs_per_1000_orders"` // rejected orders count as orders; -1 if unknown
	WALPageImagePerOrd float64              `json:"wal_page_image_bytes_per_order"`
	WALRowLocksPerOrd  float64              `json:"wal_row_lock_records_per_order"`
	WALRowLockBytes    float64              `json:"wal_row_lock_bytes_per_order"`
	WALRecords         map[string]walRecord `json:"wal_records,omitempty"`
	Checkpoints        int64                `json:"checkpoints_during_run"` // -1 if unknown

	// CPU time per 1,000 orders: the whole machine (without steal), the
	// benchmark process, and the run's server sessions (-1 if the server is
	// not on this machine). Steal is time the hypervisor gave elsewhere.
	CPUMsPer1k       float64 `json:"machine_cpu_ms_per_1000_orders"`
	StealMsPer1k     float64 `json:"machine_steal_ms_per_1000_orders"`
	ClientCPUMsPer1k float64 `json:"client_cpu_ms_per_1000_orders"`
	ServerCPUMsPer1k float64 `json:"server_sessions_cpu_ms_per_1000_orders"`
	MachineCPUPerSec float64 `json:"machine_cpu_seconds_per_second"`
	StealCPUPerSec   float64 `json:"machine_steal_seconds_per_second"`
	ServerCPUPerSec  float64 `json:"server_sessions_cpu_seconds_per_second"`
	ServerSessions   int     `json:"server_sessions"`

	// What the run's server sessions were doing: average number of sessions
	// per activity over the samples.
	Activity      map[string]float64 `json:"sessions_by_activity"`
	SampleRounds  int                `json:"sample_rounds"`
	OthersSampled int                `json:"samples_with_other_activity"`

	Verified bool `json:"verified"`
}

type environment struct {
	Date            string            `json:"date_utc"`
	Profile         string            `json:"profile"`
	GoVersion       string            `json:"go_version"`
	OS              string            `json:"os"`
	Arch            string            `json:"arch"`
	Kernel          string            `json:"kernel"`
	CPU             string            `json:"cpu"`
	CPUs            int               `json:"cpus"`
	Server          string            `json:"server_version"`
	Settings        map[string]string `json:"server_settings"`
	Host            string            `json:"server_host"`
	DataFilesystem  string            `json:"server_data_filesystem"`
	CommitP50Micros float64           `json:"commit_probe_p50_us"`
	CommitP99Micros float64           `json:"commit_probe_p99_us"`
	Checkpoint      bool              `json:"checkpoint_before_each_run"`
	WALInspect      bool              `json:"wal_breakdown_by_pg_walinspect"`
	ServerCPU       string            `json:"server_cpu_attribution"`
	SampleEveryMs   float64           `json:"activity_sample_every_ms"`
	IdleCPUs        float64           `json:"machine_cpu_busy_when_idle"` // -1 if not measured
	Notes           []string          `json:"method_notes"`
	Commit          string            `json:"commit,omitempty"`
	Minutes         float64           `json:"total_minutes"`
}

type report struct {
	Environment environment `json:"environment"`
	Sections    []section   `json:"sections"`
	Runs        []runResult `json:"runs"`
}

var settingNames = []string{
	"synchronous_commit", "fsync", "wal_sync_method", "full_page_writes",
	"commit_delay", "shared_buffers", "max_connections", "wal_level",
	"max_wal_size", "checkpoint_timeout", "plan_cache_mode", "autovacuum",
}

var methodNotes = []string{
	"Each run starts from the same stock: the tables are reset, vacuumed and analyzed, and the reset's server sessions are ended.",
	"Autovacuum is off for the module's tables during runs, so a vacuum cannot land in one design's measurement.",
	"Every connection runs eight warm-up orders in a transaction that is rolled back, past the five custom plans of plan_cache_mode = auto.",
	"After warm-up a CHECKPOINT is taken; the measurement window opens then and closes with the last answer.",
	"WAL bytes come from the WAL insert position at both ends of the window; page images and row-lock records from pg_walinspect over the same range.",
	"WAL syncs are read after the run's server sessions have exited, so every session has reported its count.",
	"Machine CPU is user, nice, system, irq and softirq time from /proc/stat, without steal; steal is reported separately.",
	"Server-session CPU is read per server process from /proc when the server runs on the same machine.",
	"Activity is sampled from pg_stat_activity every 20 ms during the window.",
}

// ---- main ----

type bench struct {
	admin      *sql.DB
	dsn        string // with the benchmark's schema on the search path
	walInspect string // qualified name of pg_get_wal_stats, "" if unavailable
	checkpoint bool
	seq        int
	cpuNote    string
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
	began := time.Now()

	admin, err := sql.Open("postgres", withParams(*dsn, map[string]string{"application_name": adminApp}))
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

	b := &bench{admin: admin, dsn: withParams(*dsn, map[string]string{"search_path": *schema})}
	setup := openPool(b.withTag("mif-op-install"), 2)
	if err := reserve.Install(ctx, setup); err != nil {
		fatalf("install schema: %v", err)
	}
	for _, t := range []string{"stock", "stock_initial", "orders", "reservation"} {
		if _, err := setup.ExecContext(ctx, `ALTER TABLE `+t+` SET (autovacuum_enabled = off)`); err != nil {
			fatalf("%v", err)
		}
	}
	env := probeEnvironment(ctx, setup, *profileName, *dsn)
	setup.Close()
	b.checkpoint = env.Checkpoint
	b.walInspect = installWALInspect(ctx, admin, *schema)
	env.WALInspect = b.walInspect != ""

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
	if !env.WALInspect {
		fmt.Fprintln(os.Stderr, "note: pg_walinspect is not available; WAL is not broken down by record type.")
	}

	secs := plan(p)
	var runs []runResult
	for _, sec := range secs {
		fmt.Fprintf(os.Stderr, "\n%s\n", sec.Title)
		for rep := 1; rep <= sec.Repeats; rep++ {
			order := append([]variant(nil), sec.Variants...)
			if rep%2 == 0 {
				for i, j := 0, len(order)-1; i < j; i, j = i+1, j-1 {
					order[i], order[j] = order[j], order[i]
				}
			}
			for pos, v := range order {
				r, err := b.runOnce(ctx, v, sec.Scenario)
				if err != nil {
					fatalf("%s, round %d, %s: %v", sec.Key, rep, v.Key, err)
				}
				r.Section, r.Repeat, r.Position = sec.Key, rep, pos
				runs = append(runs, r)
				fmt.Fprintf(os.Stderr, "  %d/%d  %-22s %8.0f orders/s  p50 %-9s p99 %-9s %5.2f round trips/order  %6.1f orders/tx  verified\n",
					rep, sec.Repeats, v.Key, r.OrdersPerSec, fmtLatency(r.P50Micros), fmtLatency(r.P99Micros), r.RoundTrips, r.OrdersPerTx)
			}
		}
	}
	env.ServerCPU = b.cpuNote
	env.SampleEveryMs = float64(sampleEvery) / float64(time.Millisecond)
	env.Notes = methodNotes
	env.Minutes = time.Since(began).Minutes()

	rep := report{Environment: env, Sections: secs, Runs: runs}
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

func (b *bench) withTag(tag string) string {
	return withParams(b.dsn, map[string]string{"application_name": tag})
}

// installWALInspect makes pg_get_wal_stats available, if the server ships
// pg_walinspect and the role may create it. It returns the function's
// qualified name, or "".
func installWALInspect(ctx context.Context, admin *sql.DB, schema string) string {
	if _, err := admin.ExecContext(ctx, `CREATE EXTENSION IF NOT EXISTS pg_walinspect WITH SCHEMA `+schema); err != nil {
		return ""
	}
	var ns string
	if err := admin.QueryRowContext(ctx,
		`SELECT extnamespace::regnamespace::text FROM pg_extension WHERE extname = 'pg_walinspect'`).Scan(&ns); err != nil {
		return ""
	}
	return ns + ".pg_get_wal_stats"
}

// ---- one run ----

func (b *bench) runOnce(ctx context.Context, v variant, sc scenario) (runResult, error) {
	b.seq++
	tag := fmt.Sprintf("mif-op-%d", b.seq)

	// The reset runs on its own sessions, which are then ended, so the WAL
	// syncs of the reset are counted before the window opens.
	setup := openPool(b.withTag(tag+"-reset"), 2)
	if err := reserve.Reset(ctx, setup); err != nil {
		setup.Close()
		return runResult{}, err
	}
	setup.Close()
	if err := endSessions(ctx, b.admin, tag+"-reset"); err != nil {
		return runResult{}, err
	}

	pool := openPool(b.withTag(tag), v.Pool)
	r, err := reserve.Open(ctx, pool, reserve.Config{Design: v.design, Writers: v.Writers})
	if err != nil {
		pool.Close()
		return runResult{}, err
	}
	closed := false
	closeRun := func() error {
		if closed {
			return nil
		}
		closed = true
		err := r.Close()
		pool.Close()
		if eerr := endSessions(ctx, b.admin, tag); err == nil {
			err = eerr
		}
		return err
	}
	defer closeRun()

	sessions, err := sessionsOf(ctx, b.admin, tag)
	if err != nil {
		return runResult{}, err
	}
	if b.checkpoint {
		if _, err := b.admin.ExecContext(ctx, `CHECKPOINT`); err != nil {
			return runResult{}, err
		}
	}
	// Background processes (the checkpointer, the WAL writer) report their
	// counters within a few hundred milliseconds.
	time.Sleep(300 * time.Millisecond)

	// Open the window.
	syncs0 := readWALSyncs(ctx, b.admin)
	ckpt0 := readCheckpoints(ctx, b.admin)
	wal0, err := readWALPosition(ctx, b.admin)
	if err != nil {
		return runResult{}, err
	}
	smp, err := startSampler(ctx, b.admin, tag)
	if err != nil {
		return runResult{}, err
	}
	runtime.GC()
	server0, serverOK := b.serverCPU(sessions)
	client0, clientOK := processCPU()
	busy0, steal0, machineOK := machineCPU()
	start := time.Now()
	var res loadResult
	if sc.Kind == "closed" {
		res, err = closedLoop(ctx, r, sc.Clients, start, sc.duration())
	} else {
		res, err = openLoop(ctx, r, sc.Rate, sc.duration(), start)
	}
	elapsed := time.Since(start)
	busy1, steal1, machineOK1 := machineCPU()
	client1, clientOK1 := processCPU()
	server1, serverOK1 := b.serverCPU(sessions)
	wal1, werr := readWALPosition(ctx, b.admin)
	activity, rounds, others, serr := smp.finish()
	if err == nil {
		err = werr
	}
	if err == nil {
		err = serr
	}
	if cerr := closeRun(); err == nil {
		err = cerr
	}
	if err != nil {
		return runResult{}, err
	}
	time.Sleep(300 * time.Millisecond)
	syncs1 := readWALSyncs(ctx, b.admin)
	ckpt1 := readCheckpoints(ctx, b.admin)

	// Check the database against every answer.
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
	check := openPool(b.withTag(tag+"-check"), 2)
	err = reserve.Verify(ctx, check, accepted)
	check.Close()
	if err != nil {
		return runResult{}, err
	}

	lat := res.latencies
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	per1k := func(d time.Duration) float64 { return float64(d.Microseconds()) / float64(n) }
	out := runResult{
		Variant:            v.Key,
		Pool:               v.Pool,
		Writers:            v.Writers,
		Orders:             n,
		Accepted:           int64(len(accepted)),
		Seconds:            elapsed.Seconds(),
		OrdersPerSec:       float64(n) / elapsed.Seconds(),
		PerSecond:          perSecond(res.answered, elapsed),
		P50Micros:          micros(percentile(lat, 0.50)),
		P99Micros:          micros(percentile(lat, 0.99)),
		MaxMicros:          micros(lat[len(lat)-1]),
		RoundTrips:         float64(st.RoundTrips) / float64(n),
		TxPer1k:            1000 * float64(st.Transactions) / float64(n),
		OrdersPerTx:        float64(n) / float64(st.Transactions),
		MaxBatch:           st.MaxBatch,
		WALBytesPerOrd:     float64(wal1.bytes-wal0.bytes) / float64(n),
		WALSyncsPer1k:      -1,
		WALPageImagePerOrd: -1,
		WALRowLocksPerOrd:  -1,
		WALRowLockBytes:    -1,
		Checkpoints:        -1,
		CPUMsPer1k:         -1,
		StealMsPer1k:       -1,
		ClientCPUMsPer1k:   -1,
		ServerCPUMsPer1k:   -1,
		MachineCPUPerSec:   -1,
		StealCPUPerSec:     -1,
		ServerCPUPerSec:    -1,
		ServerSessions:     len(sessions),
		Activity:           activity,
		SampleRounds:       rounds,
		OthersSampled:      others,
		Verified:           true,
	}
	if syncs0 >= 0 && syncs1 >= 0 {
		out.WALSyncsPer1k = 1000 * float64(syncs1-syncs0) / float64(n)
	}
	if ckpt0 >= 0 && ckpt1 >= 0 {
		out.Checkpoints = ckpt1 - ckpt0
	}
	if machineOK && machineOK1 {
		out.CPUMsPer1k = per1k(busy1 - busy0)
		out.StealMsPer1k = per1k(steal1 - steal0)
		out.MachineCPUPerSec = (busy1 - busy0).Seconds() / elapsed.Seconds()
		out.StealCPUPerSec = (steal1 - steal0).Seconds() / elapsed.Seconds()
	}
	if clientOK && clientOK1 {
		out.ClientCPUMsPer1k = per1k(client1 - client0)
	}
	if serverOK && serverOK1 {
		out.ServerCPUMsPer1k = per1k(server1 - server0)
		out.ServerCPUPerSec = (server1 - server0).Seconds() / elapsed.Seconds()
	}

	if b.walInspect != "" {
		if err := flushWAL(ctx, b.admin); err != nil {
			return runResult{}, err
		}
		recs, err := walRecords(ctx, b.admin, b.walInspect, wal0.lsn, wal1.lsn)
		if err != nil {
			return runResult{}, fmt.Errorf("pg_walinspect: %w", err)
		}
		var fpi, locks, lockBytes int64
		for _, rec := range recs {
			fpi += rec.FPIBytes
		}
		for _, name := range rowLockRecords {
			locks += recs[name].Count
			lockBytes += recs[name].Bytes + recs[name].FPIBytes
		}
		out.WALRecords = recs
		out.WALPageImagePerOrd = float64(fpi) / float64(n)
		out.WALRowLocksPerOrd = float64(locks) / float64(n)
		out.WALRowLockBytes = float64(lockBytes) / float64(n)
	}
	return out, nil
}

// serverCPU sums the CPU time of the run's server processes, if they run on
// this machine.
func (b *bench) serverCPU(sessions []serverSession) (time.Duration, bool) {
	var sum time.Duration
	for _, s := range sessions {
		d, err := serverProcess(s.pid, s.started)
		if err != nil {
			if b.cpuNote == "" {
				b.cpuNote = "not available: " + err.Error()
			}
			return 0, false
		}
		sum += d
	}
	if b.cpuNote == "" && len(sessions) > 0 {
		b.cpuNote = "per server process, from /proc on this machine"
	}
	return sum, len(sessions) > 0
}

// ---- load ----

type decision struct {
	id       uint64
	accepted bool
}

type loadResult struct {
	latencies []time.Duration
	decisions []decision
	answered  []time.Duration // when each order was answered, since the start
}

// closedLoop: every client sends its next order as soon as the previous one
// is decided, until the deadline. This finds the maximum throughput.
func closedLoop(ctx context.Context, r reserve.Reserver, clients int, start time.Time, d time.Duration) (loadResult, error) {
	deadline := start.Add(d)
	var nextID atomic.Uint64
	parts := make([]loadResult, clients)
	errs := make(chan error, clients)
	var wg sync.WaitGroup
	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			p := &parts[c]
			for time.Now().Before(deadline) {
				id := nextID.Add(1)
				t0 := time.Now()
				ok, err := r.Reserve(ctx, reserve.MakeOrder(id))
				if err != nil {
					errs <- fmt.Errorf("order %d: %w", id, err)
					return
				}
				t1 := time.Now()
				p.latencies = append(p.latencies, t1.Sub(t0))
				p.decisions = append(p.decisions, decision{id, ok})
				p.answered = append(p.answered, t1.Sub(start))
			}
		}(c)
	}
	wg.Wait()
	close(errs)
	if err := <-errs; err != nil {
		return loadResult{}, err
	}
	var out loadResult
	for _, p := range parts {
		out.latencies = append(out.latencies, p.latencies...)
		out.decisions = append(out.decisions, p.decisions...)
		out.answered = append(out.answered, p.answered...)
	}
	return out, nil
}

// openLoop: orders arrive on a fixed schedule, whether or not earlier ones
// are done. Latency is measured from the scheduled arrival, so waiting in a
// backlog counts.
func openLoop(ctx context.Context, r reserve.Reserver, rate float64, d time.Duration, start time.Time) (loadResult, error) {
	interval := time.Duration(float64(time.Second) / rate)
	n := int(d / interval)
	out := loadResult{latencies: make([]time.Duration, n), decisions: make([]decision, n), answered: make([]time.Duration, n)}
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
			t1 := time.Now()
			out.latencies[i] = t1.Sub(scheduled)
			out.decisions[i] = decision{id, ok}
			out.answered[i] = t1.Sub(start)
		}(i, scheduled)
	}
	wg.Wait()
	close(errs)
	if err := <-errs; err != nil {
		return loadResult{}, err
	}
	return out, nil
}

// perSecond counts the orders answered in each full second of the run.
func perSecond(answered []time.Duration, elapsed time.Duration) []int {
	full := int(elapsed / time.Second)
	out := make([]int, full)
	for _, a := range answered {
		if s := int(a / time.Second); s < full {
			out[s]++
		}
	}
	return out
}

// ---- environment ----

func probeEnvironment(ctx context.Context, db *sql.DB, profileName, dsn string) environment {
	kernel, cpu := platformInfo()
	env := environment{
		Date:      time.Now().UTC().Format(time.RFC3339),
		Profile:   profileName,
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
	env.DataFilesystem = "unknown"
	var dir string
	if err := db.QueryRowContext(ctx, `SHOW data_directory`).Scan(&dir); err == nil {
		if _, err := os.Stat(dir); err == nil {
			env.DataFilesystem = filesystemType(dir)
		}
	}
	_, err := db.ExecContext(ctx, `CHECKPOINT`)
	env.Checkpoint = err == nil
	env.CommitP50Micros, env.CommitP99Micros = probeCommits(ctx, db)
	env.IdleCPUs = idleCPUs()
	return env
}

// idleCPUs measures how busy the machine is with nothing of the benchmark
// running, over three seconds.
func idleCPUs() float64 {
	busy0, _, ok0 := machineCPU()
	time.Sleep(3 * time.Second)
	busy1, _, ok1 := machineCPU()
	if !ok0 || !ok1 {
		return -1
	}
	return (busy1 - busy0).Seconds() / 3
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

func withParams(dsn string, params map[string]string) string {
	u, err := url.Parse(dsn)
	if err != nil {
		fatalf("cannot parse the PostgreSQL URL: %v", err)
	}
	q := u.Query()
	for k, v := range params {
		q.Set(k, v)
	}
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
