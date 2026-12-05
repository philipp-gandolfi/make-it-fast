package main

import (
	"fmt"
	"math"
	"sort"
	"strings"
)

// metric describes one row of a summary table.
type metric struct {
	label  string
	value  func(runResult) float64
	format func(float64) string
	higher bool // true if a higher value is better
	factor bool // report the change as a factor instead of a percentage
	info   bool // describes the run; neither value is better
}

var (
	mThroughput = metric{"Orders decided per second", func(r runResult) float64 { return r.OrdersPerSec }, fmtCount, true, true, false}
	mP50        = metric{"Latency p50", func(r runResult) float64 { return r.P50Micros }, fmtLatency, false, false, false}
	mP99        = metric{"Latency p99", func(r runResult) float64 { return r.P99Micros }, fmtLatency, false, false, false}
	mRoundTrips = metric{"Round trips per order", func(r runResult) float64 { return r.RoundTrips }, fmtDecimal, false, false, false}
	mTx         = metric{"Transactions per 1,000 orders", func(r runResult) float64 { return r.TxPer1k }, fmtDecimal, false, false, false}
	mOrdersTx   = metric{"Orders per transaction, mean", func(r runResult) float64 { return r.OrdersPerTx }, fmtDecimal, true, true, true}
	mMaxBatch   = metric{"Orders per transaction, most", func(r runResult) float64 { return float64(r.MaxBatch) }, fmtCount, true, true, true}
	mWALSyncs   = metric{"WAL syncs per 1,000 orders", func(r runResult) float64 { return r.WALSyncsPer1k }, fmtDecimal, false, false, false}
	mWALBytes   = metric{"WAL bytes per order", func(r runResult) float64 { return r.WALBytesPerOrd }, fmtCount, false, false, false}
	mWALFPI     = metric{"… of which page images", func(r runResult) float64 { return r.WALPageImagePerOrd }, fmtCount, false, false, false}
	mRowLocks   = metric{"Row-lock records per order", func(r runResult) float64 { return r.WALRowLocksPerOrd }, fmtDecimal, false, true, false}
	mCPU        = metric{"Machine CPU time per 1,000 orders", func(r runResult) float64 { return r.CPUMsPer1k }, fmtMillis, false, false, false}
	mClientCPU  = metric{"… of which the benchmark process", func(r runResult) float64 { return r.ClientCPUMsPer1k }, fmtMillis, false, false, false}
	mServerCPU  = metric{"… of which the server sessions", func(r runResult) float64 { return r.ServerCPUMsPer1k }, fmtMillis, false, false, false}
	mMachineUse = metric{"Machine CPU busy, CPUs", func(r runResult) float64 { return r.MachineCPUPerSec }, fmtCPUs, false, false, true}
	mServerUse  = metric{"Server sessions busy, CPUs", func(r runResult) float64 { return r.ServerCPUPerSec }, fmtCPUs, false, false, true}
)

func rowsFor(sc scenario) []metric {
	if sc.Kind == "closed" {
		return []metric{mThroughput, mP50, mP99, mRoundTrips, mTx, mOrdersTx, mMaxBatch, mWALSyncs, mWALBytes, mWALFPI, mRowLocks,
			mCPU, mClientCPU, mServerCPU, mMachineUse, mServerUse}
	}
	rows := []metric{mP50, mP99, mRoundTrips, mTx, mOrdersTx, mMaxBatch, mWALSyncs}
	if sc.Rate >= 1000 {
		// At low rates, CPU per order is mostly the idle work of the machine.
		rows = append(rows, mCPU, mServerCPU, mMachineUse)
	}
	return rows
}

func summarize(rep report) string {
	env := rep.Environment
	var b strings.Builder
	fmt.Fprintf(&b, "# Order Pipeline · %s run\n\n", env.Profile)
	fmt.Fprintf(&b, "- Date (UTC): %s; the whole profile took %.0f minutes\n", env.Date, env.Minutes)
	fmt.Fprintf(&b, "- Machine: %s, %d CPUs, %s/%s, kernel %s\n", env.CPU, env.CPUs, env.OS, env.Arch, env.Kernel)
	fmt.Fprintf(&b, "- Server: PostgreSQL %s on %s, data directory on %s", env.Server, env.Host, env.DataFilesystem)
	var settings []string
	for _, k := range sortedKeys(env.Settings) {
		settings = append(settings, k+"="+env.Settings[k])
	}
	fmt.Fprintf(&b, " (%s)\n", strings.Join(settings, ", "))
	fmt.Fprintf(&b, "- Commit probe (one-row INSERT, autocommit): p50 %s, p99 %s\n", fmtLatency(env.CommitP50Micros), fmtLatency(env.CommitP99Micros))
	fmt.Fprintf(&b, "- %s, driver github.com/lib/pq", env.GoVersion)
	if env.Commit != "" {
		fmt.Fprintf(&b, ", commit %s", env.Commit)
	}
	b.WriteString("\n")
	fmt.Fprintf(&b, "- Server-session CPU: %s\n", env.ServerCPU)
	others, rounds := 0, 0
	for _, r := range rep.Runs {
		others += r.OthersSampled
		rounds += r.SampleRounds
	}
	fmt.Fprintf(&b, "- Activity samples in which a session outside the run was busy: %d of %d\n", others, rounds)
	if env.IdleCPUs >= 0 {
		fmt.Fprintf(&b, "- Machine CPU busy with the benchmark idle: %.2f CPUs\n", env.IdleCPUs)
	}
	steal := -1.0
	for _, r := range rep.Runs {
		steal = math.Max(steal, r.StealCPUPerSec)
	}
	if steal >= 0 {
		fmt.Fprintf(&b, "- Steal (CPU time the hypervisor gave elsewhere): at most %.1f%% of the machine's CPU time in any run\n", steal/float64(env.CPUs)*100)
	}
	b.WriteString("\nMethod:\n\n")
	for _, n := range env.Notes {
		fmt.Fprintf(&b, "- %s\n", n)
	}
	b.WriteString("- Paired sections: before and after run in pairs, the order alternating. Cells show the median with the range across runs; Change is the median of the changes within each pair, with their range; Better counts the pairs in which after beat before (– for rows that only describe the run).\n")
	b.WriteString("- Every run is verified against the database.\n")

	for _, sec := range rep.Sections {
		fmt.Fprintf(&b, "\n## %s\n\n", sec.Title)
		if sec.Kind == "sweep" {
			writeSweep(&b, rep.Runs, sec)
			continue
		}
		writePaired(&b, rep.Runs, sec)
	}
	return b.String()
}

func writePaired(b *strings.Builder, all []runResult, sec section) {
	before := pick(all, sec.Key, sec.Variants[0].Key)
	after := pick(all, sec.Key, sec.Variants[1].Key)
	if len(before) == 0 || len(after) == 0 {
		return
	}
	fmt.Fprintf(b, "| Metric | %s | %s | Change | Better |\n| --- | ---: | ---: | ---: | ---: |\n", sec.Variants[0].Key, sec.Variants[1].Key)
	for _, m := range rowsFor(sec.Scenario) {
		if m.value(before[0]) < 0 || m.value(after[0]) < 0 {
			continue // not measured on this platform or server
		}
		bm, bl, bh := stats(before, m.value)
		am, al, ah := stats(after, m.value)
		ch, better := paired(before, after, m)
		fmt.Fprintf(b, "| %s | %s | %s | %s | %s |\n", m.label, cell(m.format, bm, bl, bh), cell(m.format, am, al, ah), ch, better)
	}

	acc := 0.0
	for _, r := range append(append([]runResult{}, before...), after...) {
		acc += float64(r.Accepted) / float64(r.Orders)
	}
	fmt.Fprintf(b, "\nAccepted: %.1f%% of orders on average; the rest contain an out-of-stock SKU and were rejected as expected.\n",
		100*acc/float64(len(before)+len(after)))

	if sec.Scenario.Kind == "closed" {
		fmt.Fprintf(b, "\nFirst second of each run, as a share of the run's mean rate per second: %s %s, %s %s.\n",
			sec.Variants[0].Key, firstSecond(before), sec.Variants[1].Key, firstSecond(after))
	}
	writeActivity(b, []string{sec.Variants[0].Key, sec.Variants[1].Key}, [][]runResult{before, after})
}

// activityRows group the sessions' activities for the summary.
var activityRows = []struct {
	label string
	match func(string) bool
}{
	{"Running (on a CPU or waiting for one)", func(a string) bool { return a == "running" }},
	{"In a transaction, waiting for the client", func(a string) bool { return a == "idle in transaction" }},
	{"Waiting for a WAL write or sync", func(a string) bool {
		return strings.HasPrefix(a, "IO:WAL") || strings.HasPrefix(a, "LWLock:WAL")
	}},
	{"Waiting for a row lock", func(a string) bool { return a == "Lock:transactionid" || a == "Lock:tuple" }},
	{"Waiting for something else", func(a string) bool {
		return strings.Contains(a, ":") && !strings.HasPrefix(a, "IO:WAL") && !strings.HasPrefix(a, "LWLock:WAL") &&
			a != "Lock:transactionid" && a != "Lock:tuple"
	}},
	{"Idle, between orders", func(a string) bool { return a == "idle" }},
}

func activityOf(r runResult, match func(string) bool) float64 {
	sum := 0.0
	for a, v := range r.Activity {
		if match(a) {
			sum += v
		}
	}
	return sum
}

func writeActivity(b *strings.Builder, keys []string, groups [][]runResult) {
	if len(groups) == 0 || len(groups[0]) == 0 || groups[0][0].SampleRounds == 0 {
		return
	}
	b.WriteString("\nWhat the run's server sessions were doing (average number of sessions, median across runs):\n\n")
	fmt.Fprintf(b, "| Activity | %s |\n|---|%s\n", strings.Join(keys, " | "), strings.Repeat(" ---: |", len(keys)))
	fmt.Fprintf(b, "| Server sessions | ")
	var cells []string
	for _, g := range groups {
		cells = append(cells, fmt.Sprintf("%d", g[0].ServerSessions))
	}
	fmt.Fprintf(b, "%s |\n", strings.Join(cells, " | "))
	for _, row := range activityRows {
		cells = cells[:0]
		for _, g := range groups {
			m, _, _ := stats(g, func(r runResult) float64 { return activityOf(r, row.match) })
			cells = append(cells, fmtSessions(m))
		}
		fmt.Fprintf(b, "| %s | %s |\n", row.label, strings.Join(cells, " | "))
	}
}

func writeSweep(b *strings.Builder, all []runResult, sec section) {
	b.WriteString("| Setting | Orders decided per second | Latency p99 | Machine CPU per 1,000 orders | Server sessions busy, CPUs | Running | In a transaction, waiting for the client | Waiting for a row lock |\n")
	b.WriteString("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n")
	var keys []string
	var groups [][]runResult
	for _, v := range sec.Variants {
		runs := pick(all, sec.Key, v.Key)
		if len(runs) == 0 {
			continue
		}
		keys = append(keys, v.Key)
		groups = append(groups, runs)
		tm, tl, th := stats(runs, mThroughput.value)
		p99, _, _ := stats(runs, mP99.value)
		cpu, _, _ := stats(runs, mCPU.value)
		srv, _, _ := stats(runs, mServerUse.value)
		act := func(i int) string {
			m, _, _ := stats(runs, func(r runResult) float64 { return activityOf(r, activityRows[i].match) })
			return fmtSessions(m)
		}
		fmt.Fprintf(b, "| %s | %s | %s | %s | %s | %s | %s | %s |\n", v.Key, cell(fmtCount, tm, tl, th), fmtLatency(p99),
			orNA(fmtMillis, cpu), orNA(fmtCPUs, srv), act(0), act(1), act(3))
	}
	fmt.Fprintf(b, "\n%d run(s) per setting; cells show the median, the range for throughput. Session columns are the average number of the run's server sessions in that state.\n", sec.Repeats)
}

func orNA(f func(float64) string, v float64) string {
	if v < 0 {
		return "n/a"
	}
	return f(v)
}

func pick(runs []runResult, sec, variant string) []runResult {
	var out []runResult
	for _, r := range runs {
		if r.Section == sec && r.Variant == variant {
			out = append(out, r)
		}
	}
	return out
}

func stats(runs []runResult, f func(runResult) float64) (median, lo, hi float64) {
	vals := make([]float64, len(runs))
	for i, r := range runs {
		vals[i] = f(r)
	}
	return medianOf(vals)
}

func medianOf(vals []float64) (median, lo, hi float64) {
	if len(vals) == 0 {
		return 0, 0, 0
	}
	vals = append([]float64(nil), vals...)
	sort.Float64s(vals)
	n := len(vals)
	if n%2 == 1 {
		median = vals[n/2]
	} else {
		median = (vals[n/2-1] + vals[n/2]) / 2
	}
	return median, vals[0], vals[n-1]
}

// paired compares after with before within each pair and reports the median
// change, its range, and in how many pairs after was better.
func paired(before, after []runResult, m metric) (change, better string) {
	byRepeat := map[int]runResult{}
	for _, r := range before {
		byRepeat[r.Repeat] = r
	}
	var changes []float64
	wins, ties := 0, 0
	for _, a := range after {
		bf, ok := byRepeat[a.Repeat]
		if !ok || m.value(bf) <= 0 {
			continue
		}
		x, y := m.value(bf), m.value(a)
		if m.factor {
			changes = append(changes, y/x)
		} else {
			changes = append(changes, (y-x)/x*100)
		}
		switch {
		case y == x:
			ties++
		case (y > x) == m.higher:
			wins++
		}
	}
	if len(changes) == 0 {
		return "–", "–"
	}
	med, lo, hi := medianOf(changes)
	f := fmtPercent
	if m.factor {
		f = fmtFactor
	}
	change = f(med)
	if len(changes) > 1 {
		change = fmt.Sprintf("%s (%s to %s)", f(med), f(lo), f(hi))
	}
	if ties == len(changes) || m.info {
		return change, "–"
	}
	return change, fmt.Sprintf("%d/%d", wins, len(changes))
}

// firstSecond shows the range, across runs, of the first full second's rate
// relative to the mean of the later seconds.
func firstSecond(runs []runResult) string {
	var shares []float64
	for _, r := range runs {
		if len(r.PerSecond) < 2 {
			continue
		}
		rest := 0
		for _, n := range r.PerSecond[1:] {
			rest += n
		}
		mean := float64(rest) / float64(len(r.PerSecond)-1)
		if mean > 0 {
			shares = append(shares, float64(r.PerSecond[0])/mean*100)
		}
	}
	if len(shares) == 0 {
		return "n/a"
	}
	_, lo, hi := medianOf(shares)
	if len(shares) == 1 {
		return fmt.Sprintf("%.0f%%", lo)
	}
	return fmt.Sprintf("%.0f–%.0f%%", lo, hi)
}

func cell(f func(float64) string, median, lo, hi float64) string {
	if lo == hi {
		return f(median)
	}
	return fmt.Sprintf("%s (%s–%s)", f(median), f(lo), f(hi))
}

// fmtPercent shows a change in percent: two decimals near −100%, so that
// −99.74% does not read as −100%; one decimal below 1%; else none.
func fmtPercent(pct float64) string {
	a := math.Abs(pct)
	var s string
	switch {
	case a < 0.05:
		return "±0%"
	case pct <= -99.5:
		s = fmt.Sprintf("%.2f%%", a)
	case a < 1:
		s = fmt.Sprintf("%.1f%%", a)
	default:
		s = fmt.Sprintf("%.0f%%", a)
	}
	if pct < 0 {
		return "−" + s
	}
	return "+" + s
}

func fmtFactor(f float64) string {
	if f < 1.15 && f > 0.85 {
		return fmt.Sprintf("%.2f×", f)
	}
	return fmt.Sprintf("%.1f×", f)
}

func fmtCount(v float64) string {
	s := fmt.Sprintf("%.0f", v)
	neg := strings.HasPrefix(s, "-")
	s = strings.TrimPrefix(s, "-")
	var out []byte
	for i := range s {
		if i > 0 && (len(s)-i)%3 == 0 {
			out = append(out, ',')
		}
		out = append(out, s[i])
	}
	if neg {
		return "-" + string(out)
	}
	return string(out)
}

func fmtLatency(us float64) string {
	switch {
	case us >= 1000:
		return fmt.Sprintf("%.2f ms", us/1000)
	default:
		return fmt.Sprintf("%.0f µs", us)
	}
}

// fmtMillis shows CPU milliseconds: whole numbers from 100, one decimal
// from 10, two below.
func fmtMillis(ms float64) string {
	switch {
	case ms >= 100:
		return fmtCount(ms) + " ms"
	case ms >= 10:
		return fmt.Sprintf("%.1f ms", ms)
	default:
		return fmt.Sprintf("%.2f ms", ms)
	}
}

func fmtCPUs(v float64) string { return fmt.Sprintf("%.2f", v) }

func fmtSessions(v float64) string {
	switch {
	case v == 0:
		return "0"
	case v >= 10:
		return fmt.Sprintf("%.1f", v)
	default:
		return fmt.Sprintf("%.2f", v)
	}
}

func fmtDecimal(v float64) string {
	switch {
	case v >= 100:
		return fmtCount(v)
	case v > 0 && v < 0.95:
		return fmt.Sprintf("%.2f", v)
	default:
		return fmt.Sprintf("%.1f", v)
	}
}
