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
}

var (
	mThroughput = metric{"Durable orders per second", func(r runResult) float64 { return r.OrdersPerSec }, fmtCount, true, true}
	mP50        = metric{"Latency p50", func(r runResult) float64 { return r.P50Micros }, fmtLatency, false, false}
	mP99        = metric{"Latency p99", func(r runResult) float64 { return r.P99Micros }, fmtLatency, false, false}
	mFsyncs     = metric{"fsync calls per 1,000 orders", func(r runResult) float64 { return r.FsyncsPer1k }, fmtDecimal, false, false}
	mCPU        = metric{"CPU time per 1,000 orders", func(r runResult) float64 { return r.CPUMsPer1k }, fmtMillis, false, false}
	mBytes      = metric{"Bytes written per order", func(r runResult) float64 { return r.BytesPerOrd }, fmtDecimal, false, false}
	mBatch      = metric{"Orders per fsync (mean)", func(r runResult) float64 { return r.AvgBatch }, fmtDecimal, true, false}
)

func summarize(rep report) string {
	env := rep.Environment
	var b strings.Builder
	fmt.Fprintf(&b, "# Order Log · %s run\n\n", env.Profile)
	fmt.Fprintf(&b, "- Date (UTC): %s\n", env.Date)
	fmt.Fprintf(&b, "- Machine: %s, %d CPUs, %s/%s, kernel %s\n", env.CPU, env.CPUs, env.OS, env.Arch, env.Kernel)
	fmt.Fprintf(&b, "- Log directory: %s (%s)\n", env.DataDir, env.Filesystem)
	fmt.Fprintf(&b, "- fsync probe (64-byte write + fsync): p50 %s, p99 %s\n", fmtLatency(env.FsyncP50Micros), fmtLatency(env.FsyncP99Micros))
	fmt.Fprintf(&b, "- %s", env.GoVersion)
	if env.Commit != "" {
		fmt.Fprintf(&b, ", commit %s", env.Commit)
	}
	fmt.Fprintf(&b, "\n- %d paired run(s) per comparison, order alternating; every run verified against the log on disk\n", env.Pairs)
	if env.Pairs > 1 {
		b.WriteString("- Cells show the median, with the range across runs in brackets\n")
	}

	for _, c := range rep.Comparisons {
		before := pick(rep.Runs, c.Key, c.Before)
		after := pick(rep.Runs, c.Key, c.After)
		fmt.Fprintf(&b, "\n## %s\n\n", c.Title)
		fmt.Fprintf(&b, "| Metric | %s | %s | Change |\n| --- | ---: | ---: | ---: |\n", c.Before, c.After)
		rows := []metric{mThroughput, mP50, mP99, mFsyncs, mBatch, mCPU, mBytes}
		if c.Scenario.Kind == "light" {
			// CPU per order is left out here: at light load it is dominated by
			// the load generator's timers, not by the log.
			rows = []metric{mP50, mP99, mFsyncs, mBatch}
		}
		for _, m := range rows {
			bm, bl, bh := stats(before, m.value)
			am, al, ah := stats(after, m.value)
			fmt.Fprintf(&b, "| %s | %s | %s | %s |\n", m.label, cell(m, bm, bl, bh, len(before)), cell(m, am, al, ah, len(after)), change(m, bm, am))
		}
	}
	return b.String()
}

func pick(runs []runResult, comp, variant string) []runResult {
	var out []runResult
	for _, r := range runs {
		if r.Comparison == comp && r.Variant == variant {
			out = append(out, r)
		}
	}
	return out
}

func stats(runs []runResult, f func(runResult) float64) (median, lo, hi float64) {
	if len(runs) == 0 {
		return 0, 0, 0
	}
	vals := make([]float64, len(runs))
	for i, r := range runs {
		vals[i] = f(r)
	}
	sort.Float64s(vals)
	n := len(vals)
	if n%2 == 1 {
		median = vals[n/2]
	} else {
		median = (vals[n/2-1] + vals[n/2]) / 2
	}
	return median, vals[0], vals[n-1]
}

func cell(m metric, median, lo, hi float64, n int) string {
	if n <= 1 {
		return m.format(median)
	}
	return fmt.Sprintf("%s (%s–%s)", m.format(median), m.format(lo), m.format(hi))
}

func change(m metric, before, after float64) string {
	if before == 0 {
		return "–"
	}
	if m.factor {
		return fmt.Sprintf("%.1f×", after/before)
	}
	pct := (after - before) / before * 100
	if math.Abs(pct) < 0.5 {
		return "±0%"
	}
	if pct < 0 {
		return fmt.Sprintf("−%.0f%%", -pct)
	}
	return fmt.Sprintf("+%.0f%%", pct)
}

func fmtCount(v float64) string {
	s := fmt.Sprintf("%.0f", v)
	var out []byte
	for i := range s {
		if i > 0 && (len(s)-i)%3 == 0 {
			out = append(out, ',')
		}
		out = append(out, s[i])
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

func fmtMillis(ms float64) string { return fmt.Sprintf("%.1f ms", ms) }

func fmtDecimal(v float64) string {
	if v >= 100 {
		return fmtCount(v)
	}
	return fmt.Sprintf("%.1f", v)
}
