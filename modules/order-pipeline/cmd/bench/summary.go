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
	mThroughput = metric{"Orders decided per second", func(r runResult) float64 { return r.OrdersPerSec }, fmtCount, true, true}
	mP50        = metric{"Latency p50", func(r runResult) float64 { return r.P50Micros }, fmtLatency, false, false}
	mP99        = metric{"Latency p99", func(r runResult) float64 { return r.P99Micros }, fmtLatency, false, false}
	mRoundTrips = metric{"Round trips per order", func(r runResult) float64 { return r.RoundTrips }, fmtDecimal, false, false}
	mTx         = metric{"Transactions per 1,000 orders", func(r runResult) float64 { return r.TxPer1k }, fmtDecimal, false, false}
	mOrdersTx   = metric{"Orders per transaction (mean)", func(r runResult) float64 { return r.OrdersPerTx }, fmtDecimal, true, true}
	mWALSyncs   = metric{"WAL syncs per 1,000 orders", func(r runResult) float64 { return r.WALSyncsPer1k }, fmtDecimal, false, false}
	mWALBytes   = metric{"WAL bytes per order", func(r runResult) float64 { return r.WALBytesPerOrd }, fmtCount, false, false}
	mCPU        = metric{"Machine CPU time per 1,000 orders", func(r runResult) float64 { return r.CPUMsPer1k }, fmtMillis, false, false}
)

func summarize(rep report) string {
	env := rep.Environment
	var b strings.Builder
	fmt.Fprintf(&b, "# Order Pipeline · %s run\n\n", env.Profile)
	fmt.Fprintf(&b, "- Date (UTC): %s\n", env.Date)
	fmt.Fprintf(&b, "- Machine: %s, %d CPUs, %s/%s, kernel %s\n", env.CPU, env.CPUs, env.OS, env.Arch, env.Kernel)
	fmt.Fprintf(&b, "- Server: PostgreSQL %s on %s", env.Server, env.Host)
	var keys []string
	for k := range env.Settings {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var settings []string
	for _, k := range keys {
		settings = append(settings, k+"="+env.Settings[k])
	}
	fmt.Fprintf(&b, " (%s)\n", strings.Join(settings, ", "))
	fmt.Fprintf(&b, "- Commit probe (one-row INSERT, autocommit): p50 %s, p99 %s\n", fmtLatency(env.CommitP50Micros), fmtLatency(env.CommitP99Micros))
	fmt.Fprintf(&b, "- %s, driver github.com/lib/pq", env.GoVersion)
	if env.Commit != "" {
		fmt.Fprintf(&b, ", commit %s", env.Commit)
	}
	fmt.Fprintf(&b, "\n- %d paired run(s) per comparison, order alternating; every run starts from the same stock", env.Pairs)
	if env.Checkpoint {
		b.WriteString(" after a CHECKPOINT")
	}
	b.WriteString(" and is verified against the database\n")
	if env.Pairs > 1 {
		b.WriteString("- Cells show the median, with the range across runs in brackets\n")
	}

	for _, c := range rep.Comparisons {
		before := pick(rep.Runs, c.Key, c.Before)
		after := pick(rep.Runs, c.Key, c.After)
		fmt.Fprintf(&b, "\n## %s\n\n", c.Title)
		fmt.Fprintf(&b, "| Metric | %s | %s | Change |\n| --- | ---: | ---: | ---: |\n", c.Before, c.After)
		rows := []metric{mThroughput, mP50, mP99, mRoundTrips, mTx, mOrdersTx, mWALSyncs, mWALBytes, mCPU}
		if c.Scenario.Kind == "light" {
			// CPU per order is left out here: at light load it is dominated by
			// the load generator's timers and idle server work, not by orders.
			rows = []metric{mP50, mP99, mRoundTrips, mTx, mOrdersTx, mWALSyncs}
		}
		for _, m := range rows {
			if m.value(before[0]) < 0 || m.value(after[0]) < 0 {
				continue // not measured on this platform or server
			}
			bm, bl, bh := stats(before, m.value)
			am, al, ah := stats(after, m.value)
			fmt.Fprintf(&b, "| %s | %s | %s | %s |\n", m.label, cell(m, bm, bl, bh, len(before)), cell(m, am, al, ah, len(after)), change(m, bm, am))
		}
		acc := 0.0
		for _, r := range append(append([]runResult{}, before...), after...) {
			acc += float64(r.Accepted) / float64(r.Orders)
		}
		fmt.Fprintf(&b, "\nAccepted: %.1f%% of orders on average; the rest contain an out-of-stock SKU and were rejected as expected.\n",
			100*acc/float64(len(before)+len(after)))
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
	switch {
	case v >= 100:
		return fmtCount(v)
	case v > 0 && v < 0.95:
		return fmt.Sprintf("%.2f", v)
	default:
		return fmt.Sprintf("%.1f", v)
	}
}
