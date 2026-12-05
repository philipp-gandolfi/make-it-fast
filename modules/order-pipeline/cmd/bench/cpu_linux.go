//go:build linux

package main

import (
	"os"
	"strconv"
	"strings"
	"time"
)

// machineCPU returns the CPU time all processes on this machine have used
// so far (user, nice, system, irq, softirq, steal), read from /proc/stat.
// With the database on the same machine it covers client and server.
func machineCPU() (time.Duration, bool) {
	b, err := os.ReadFile("/proc/stat")
	if err != nil {
		return 0, false
	}
	line, _, _ := strings.Cut(string(b), "\n")
	f := strings.Fields(line)
	if len(f) < 9 || f[0] != "cpu" {
		return 0, false
	}
	var ticks int64
	for _, i := range []int{1, 2, 3, 6, 7, 8} { // user nice system irq softirq steal
		v, err := strconv.ParseInt(f[i], 10, 64)
		if err != nil {
			return 0, false
		}
		ticks += v
	}
	const userHZ = 100 // the kernel reports /proc/stat in USER_HZ, which is 100 on Linux
	return time.Duration(ticks) * time.Second / userHZ, true
}
