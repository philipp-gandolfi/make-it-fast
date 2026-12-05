//go:build linux

package main

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// The kernel reports CPU time in /proc in USER_HZ, which is 100 on Linux.
const userHZ = 100

func ticks(n int64) time.Duration { return time.Duration(n) * time.Second / userHZ }

// machineCPU returns the CPU time all processes on this machine have used
// so far (user, nice, system, irq, softirq), and separately the time the
// hypervisor gave to other machines while this one wanted to run (steal),
// both read from /proc/stat. With the database on the same machine, busy
// covers client and server.
func machineCPU() (busy, steal time.Duration, ok bool) {
	b, err := os.ReadFile("/proc/stat")
	if err != nil {
		return 0, 0, false
	}
	line, _, _ := strings.Cut(string(b), "\n")
	f := strings.Fields(line)
	if len(f) < 9 || f[0] != "cpu" {
		return 0, 0, false
	}
	v := make([]int64, 9)
	for i := 1; i <= 8; i++ {
		if v[i], err = strconv.ParseInt(f[i], 10, 64); err != nil {
			return 0, 0, false
		}
	}
	// user nice system idle iowait irq softirq steal
	return ticks(v[1] + v[2] + v[3] + v[6] + v[7]), ticks(v[8]), true
}

// processCPU returns the CPU time (user and system) this process has used.
func processCPU() (time.Duration, bool) {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0, false
	}
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano()), true
}

// serverProcess reads a server process from /proc: its CPU time (user and
// system) and when it started. It fails unless the process is a postgres
// process on this machine that started at the given time (within five
// seconds: the boot time in /proc has a resolution of one second, and the
// clock may have been adjusted since boot), so that a process ID seen inside
// a container never matches an unrelated process here.
func serverProcess(pid int, started time.Time) (time.Duration, error) {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0, err
	}
	s := string(b)
	open, end := strings.IndexByte(s, '('), strings.LastIndexByte(s, ')')
	if open < 0 || end < open {
		return 0, fmt.Errorf("pid %d: unreadable stat", pid)
	}
	if comm := s[open+1 : end]; !strings.HasPrefix(comm, "postgres") {
		return 0, fmt.Errorf("pid %d is %q, not a postgres process", pid, comm)
	}
	f := strings.Fields(s[end+1:]) // f[0] is field 3 (state)
	if len(f) < 20 {
		return 0, fmt.Errorf("pid %d: short stat", pid)
	}
	utime, err1 := strconv.ParseInt(f[11], 10, 64)      // field 14
	stime, err2 := strconv.ParseInt(f[12], 10, 64)      // field 15
	startTicks, err3 := strconv.ParseInt(f[19], 10, 64) // field 22, since boot
	if err1 != nil || err2 != nil || err3 != nil {
		return 0, fmt.Errorf("pid %d: unreadable stat", pid)
	}
	boot, err := bootTime()
	if err != nil {
		return 0, err
	}
	if d := boot.Add(ticks(startTicks)).Sub(started); d > 5*time.Second || d < -5*time.Second {
		return 0, fmt.Errorf("pid %d started %v away from the server session", pid, d)
	}
	return ticks(utime + stime), nil
}

func bootTime() (time.Time, error) {
	b, err := os.ReadFile("/proc/stat")
	if err != nil {
		return time.Time{}, err
	}
	for _, line := range strings.Split(string(b), "\n") {
		if v, ok := strings.CutPrefix(line, "btime "); ok {
			sec, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
			if err != nil {
				return time.Time{}, err
			}
			return time.Unix(sec, 0), nil
		}
	}
	return time.Time{}, fmt.Errorf("no btime in /proc/stat")
}
