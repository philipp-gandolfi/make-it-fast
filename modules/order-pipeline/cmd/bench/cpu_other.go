//go:build !linux

package main

import (
	"errors"
	"time"
)

// CPU time is only measured on Linux.
func machineCPU() (busy, steal time.Duration, ok bool) { return 0, 0, false }

func processCPU() (time.Duration, bool) { return 0, false }

func serverProcess(pid int, started time.Time) (time.Duration, error) {
	return 0, errors.New("only measured on Linux")
}
