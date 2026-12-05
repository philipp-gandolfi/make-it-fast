//go:build !linux

package main

import "time"

// machineCPU is only measured on Linux.
func machineCPU() (time.Duration, bool) { return 0, false }
