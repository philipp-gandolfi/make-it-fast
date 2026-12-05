//go:build !linux && !darwin

package main

func platformInfo() (kernel, cpu string) { return "unknown", "unknown" }

func filesystemType(dir string) string { return "unknown" }
