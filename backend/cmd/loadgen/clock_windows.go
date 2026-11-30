//go:build windows

package main

import (
	"syscall"
	"unsafe"
)

// time.Now on Windows can be backed by a clock with sub-millisecond but still
// coarse granularity (it was ~514µs on the benchmark host, while
// QueryPerformanceCounter resolved 100ns). Latency percentiles for fast reads
// are meaningless at that granularity, so read QPC directly.

var (
	kernel32     = syscall.NewLazyDLL("kernel32.dll")
	procQPC      = kernel32.NewProc("QueryPerformanceCounter")
	procQPF      = kernel32.NewProc("QueryPerformanceFrequency")
	qpcFrequency int64
)

func init() {
	procQPF.Call(uintptr(unsafe.Pointer(&qpcFrequency)))
	if qpcFrequency <= 0 {
		qpcFrequency = 1
	}
}

func clockNanos() int64 {
	var ticks int64
	procQPC.Call(uintptr(unsafe.Pointer(&ticks)))
	return ticks * 1_000_000_000 / qpcFrequency
}
