//go:build !windows

package main

import "time"

func clockNanos() int64 {
	return time.Now().UnixNano()
}
