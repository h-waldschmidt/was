// Package usage samples process-wide counters outside the invocation path.
package usage

import (
	"runtime"
	"syscall"
)

// Read returns CPU seconds and lifetime peak RSS in bytes for macOS and Linux.
func Read() (float64, int64, error) {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		return 0, 0, err
	}
	peak := int64(usage.Maxrss)
	if runtime.GOOS == "linux" {
		peak *= 1024
	}
	return float64(usage.Utime.Nano()+usage.Stime.Nano()) / 1e9, peak, nil
}
