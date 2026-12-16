//go:build unix

package sdk

import "syscall"

// cpuTime is the CPU seconds the process has used, in user code and in the
// kernel.
func cpuTime() (user, system float64, ok bool) {
	var u syscall.Rusage
	if syscall.Getrusage(syscall.RUSAGE_SELF, &u) != nil {
		return 0, 0, false
	}
	return float64(u.Utime.Nano()) / 1e9, float64(u.Stime.Nano()) / 1e9, true
}
