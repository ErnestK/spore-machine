//go:build !linux

package procstats

import "syscall"

// rss is the peak memory of the process: Maxrss, which macOS reports in
// bytes. Only Linux has the current value (rss_linux.go).
func rss() int64 {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0
	}
	return int64(ru.Maxrss)
}
