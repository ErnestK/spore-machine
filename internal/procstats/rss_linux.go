package procstats

import "os"

// rss is the memory the process holds now: VmRSS from /proc/self/status,
// which Linux reports in kB.
func rss() int64 {
	f, err := os.Open("/proc/self/status")
	if err != nil {
		return 0
	}
	defer f.Close()
	return parseVmRSS(f)
}
