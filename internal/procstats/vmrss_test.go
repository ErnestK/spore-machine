package procstats

import (
	"strings"
	"testing"
)

func TestParseVmRSS(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status string
		want   int64
	}{
		{"kB to bytes", "Name:\tnode\nVmPeak:\t  90000 kB\nVmRSS:\t   84476 kB\nThreads:\t9\n", 84476 * 1024},
		{"no VmRSS line", "Name:\tnode\nThreads:\t9\n", 0},
		{"unknown unit", "VmRSS:\t84476 MB\n", 0},
		{"not a number", "VmRSS:\tlots kB\n", 0},
	} {
		if got := parseVmRSS(strings.NewReader(tc.status)); got != tc.want {
			t.Errorf("%s: parseVmRSS = %d, want %d", tc.name, got, tc.want)
		}
	}
}

// A Go test binary holds several MB, so a value under 1 MB means the unit is
// not bytes (Linux Maxrss is in kB).
func TestRSSIsInBytes(t *testing.T) {
	if got := rss(); got < 1<<20 {
		t.Errorf("rss() = %d, want at least 1 MB in bytes", got)
	}
}
