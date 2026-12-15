package procstats

import (
	"bufio"
	"io"
	"strconv"
	"strings"
)

// parseVmRSS reads the "VmRSS:  84476 kB" line of a /proc/<pid>/status file
// and returns bytes, or 0 when the line is missing or malformed.
func parseVmRSS(r io.Reader) int64 {
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		rest, ok := strings.CutPrefix(sc.Text(), "VmRSS:")
		if !ok {
			continue
		}
		fields := strings.Fields(rest)
		if len(fields) != 2 || fields[1] != "kB" {
			return 0
		}
		kb, err := strconv.ParseInt(fields[0], 10, 64)
		if err != nil {
			return 0
		}
		return kb * 1024
	}
	return 0
}
