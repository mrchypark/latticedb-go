//go:build linux

package latticedb

import (
	"bufio"
	"os"
	"strconv"
	"strings"
	"syscall"
)

func graphProcessMemory() (peakRSS, fileRSS, anonRSS uint64, ok bool) {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err == nil {
		peakRSS = uint64(usage.Maxrss) << 10
		ok = true
	}
	f, err := os.Open("/proc/self/smaps_rollup")
	if err != nil {
		return peakRSS, 0, 0, ok
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		key, raw, found := strings.Cut(line, ":")
		if !found {
			continue
		}
		fields := strings.Fields(strings.TrimSuffix(strings.TrimSpace(raw), " kB"))
		if len(fields) == 0 {
			continue
		}
		value, err := strconv.ParseUint(fields[0], 10, 64)
		if err != nil {
			continue
		}
		switch key {
		case "RssFile":
			fileRSS = value << 10
		case "RssAnon":
			anonRSS = value << 10
		}
	}
	return peakRSS, fileRSS, anonRSS, ok
}
