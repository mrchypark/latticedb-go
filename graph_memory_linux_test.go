//go:build linux

package latticedb

import (
	"bufio"
	"io"
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"
)

func graphProcessMemory() (peakRSS, fileRSS, anonRSS uint64, ok bool) {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err == nil {
		peakRSS = uint64(usage.Maxrss) << 10
		ok = true
	}
	f, err := os.Open("/proc/self/status")
	if err != nil {
		return peakRSS, 0, 0, ok
	}
	defer f.Close()
	fileRSS, anonRSS = graphLinuxStatusMemory(f)
	return peakRSS, fileRSS, anonRSS, ok
}

func graphLinuxStatusMemory(reader io.Reader) (fileRSS, anonRSS uint64) {
	scanner := bufio.NewScanner(reader)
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
	return fileRSS, anonRSS
}

func TestGraphLinuxStatusMemory(t *testing.T) {
	file, anon := graphLinuxStatusMemory(strings.NewReader("Name:\tlatticedb\nRssFile:\t  128 kB\nRssAnon:\t 2048 kB\n"))
	if file != 128<<10 || anon != 2048<<10 {
		t.Fatalf("file=%d anon=%d", file, anon)
	}
}
