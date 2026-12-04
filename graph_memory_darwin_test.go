//go:build darwin

package latticedb

import (
	"bufio"
	"bytes"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
)

func graphProcessMemory() (peakRSS, fileRSS, anonRSS uint64, ok bool) {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil || usage.Maxrss <= 0 {
		return 0, 0, 0, false
	}
	fileRSS, anonRSS = graphDarwinVMMapMemory(os.Getpid())
	return uint64(usage.Maxrss), fileRSS, anonRSS, true
}

func graphDarwinVMMapMemory(pid int) (fileRSS, anonRSS uint64) {
	output, err := exec.Command("/usr/bin/vmmap", "-summary", strconv.Itoa(pid)).Output()
	if err != nil {
		return 0, 0
	}
	scanner := bufio.NewScanner(bytes.NewReader(output))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		fields := strings.Fields(line)
		residentAt := -1
		for index, field := range fields {
			if _, ok := graphDarwinMemoryBytes(field); ok {
				residentAt = index + 1
				break
			}
		}
		if residentAt <= 0 || residentAt >= len(fields) {
			continue
		}
		resident, ok := graphDarwinMemoryBytes(fields[residentAt])
		if !ok {
			continue
		}
		kind := strings.Join(fields[:residentAt-1], " ")
		switch {
		case kind == "mapped file":
			fileRSS += resident
		case kind == "VM_ALLOCATE", kind == "Stack", strings.HasPrefix(kind, "MALLOC"):
			anonRSS += resident
		}
	}
	return fileRSS, anonRSS
}

func graphDarwinMemoryBytes(value string) (uint64, bool) {
	multiplier := uint64(1)
	switch value[len(value)-1] {
	case 'K':
		multiplier = 1 << 10
		value = value[:len(value)-1]
	case 'M':
		multiplier = 1 << 20
		value = value[:len(value)-1]
	case 'G':
		multiplier = 1 << 30
		value = value[:len(value)-1]
	}
	parsed, err := strconv.ParseFloat(value, 64)
	if err != nil || parsed < 0 {
		return 0, false
	}
	return uint64(parsed * float64(multiplier)), true
}
