//go:build !windows

package ingest

import (
	"context"
	"fmt"
	"math"
	"os"

	"github.com/shirou/gopsutil/v4/process"
)

// gopsutilProcess reads the service's own process through gopsutil, on every
// OS but Windows, which processmetrics_windows.go reads without it. On macOS,
// gopsutil reads 0 when its call fails, which observe skips.
type gopsutilProcess struct {
	p *process.Process
}

// ownProcess returns the reader of the service's own process.
func ownProcess() (gopsutilProcess, error) {
	pid := os.Getpid()
	// gopsutil takes an int32: a pid cut down to one would read another
	// process.
	if pid < 0 || pid > math.MaxInt32 {
		return gopsutilProcess{}, fmt.Errorf("process id %d doesn't fit gopsutil's int32", pid)
	}
	p, err := process.NewProcess(int32(pid))
	if err != nil {
		return gopsutilProcess{}, fmt.Errorf("open the service's own process: %w", err)
	}
	return gopsutilProcess{p: p}, nil
}

// readMemory returns the process's resident set, in bytes.
func (g gopsutilProcess) readMemory(ctx context.Context) (uint64, error) {
	info, err := g.p.MemoryInfoWithContext(ctx)
	if err != nil {
		return 0, err
	}
	return info.RSS, nil
}

// readCPUTime returns the process's user and system time, in seconds.
func (g gopsutilProcess) readCPUTime(ctx context.Context) (cpuTimes, error) {
	times, err := g.p.TimesWithContext(ctx)
	if err != nil {
		return cpuTimes{}, err
	}
	return cpuTimes{user: times.User, system: times.System}, nil
}
