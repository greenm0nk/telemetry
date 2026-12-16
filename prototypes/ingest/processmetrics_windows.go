package ingest

import (
	"context"
	"fmt"
	"unsafe"

	"golang.org/x/sys/windows"
)

// win32Process reads the service's own process through Win32 calls rather
// than gopsutil, whose Windows process package enables SeDebugPrivilege on the
// process's token as it loads: no Windows build links gopsutil. Each call
// takes GetCurrentProcess's pseudo handle, which has every access right and
// needs no closing.
type win32Process struct {
	// getMemoryInfo is psapi.dll's GetProcessMemoryInfo, which x/sys doesn't
	// wrap: the call Go's own runtime/pprof makes, loaded from the system
	// folder alone.
	getMemoryInfo *windows.LazyProc
}

// ownProcess returns the reader of the service's own process.
func ownProcess() (win32Process, error) {
	getMemoryInfo := windows.NewLazySystemDLL("psapi.dll").NewProc("GetProcessMemoryInfo")
	// Call panics on a procedure it can't find, so a missing one fails the
	// start instead of the metrics' callback.
	if err := getMemoryInfo.Find(); err != nil {
		return win32Process{}, fmt.Errorf("find psapi.dll's GetProcessMemoryInfo: %w", err)
	}
	return win32Process{getMemoryInfo: getMemoryInfo}, nil
}

// processMemoryCounters is Win32's PROCESS_MEMORY_COUNTERS, laid out as
// Microsoft documents it: two DWORDs, then eight SIZE_Ts, each as wide as a
// uintptr.
type processMemoryCounters struct {
	cb                         uint32
	pageFaultCount             uint32
	peakWorkingSetSize         uintptr
	workingSetSize             uintptr
	quotaPeakPagedPoolUsage    uintptr
	quotaPagedPoolUsage        uintptr
	quotaPeakNonPagedPoolUsage uintptr
	quotaNonPagedPoolUsage     uintptr
	pagefileUsage              uintptr
	peakPagefileUsage          uintptr
}

// processMemoryCountersSize is the size GetProcessMemoryInfo takes, both in
// the counters' cb and as its own argument.
const processMemoryCountersSize = uint32(unsafe.Sizeof(processMemoryCounters{}))

// readMemory returns the process's working set, in bytes.
func (w win32Process) readMemory(context.Context) (uint64, error) {
	counters := processMemoryCounters{cb: processMemoryCountersSize}
	r1, _, err := w.getMemoryInfo.Call(uintptr(windows.CurrentProcess()), uintptr(unsafe.Pointer(&counters)), uintptr(processMemoryCountersSize)) //nolint:gosec // G103: the counters Microsoft's layout gives the call to fill; Call keeps them alive and in place.
	// It returns 0 when it fails, with GetLastError's reason in err.
	if r1 == 0 {
		return 0, fmt.Errorf("GetProcessMemoryInfo: %w", err)
	}
	return uint64(counters.workingSetSize), nil
}

// readCPUTime returns the process's user time, and its kernel time as its
// system time, in seconds.
func (win32Process) readCPUTime(context.Context) (cpuTimes, error) {
	var creation, exit, kernel, user windows.Filetime
	if err := windows.GetProcessTimes(windows.CurrentProcess(), &creation, &exit, &kernel, &user); err != nil {
		return cpuTimes{}, fmt.Errorf("GetProcessTimes: %w", err)
	}
	return cpuTimes{user: filetimeSeconds(user), system: filetimeSeconds(kernel)}, nil
}

// filetimeSeconds returns ft, a duration in FILETIME's 100-nanosecond units,
// in seconds. Filetime.Nanoseconds is for a moment, not a duration: it takes
// off the 369 years from 1601 to 1970.
func filetimeSeconds(ft windows.Filetime) float64 {
	return float64(uint64(ft.HighDateTime)<<32|uint64(ft.LowDateTime)) / 1e7
}
