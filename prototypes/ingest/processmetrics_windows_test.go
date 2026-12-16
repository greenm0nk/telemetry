package ingest

import (
	"testing"
	"unsafe"

	"golang.org/x/sys/windows"
)

// processMemoryCounters has PROCESS_MEMORY_COUNTERS's size, two DWORDs and
// eight SIZE_Ts with no padding, with the working set fourth, so
// GetProcessMemoryInfo fills the counters exactly, and readMemory reads the
// field Microsoft documents.
func TestProcessMemoryCountersKeepWin32sLayout(t *testing.T) {
	sizeT := unsafe.Sizeof(uintptr(0))
	if want := 8 + 8*sizeT; uintptr(processMemoryCountersSize) != want {
		t.Errorf("processMemoryCountersSize = %d, want %d", processMemoryCountersSize, want)
	}
	if got, want := unsafe.Offsetof(processMemoryCounters{}.workingSetSize), 8+sizeT; got != want {
		t.Errorf("workingSetSize's offset = %d, want %d", got, want)
	}
}

// filetimeSeconds reads a FILETIME as a count of 100-nanosecond units, both
// its words, not as a moment since 1601.
func TestFiletimeSecondsCountsHundredNanosecondUnits(t *testing.T) {
	for _, r := range []struct {
		desc string
		ft   windows.Filetime
		want float64
	}{
		{"none", windows.Filetime{}, 0},
		{"10,000,000 units", windows.Filetime{LowDateTime: 10_000_000}, 1},
		// 7,000,000,000 units: 1 in the high word, and a low word whose top
		// bit is set.
		{"700 s", windows.Filetime{HighDateTime: 1, LowDateTime: 7_000_000_000 - 1<<32}, 700},
	} {
		if got := filetimeSeconds(r.ft); got != r.want {
			t.Errorf("filetimeSeconds(%s) = %v, want %v", r.desc, got, r.want)
		}
	}
}
