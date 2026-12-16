package contract

import (
	"errors"
	"runtime"
	"strings"
	"testing"
)

func TestValidateEventNameAcceptsObjectActionSnakeCase(t *testing.T) {
	tests := []struct {
		desc string
		name string
	}{
		{"three segments", "daily_task_missed"},
		{"two segments", "alert_sent"},
		{"short object", "job_escalated"},
		{"digit inside a segment", "oauth2_granted"},
		{"digit ending a segment", "task_completed2"},
		{"lowest digit", "level0_started"},
		{"highest digit", "oauth9_granted"},
		{"letters at the end of the range", "zone_zapped"},
		{"exactly the length limit", "a_" + strings.Repeat("b", maxEventNameLen-2)},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			if err := ValidateEventName(tt.name); err != nil {
				t.Errorf("ValidateEventName(%q) = %v, want nil", tt.name, err)
			}
		})
	}
}

func TestValidateEventNameRejectsOtherNames(t *testing.T) {
	tests := []struct {
		desc string
		name string
		// wantInMsg names the rule that should have rejected it, so a broken
		// guard can't pass on a later check's error.
		wantInMsg string
	}{
		{"empty", "", "name: empty"},
		{"one segment", "task", "object_action"},
		{"uppercase first", "Task_completed", "segment 1: starts with 'T'"},
		{"uppercase later", "task_cOmpleted", "segment 2: contains 'O' at byte 1"},
		{"double underscore", "task__completed", "segment 2: empty"},
		{"leading underscore", "_task_completed", "segment 1: empty"},
		{"trailing underscore", "task_completed_", "segment 3: empty"},
		{"hyphen", "task-done", "contains"},
		{"space", "task_completed ", "contains"},
		{"leading digit", "1task_completed", "starts with"},
		{"segment starting with a digit", "level_2_completed", "segment 2"},
		{"non-ASCII first", "étask_completed", "starts with"},
		{"non-ASCII later", "café_opened", "contains"},
		{"invalid UTF-8 first", "\xfftask_completed", "starts with"},
		{"invalid UTF-8 starting a later segment", "task_\xffcompleted", "segment 2: starts with"},
		{"invalid UTF-8 inside a segment", "task_c\xffompleted", "segment 2: contains '\\ufffd' at byte 1"},
		{"Cyrillic lookalike first", string(rune(0x430)) + "lert_sent", "segment 1: starts with '\\u0430'"},
		{"Cyrillic lookalike later", "alert_s" + string(rune(0x435)) + "nt", "segment 2: contains '\\u0435' at byte 1"},
		{"just below the digits", "task_completed/", "contains"},
		{"just above the digits", "task_completed:", "contains"},
		{"just below the letters", "task_completed`", "contains"},
		{"just above the letters", "task_c{ompleted", "contains"},
		{"just below the letters first", "`task_completed", "starts with"},
		{"one byte over the limit", "a_" + strings.Repeat("b", maxEventNameLen-1), "65 bytes"},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			err := ValidateEventName(tt.name)
			if !errors.Is(err, ErrInvalidEventName) {
				t.Fatalf("ValidateEventName(%q) = %v, want an error wrapping ErrInvalidEventName", tt.name, err)
			}
			if !strings.Contains(err.Error(), tt.wantInMsg) {
				t.Errorf("ValidateEventName(%q) = %q, want it to contain %q", tt.name, err, tt.wantInMsg)
			}
			// The caller has the name; an error that repeats it copies
			// untrusted text into logs and responses.
			if tt.name != "" && strings.Contains(err.Error(), tt.name) {
				t.Errorf("ValidateEventName(%q) = %q, want an error that doesn't repeat the name", tt.name, err)
			}
		})
	}
}

// An untrusted sender must not be able to make the error, which callers may
// log or return, large: not with an oversized name, and not with a name within
// the limit whose every byte needs escaping.
func TestValidateEventNameBoundsErrorSize(t *testing.T) {
	const maxErrLen = 200
	const oversized = "bytes, want at most 64"
	tests := []struct {
		desc string
		name string
		// wantInMsg names the guard that should have rejected it: an oversized
		// name must stop at the length check, before any per-segment work.
		wantInMsg string
	}{
		{"valid shape, oversized", "a_" + strings.Repeat("b", 1<<20), oversized},
		{"control bytes, oversized", "a_" + strings.Repeat("\x00", 1<<20), oversized},
		{"only underscores, oversized", strings.Repeat("_", 1<<20), oversized},
		{"control bytes at the limit", strings.Repeat("\x00", maxEventNameLen), `segment 1: starts with '\x00'`},
		{"control bytes after a letter, at the limit", "a" + strings.Repeat("\x00", maxEventNameLen-1), `segment 1: contains '\x00' at byte 1`},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			err := ValidateEventName(tt.name)
			if !errors.Is(err, ErrInvalidEventName) {
				t.Fatalf("ValidateEventName(%d-byte name) = %v, want an error wrapping ErrInvalidEventName", len(tt.name), err)
			}
			if got := len(err.Error()); got > maxErrLen {
				t.Errorf("ValidateEventName(%d-byte name) error is %d bytes, want at most %d", len(tt.name), got, maxErrLen)
			}
			if !strings.Contains(err.Error(), tt.wantInMsg) {
				t.Errorf("ValidateEventName(%d-byte name) = %q, want it to contain %q", len(tt.name), err, tt.wantInMsg)
			}
		})
	}
}

// An oversized name must stop at the length check before any work that grows
// with its size: splitting 1 MiB of underscores would allocate about 16 MiB.
func TestValidateEventNameRejectsOversizedNameWithoutAllocating(t *testing.T) {
	const maxAlloc = 64 << 10
	name := strings.Repeat("_", 1<<20)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	err := ValidateEventName(name)
	runtime.ReadMemStats(&after)
	if !errors.Is(err, ErrInvalidEventName) {
		t.Fatalf("ValidateEventName(%d-byte name) = %v, want an error wrapping ErrInvalidEventName", len(name), err)
	}
	if got := after.TotalAlloc - before.TotalAlloc; got > maxAlloc {
		t.Errorf("ValidateEventName(%d-byte name) allocated %d bytes, want at most %d", len(name), got, maxAlloc)
	}
}
