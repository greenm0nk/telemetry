package envelope

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// rfcExample is RFC 9562's example UUID version 7 (appendix A.6), in lowercase.
const rfcExample = "017f22e2-79b0-7cc3-98c4-dc0c0c07398f"

func TestNewEventIDMatchesRFCExample(t *testing.T) {
	// The example's timestamp, 0x017F22E279B0 milliseconds, and its random
	// bits, with the version and variant bits cleared, which NewEventID sets.
	at := time.UnixMilli(0x017F22E279B0)
	random := [10]byte{0x0c, 0xc3, 0x18, 0xc4, 0xdc, 0x0c, 0x0c, 0x07, 0x39, 0x8f}
	if got := NewEventID(at, random).String(); got != rfcExample {
		t.Errorf("NewEventID(%v, %x).String() = %q, want %q", at, random, got, rfcExample)
	}
}

func TestParseEventIDAcceptsVersion7(t *testing.T) {
	tests := []struct {
		desc string
		id   string
	}{
		{"RFC 9562 example", rfcExample},
		{"lowest random bits", "00000000-0000-7000-8000-000000000000"},
		{"highest random bits", "ffffffff-ffff-7fff-bfff-ffffffffffff"},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			id, err := ParseEventID(tt.id)
			if err != nil {
				t.Fatalf("ParseEventID(%q) = %v, want nil", tt.id, err)
			}
			if got := id.String(); got != tt.id {
				t.Errorf("ParseEventID(%q).String() = %q, want the same id back", tt.id, got)
			}
		})
	}
}

func TestParseEventIDRejectsOtherIDs(t *testing.T) {
	tests := []struct {
		desc string
		id   string
		// wantInMsg names the rule that should have rejected it, so a broken
		// guard can't pass on a later check's error.
		wantInMsg string
	}{
		{"empty", "", "0 bytes, want 36"},
		{"without hyphens", "017f22e279b07cc398c4dc0c0c07398f", "32 bytes, want 36"},
		{"one byte long", rfcExample + "0", "37 bytes, want 36"},
		{"uppercase", strings.ToUpper(rfcExample), "byte 3 is 'F', want a lowercase hex digit"},
		{"uppercase later", "017f22e2-79b0-7cc3-98c4-dc0c0c07398F", "byte 35 is 'F'"},
		{"hyphen moved", "017f22e279-b0-7cc3-98c4-dc0c0c07398f", "byte 8 is '7', want '-'"},
		{"braces", "{17f22e2-79b0-7cc3-98c4-dc0c0c07398}", "byte 0 is '{'"},
		{"just past f", "017f22e2-79b0-7cc3-98c4-dc0c0c07398g", "byte 35 is 'g'"},
		{"non-ASCII", "017f22e2-79b0-7cc3-98c4-dc0c0c0739\xc3\xa9", "byte 34 is '\\u00c3'"},
		{"version 4", "017f22e2-79b0-4cc3-98c4-dc0c0c07398f", "UUID version 4, want 7"},
		{"nil UUID", "00000000-0000-0000-0000-000000000000", "UUID version 0, want 7"},
		{"variant 11", "017f22e2-79b0-7cc3-c8c4-dc0c0c07398f", "variant bits 11, want 10"},
		{"variant 0", "017f22e2-79b0-7cc3-78c4-dc0c0c07398f", "variant bits 01, want 10"},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			_, err := ParseEventID(tt.id)
			if !errors.Is(err, ErrInvalidEventID) {
				t.Fatalf("ParseEventID(%q) = %v, want an error wrapping ErrInvalidEventID", tt.id, err)
			}
			if !strings.Contains(err.Error(), tt.wantInMsg) {
				t.Errorf("ParseEventID(%q) = %q, want it to contain %q", tt.id, err, tt.wantInMsg)
			}
		})
	}
}

func TestNewEventIDRoundTrips(t *testing.T) {
	at := time.Date(2026, 11, 1, 13, 45, 6, 789_000_000, time.UTC)
	random := [10]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}
	want := NewEventID(at, random)
	got, err := ParseEventID(want.String())
	if err != nil {
		t.Fatalf("ParseEventID(NewEventID(...).String()) = %v, want nil", err)
	}
	if got != want {
		t.Errorf("ParseEventID(%q) = %x, want %x", want.String(), got, want)
	}
}
