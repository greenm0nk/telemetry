package envelope

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"time"
)

// ErrInvalidEventID is wrapped by every error ParseEventID returns.
var ErrInvalidEventID = errors.New("invalid event id")

// EventID is an event's id: a UUID version 7 (RFC 9562), time-ordered and made
// on the device.
type EventID [16]byte

// idLayout is the 36-character form of an id; each x is one hex digit.
const idLayout = "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx"

const (
	// idVersion is the UUID version the contract asks for.
	idVersion = 7
	// idVariant is RFC 9562's variant, the top two bits of byte 8.
	idVariant = 0b10
)

// ParseEventID returns the id s spells, or an error wrapping ErrInvalidEventID
// unless s is a UUID version 7 of RFC 9562's variant in the 36-character form
// with lowercase hex digits. Uppercase is rejected so each id has one spelling,
// and the server's de-duplication can't count one event twice: loosening that
// later keeps every id sent so far valid, tightening it wouldn't.
func ParseEventID(s string) (EventID, error) {
	var id EventID
	if len(s) != len(idLayout) {
		return id, fmt.Errorf("%w: %d bytes, want %d", ErrInvalidEventID, len(s), len(idLayout))
	}
	digits := 0
	for i := range len(s) {
		if idLayout[i] == '-' {
			if s[i] != '-' {
				return id, fmt.Errorf("%w: byte %d is %+q, want '-'", ErrInvalidEventID, i, s[i])
			}
			continue
		}
		v, ok := lowerHexValue(s[i])
		if !ok {
			return id, fmt.Errorf("%w: byte %d is %+q, want a lowercase hex digit 0-9 or a-f", ErrInvalidEventID, i, s[i])
		}
		// An even digit is its byte's high half.
		id[digits/2] |= v << (4 * (1 - digits%2))
		digits++
	}
	if version := id[6] >> 4; version != idVersion {
		return id, fmt.Errorf("%w: UUID version %d, want %d", ErrInvalidEventID, version, idVersion)
	}
	if variant := id[8] >> 6; variant != idVariant {
		return id, fmt.Errorf("%w: variant bits %02b, want %02b (RFC 9562)", ErrInvalidEventID, variant, idVariant)
	}
	return id, nil
}

// NewEventID returns the UUID version 7 for an event recorded at the instant
// at: its first 48 bits are at's Unix time in milliseconds, and its other bits
// come from random, apart from the 6 that hold the version and variant.
func NewEventID(at time.Time, random [10]byte) EventID {
	var id EventID
	var millis [8]byte
	binary.BigEndian.PutUint64(millis[:], uint64(at.UnixMilli()))
	// A version 7 id keeps the low 48 bits.
	copy(id[:6], millis[2:])
	copy(id[6:], random[:])
	id[6] = id[6]&0x0f | idVersion<<4
	id[8] = id[8]&0x3f | idVariant<<6
	return id
}

// String returns the id in the 36-character form with lowercase hex digits,
// the form ParseEventID accepts.
func (id EventID) String() string {
	var b [len(idLayout)]byte
	hex.Encode(b[0:8], id[0:4])
	b[8] = '-'
	hex.Encode(b[9:13], id[4:6])
	b[13] = '-'
	hex.Encode(b[14:18], id[6:8])
	b[18] = '-'
	hex.Encode(b[19:23], id[8:10])
	b[23] = '-'
	hex.Encode(b[24:], id[10:])
	return string(b[:])
}

// lowerHexValue returns the value of the hex digit c, if c is one of 0-9 or
// a-f.
func lowerHexValue(c byte) (byte, bool) {
	switch {
	case '0' <= c && c <= '9':
		return c - '0', true
	case 'a' <= c && c <= 'f':
		return c - 'a' + 10, true
	}
	return 0, false
}
