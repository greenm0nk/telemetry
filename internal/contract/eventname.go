// Package contract holds the rules of the telemetry event contract.
package contract

import (
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

// ErrInvalidEventName is wrapped by every error ValidateEventName returns,
// so callers can test for it with errors.Is.
var ErrInvalidEventName = errors.New("invalid event name")

// minSegments is two because a name is at least an object and an action.
const minSegments = 2

// maxEventNameLen is the longest name the contract accepts, in bytes. Valid
// names are ASCII, so bytes and characters agree. It's checked first, so an
// oversized name from an untrusted sender costs no work.
const maxEventNameLen = 64

// ValidateEventName returns an error wrapping ErrInvalidEventName unless name
// follows the contract's naming rule: object_action in snake case, so shared
// events compare across apps. A valid name is at most maxEventNameLen bytes,
// and two or more segments of [a-z][a-z0-9]* joined by single underscores.
// Every segment starts with a letter, so level_2_completed is rejected:
// loosening that later keeps every shipped name valid, tightening it wouldn't.
// The rule also asks for past tense, which can't be checked mechanically, so
// it's left to review.
//
// Errors name the rule, the segment and the byte that broke it, never the
// name itself: the caller already has it, and an untrusted name shouldn't be
// copied into the logs or responses an error ends up in. Segments count from
// 1; a byte offset counts from 0 within its segment.
func ValidateEventName(name string) error {
	if name == "" {
		return fmt.Errorf("%w: empty", ErrInvalidEventName)
	}
	if len(name) > maxEventNameLen {
		return fmt.Errorf("%w: %d bytes, want at most %d", ErrInvalidEventName, len(name), maxEventNameLen)
	}
	segments := strings.Split(name, "_")
	for i, segment := range segments {
		if err := validateSegment(segment); err != nil {
			return fmt.Errorf("%w: segment %d: %w", ErrInvalidEventName, i+1, err)
		}
	}
	if len(segments) < minSegments {
		return fmt.Errorf("%w: one segment, want object_action, at least %d segments joined by underscores",
			ErrInvalidEventName, minSegments)
	}
	return nil
}

// validateSegment checks one underscore-separated part of an event name.
func validateSegment(segment string) error {
	if segment == "" {
		return errors.New("empty, from a leading, trailing or double underscore")
	}
	first, _ := utf8.DecodeRuneInString(segment)
	// %+q quotes in ASCII, so a lookalike such as Cyrillic a (U+0430) shows as
	// its code point instead of passing for the Latin letter it imitates.
	if !isLowerLetter(first) {
		return fmt.Errorf("starts with %+q, want a lowercase letter a-z", first)
	}
	// The first rune is ASCII, so the rest of the segment starts at byte 1.
	for i, r := range segment[1:] {
		if !isLowerLetter(r) && !isDigit(r) {
			return fmt.Errorf("contains %+q at byte %d, want only lowercase letters a-z and digits 0-9", r, i+1)
		}
	}
	return nil
}

func isLowerLetter(r rune) bool {
	return 'a' <= r && r <= 'z'
}

func isDigit(r rune) bool {
	return '0' <= r && r <= '9'
}
