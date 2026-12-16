package generator

import (
	"bytes"
	"math"
	"slices"
	"testing"

	"github.com/greenm0nk/telemetry/internal/contract"
	"github.com/greenm0nk/telemetry/prototypes/envelope"
)

// faultDraws returns the first n faults a picker from seed chooses at share.
func faultDraws(seed uint64, share float64, n int) []fault {
	p := newFaultPicker(seed, share)
	faults := make([]fault, n)
	for i := range faults {
		faults[i] = p.next()
	}
	return faults
}

// The same seed picks the same faults, another seed others; the share bad is
// the one asked for, and the bad are split evenly between the two faults.
func TestFaultPickerChoosesTheShareFromTheSeed(t *testing.T) {
	const draws, share = 10_000, 0.1
	first := faultDraws(1, share, draws)
	if again := faultDraws(1, share, draws); !slices.Equal(first, again) {
		t.Errorf("seed 1 picked different faults on a second run")
	}
	if other := faultDraws(2, share, draws); slices.Equal(first, other) {
		t.Errorf("seeds 1 and 2 picked the same faults")
	}
	counts := make(map[fault]int)
	for _, f := range first {
		counts[f]++
	}
	bad := counts[badName] + counts[noEncoding]
	// A share of 10,000 draws at 0.1 has a standard deviation of 0.003, and
	// half of about 1,000 bad ones one of 0.016: each bound is over three.
	if got := float64(bad) / draws; math.Abs(got-share) > 0.01 {
		t.Errorf("%d of %d batches bad, a share of %.3f; want %.2f within 0.01", bad, draws, got, share)
	}
	if got := float64(counts[badName]) / float64(bad); math.Abs(got-0.5) > 0.05 {
		t.Errorf("%d of %d bad batches have a bad name, a share of %.3f; want half within 0.05", counts[badName], bad, got)
	}
}

// A share of 0 makes no batch bad, and a share of 1 every batch.
func TestFaultPickerAtTheEnds(t *testing.T) {
	isFault := func(f fault) bool { return f != noFault }
	if faults := faultDraws(1, 0, 1000); slices.ContainsFunc(faults, isFault) {
		t.Errorf("share 0 made a batch bad")
	}
	if faults := faultDraws(1, 1, 1000); slices.Contains(faults, noFault) {
		t.Errorf("share 1 left a batch as it was")
	}
}

// withBadName gives the first event a name the contract refuses, changes
// nothing else, and leaves the batch it was given as it was.
func TestWithBadNameBreaksOnlyTheFirstName(t *testing.T) {
	batch := collect(t, testConfig())[0]
	before := encoded(t, []envelope.Batch{batch})
	bad := withBadName(batch)
	if err := contract.ValidateEventName(bad.Events[0].Name); err == nil {
		t.Errorf("bad name %q passes the contract's rule", bad.Events[0].Name)
	}
	if !bytes.Equal(encoded(t, []envelope.Batch{batch}), before) {
		t.Errorf("withBadName changed the batch it was given")
	}
	bad.Events[0].Name = batch.Events[0].Name
	if !bytes.Equal(encoded(t, []envelope.Batch{bad}), before) {
		t.Errorf("withBadName changed more than the first event's name")
	}
}
