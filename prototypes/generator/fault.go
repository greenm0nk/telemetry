package generator

import (
	"context"
	"math/rand/v2"
	"slices"

	"github.com/greenm0nk/telemetry/prototypes/envelope"
)

// badEventName is the name a bad batch's first event gets, for a 400: the
// contract wants lowercase, which a client with a casing bug might not send.
const badEventName = "Task_completed"

// faultStream is the second half of the bad batches' seed. It isn't
// pcgStream, so choosing them draws nothing from the batches' own sequence,
// and the batches are the same whatever the share.
const faultStream = 0xbad

// fault is a deliberate mistake in a batch, so the service refuses it.
type fault int

const (
	// noFault sends the batch as it is.
	noFault fault = iota
	// badName renames the batch's first event to one the contract refuses,
	// for a 400.
	badName
	// noEncoding leaves out the Content-Encoding header, for a 415.
	noEncoding
)

// post sends batch through p with f's mistake in it.
func (f fault) post(ctx context.Context, p *Poster, batch envelope.Batch) error {
	switch f {
	case badName:
		return p.Post(ctx, withBadName(batch))
	case noEncoding:
		return p.postUnencoded(ctx, batch)
	default:
		return p.Post(ctx, batch)
	}
}

// withBadName returns batch with its first event renamed to badEventName,
// leaving the events of the batch it was given as they were. The batch must
// have an event, as every batch Generate makes does.
func withBadName(batch envelope.Batch) envelope.Batch {
	batch.Events = slices.Clone(batch.Events)
	batch.Events[0].Name = badEventName
	return batch
}

// faultPicker chooses which batches are bad, from a seed: each batch with the
// chance share, and each bad one, with even odds, with a bad name or without
// its encoding. It isn't safe for concurrent use.
type faultPicker struct {
	rng   *rand.Rand
	share float64
}

func newFaultPicker(seed uint64, share float64) faultPicker {
	return faultPicker{
		rng:   rand.New(rand.NewPCG(seed, faultStream)), //nolint:gosec // G404: the bad batches need a reproducible seed, not unpredictable numbers.
		share: share,
	}
}

// next returns the next batch's fault.
func (p faultPicker) next() fault {
	if p.rng.Float64() >= p.share {
		return noFault
	}
	if p.rng.IntN(2) == 0 {
		return badName
	}
	return noEncoding
}
