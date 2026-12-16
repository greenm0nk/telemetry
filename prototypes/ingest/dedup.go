package ingest

import (
	"maps"
	"slices"
	"time"

	"github.com/greenm0nk/telemetry/prototypes/envelope"
)

const (
	// dedupWindow is how long, in ingest time, the writer remembers a stored
	// event. It's measured by when the service received the event, not by the
	// time inside its id, so it holds whatever form ids take later.
	dedupWindow = 48 * time.Hour
	// reorderSlack is kept beyond dedupWindow. Handlers stamp ingested_at
	// before the writer takes their batch, so batches can reach it slightly out
	// of stamp order; the slack keeps an hour that a late batch still needs.
	reorderSlack = time.Hour
	// maxRememberedIDs caps the events remembered, whatever the window: a run
	// that packs simulated days into minutes would otherwise keep every id it
	// sends. Measured at 80 to 113 bytes an event, depending on how full the
	// map's table is, it bounds the ids' live memory near 225 MB. The whole
	// process peaked at about 400 to 530 MB in a packed 10x run, since the
	// collector lets the heap grow to about twice what's live. Forgetting an
	// hour at the cap pauses the writer for up to about 1 s, each time the cap
	// is reached: about every 1.3 simulated days in a packed run at 10x and
	// the typical rate. Beyond about a month of simulated days, forgetting ids
	// one by one leaves the map larger, at about 195 bytes an id, near 390 MB
	// at the cap.
	maxRememberedIDs = 2_000_000
)

// ingestHour numbers an hour of ingest time from the Unix epoch. It's a small
// integer, not a time.Time, so the maps keyed by it hold no pointers and stay
// compact and cheap for the garbage collector to scan.
type ingestHour uint32

func hourNumber(t time.Time) ingestHour {
	//nolint:gosec // G115: ingest times come from the service's own clock, far inside the 490,000 years of hours a uint32 counts.
	return ingestHour(t.Unix() / int64(time.Hour/time.Second))
}

// dedupKey identifies an event for de-duplication: its id within its tenant
// and app, which scope holds as a hash. Two scopes share a hash with odds of
// one in 2^64, and even then drop an event only if it also has the other's
// id.
type dedupKey struct {
	scope uint64
	id    envelope.EventID
}

// recentIDs remembers the events stored recently, with the hour each was
// ingested in. Whole hours are forgotten once they're older than the window,
// or, oldest first, while more events than the limit are remembered. Only the
// writer goroutine touches it.
type recentIDs struct {
	// keepHours is how many hours before the current one are remembered.
	keepHours ingestHour
	limit     int
	hourOf    map[dedupKey]ingestHour
	// byHour lists, in the order added, exactly the keys whose hourOf is
	// that hour.
	byHour map[ingestHour][]dedupKey
}

func newRecentIDs(limit int) recentIDs {
	return recentIDs{
		keepHours: ingestHour((dedupWindow + reorderSlack) / time.Hour),
		limit:     limit,
		hourOf:    make(map[dedupKey]ingestHour),
		byHour:    make(map[ingestHour][]dedupKey),
	}
}

func (r *recentIDs) contains(k dedupKey) bool {
	_, ok := r.hourOf[k]
	return ok
}

// add remembers k as ingested at the instant at.
func (r *recentIDs) add(k dedupKey, at time.Time) {
	hour := hourNumber(at)
	r.hourOf[k] = hour
	r.byHour[hour] = append(r.byHour[hour], k)
}

// undo forgets keys, the last ones added, given in the order they were added,
// exactly as if they'd never been. Each is the last in its hour's list when
// its turn comes, so taking them off the end in reverse leaves every list as
// it was.
func (r *recentIDs) undo(keys []dedupKey) {
	for _, k := range slices.Backward(keys) {
		hour := r.hourOf[k]
		delete(r.hourOf, k)
		rest := r.byHour[hour][:len(r.byHour[hour])-1]
		if len(rest) == 0 {
			delete(r.byHour, hour)
			continue
		}
		r.byHour[hour] = rest
	}
}

// forgetBefore forgets every hour more than keepHours before the hour holding
// now, so an event is remembered for at least the window and at most the
// window plus the slack and an hour.
func (r *recentIDs) forgetBefore(now time.Time) {
	current := hourNumber(now)
	for hour := range r.byHour {
		if hour+r.keepHours < current {
			r.forgetHour(hour)
		}
	}
}

// trim forgets whole hours, oldest first, while more keys than the limit are
// remembered.
func (r *recentIDs) trim() {
	for len(r.hourOf) > r.limit && len(r.byHour) > 0 {
		r.forgetHour(slices.Min(slices.Collect(maps.Keys(r.byHour))))
	}
}

func (r *recentIDs) forgetHour(hour ingestHour) {
	for _, k := range r.byHour[hour] {
		delete(r.hourOf, k)
	}
	delete(r.byHour, hour)
}
