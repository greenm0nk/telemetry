package ingest

import (
	"context"
	"net"
	"strconv"
	"time"

	"go.opentelemetry.io/otel/semconv/v1.43.0/dbconv"

	"github.com/greenm0nk/telemetry/prototypes/envelope"
)

// Record is one accepted event as a sink stores it: its batch's header, the
// event, and when the service received it. It holds nothing from the request
// itself, so no client address can reach a sink.
type Record struct {
	envelope.Header
	envelope.Event
	IngestedAt time.Time `json:"ingested_at"`
}

// Sink stores accepted records. The service's writer goroutine is its only
// caller, so an implementation needs no synchronization of its own.
//
// The writer calls Write once for each batch with new events, or, for a
// GroupingSink, once for a group of batches, with at least one record. Write
// returns once the records are stored, since the service acknowledges a batch
// only after that. It must also return soon after ctx is cancelled, which
// happens only when the service stops, and a Write that hangs holds up every
// batch behind it, so a sink that talks to a database should bound each write
// itself, with a per-write timeout, say. A local file write counts as soon: it
// can't be cancelled, and returns quickly, so HourFiles ignores ctx.
//
// A Write that panics fails every batch in it, and the same sink gets the next
// write, so Write must release what it holds for a write with defer.
type Sink interface {
	Write(ctx context.Context, records []Record) error
}

// GroupingSink is a Sink that stores fewer, larger writes better, as
// ClickHouse does. The writer stores the new events of the batches waiting
// for it, as Grouping says, in one Write, and answers each batch only once
// that Write returns. Any other sink gets one batch per Write.
type GroupingSink interface {
	Sink
	// Grouping says how the writer groups batches for this sink.
	Grouping() Grouping
}

// Grouping is how the writer groups batches into one Write.
type Grouping struct {
	// MaxBatches is the most batches one Write holds; 1 or less groups none.
	MaxBatches int
	// Wait is how long, after taking a batch, the writer waits for more to
	// join it. With 0 it takes only those already waiting, so no batch waits
	// for others to arrive.
	Wait time.Duration
}

// DatabaseSink is a Sink that stores records in a database. The service
// records each of its writes, a panic's included, as one database operation
// in the ops metrics' db.client.operation.duration, with db.system.name from
// DBSystemName. The writes of a sink that isn't one, such as HourFiles, aren't
// recorded there.
type DatabaseSink interface {
	Sink
	// DBSystemName names the database as the semantic conventions'
	// db.system.name does, such as dbconv.SystemNamePostgreSQL.
	DBSystemName() dbconv.SystemNameAttr
}

// IsHostPort reports whether addr, a sink's address setting, is a host and a
// TCP port number.
func IsHostPort(addr string) bool {
	host, port, err := net.SplitHostPort(addr)
	if err != nil || host == "" {
		return false
	}
	n, err := strconv.ParseUint(port, 10, 16)
	return err == nil && n > 0
}
