package generator

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/greenm0nk/telemetry/prototypes/envelope"
)

// maxAnswerBytes bounds how much of the ingest service's answer is read.
const maxAnswerBytes = 64 << 10

// Poster sends batches to the ingest service as gzip JSON and totals its
// answers. It isn't safe for concurrent use.
type Poster struct {
	client *http.Client
	url    string
	// zw is reset for each batch: a new gzip writer allocates about 1 MB,
	// which at 10x would keep the garbage collector busy.
	zw     *gzip.Writer
	totals Totals
	// failed counts the answers other than 200, by status code.
	failed map[int]int
}

// Totals counts the batches a Poster sent that the service answered with a
// 200, and what it answered.
type Totals struct {
	Batches    int
	Events     int
	Accepted   int
	Duplicates int
}

// NewPoster returns a Poster sending to url, the service's POST /v1/events.
func NewPoster(client *http.Client, url string) *Poster {
	return &Poster{client: client, url: url, zw: gzip.NewWriter(io.Discard), failed: make(map[int]int)}
}

// Totals returns the counts so far.
func (p *Poster) Totals() Totals {
	return p.totals
}

// Post sends one batch and adds the service's answer to the totals. Any answer
// but 200 is a *statusError carrying the service's status and message.
func (p *Poster) Post(ctx context.Context, batch envelope.Batch) error {
	req, err := p.request(ctx, batch)
	if err != nil {
		return err
	}
	return p.do(req, len(batch.Events))
}

// postUnencoded is Post without the Content-Encoding header, though the body
// is still gzip: a client's mistake, which the service answers with a 415.
func (p *Poster) postUnencoded(ctx context.Context, batch envelope.Batch) error {
	req, err := p.request(ctx, batch)
	if err != nil {
		return err
	}
	req.Header.Del("Content-Encoding")
	return p.do(req, len(batch.Events))
}

// request returns the request that posts batch as gzip JSON.
func (p *Poster) request(ctx context.Context, batch envelope.Batch) (*http.Request, error) {
	body, err := p.gzipJSON(batch)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.url, body)
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")
	return req, nil
}

// do sends req, which carries a batch of the given number of events, and adds
// the service's answer to the totals.
func (p *Poster) do(req *http.Request, events int) (err error) {
	resp, err := p.client.Do(req)
	if err != nil {
		return fmt.Errorf("post batch: %w", err)
	}
	defer func() { err = errors.Join(err, resp.Body.Close()) }()
	if resp.StatusCode != http.StatusOK {
		p.failed[resp.StatusCode]++
	}
	result, err := readResult(resp)
	if err != nil {
		return err
	}
	p.totals.Batches++
	p.totals.Events += events
	p.totals.Accepted += result.Accepted
	p.totals.Duplicates += result.Duplicates
	return nil
}

// statusError is Post's error for an answer other than 200.
type statusError struct {
	// code is the answer's status code, such as 400, and status its status
	// line, such as "400 Bad Request".
	code    int
	status  string
	message []byte
}

func (e *statusError) Error() string {
	return fmt.Sprintf("ingest answered %s: %s", e.status, e.message)
}

// gzipJSON returns v as gzip-compressed JSON, in a new buffer: the request
// that sends it keeps it.
func (p *Poster) gzipJSON(v any) (*bytes.Buffer, error) {
	var buf bytes.Buffer
	p.zw.Reset(&buf)
	if err := json.NewEncoder(p.zw).Encode(v); err != nil {
		return nil, fmt.Errorf("encode batch: %w", err)
	}
	if err := p.zw.Close(); err != nil {
		return nil, fmt.Errorf("compress batch: %w", err)
	}
	return &buf, nil
}

// readResult reads the service's answer. It reads the whole answer, so the
// connection can carry the next batch.
func readResult(resp *http.Response) (envelope.Result, error) {
	answer, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswerBytes))
	if err != nil {
		return envelope.Result{}, fmt.Errorf("read answer: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return envelope.Result{}, &statusError{code: resp.StatusCode, status: resp.Status, message: bytes.TrimSpace(answer)}
	}
	var result envelope.Result
	if err := json.Unmarshal(answer, &result); err != nil {
		return envelope.Result{}, fmt.Errorf("decode answer: %w", err)
	}
	return result, nil
}
