package ingest

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"time"
)

const (
	// hourFileLayout names an hour file after its hour of ingested_at, in UTC.
	hourFileLayout = "2006-01-02T15"
	// runLayout names a run of the service after its start, in UTC.
	runLayout = "20060102T150405Z"
)

// HourFiles is the base's sink: newline-delimited JSON, a line per record, in
// one file per hour of ingested_at under a directory. That's the raw zone,
// with a local directory standing in for object storage.
//
// Each run writes its own files, named for the hour and the run, and creates
// each one exclusively, so two services on one directory never share a file.
// Each hour's part of a batch is written in one call, and a write that fails is
// cut back, so it leaves no part of a line; the service stamps a batch with
// one time, so its batches are always one part. A partial last line can still
// be left, and no later run cuts it back, when the process crashes or is
// killed during a write, or when a failed write's cut-back fails too and no
// later batch goes to that hour. A reader should skip a final line that has no newline.
//
// A batch stamped just before an hour ends can be written just after it, so an
// hour's file can still grow briefly after its hour: a loader shouldn't treat
// it as finished the moment its hour ends.
//
// It isn't safe for concurrent use; the service's writer is its only caller.
type HourFiles struct {
	root   *os.Root
	logger *slog.Logger
	run    string
	// open opens a file in root with flag, and mode 0o600 if it creates one.
	// Tests replace it to wrap the files it opens in ones that fail.
	open func(name string, flag int) (hourFile, error)
	// created holds the names of the files this run created, the only ones
	// it reopens, each with its size after its last good write.
	created map[string]int64
	// The open file, which every write goes to, its name and its hour; file
	// is nil until a write needs one, and after a failed write.
	file hourFile
	name string
	hour time.Time
	// buf holds one part of a batch, encoded, until it's written in one call.
	buf bytes.Buffer
	enc *json.Encoder
}

// hourFile is an open hour file: the methods HourFiles calls on one, which
// *os.File has.
type hourFile interface {
	io.WriteSeeker
	io.Closer
	Truncate(size int64) error
	Name() string
}

// OpenHourFiles returns a sink writing hour files under dir, creating dir if
// it doesn't exist. It logs each file it creates to logger.
func OpenHourFiles(dir string, logger *slog.Logger) (*HourFiles, error) {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, fmt.Errorf("create data directory: %w", err)
	}
	run, err := newRunID(time.Now())
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, fmt.Errorf("open data directory: %w", err)
	}
	s := &HourFiles{root: root, logger: logger, run: run, created: make(map[string]int64)}
	s.open = func(name string, flag int) (hourFile, error) {
		file, err := root.OpenFile(name, flag, 0o600)
		if err != nil {
			// A nil *os.File in an hourFile isn't a nil hourFile.
			return nil, err
		}
		return file, nil
	}
	s.enc = json.NewEncoder(&s.buf)
	// NDJSON isn't HTML: escaping <, > and & would only make lines longer, up
	// to six times for a header made of them.
	s.enc.SetEscapeHTML(false)
	return s, nil
}

// newRunID names a run that started at start: the time to the second, in UTC,
// and a random suffix, so two runs started in the same second still differ.
func newRunID(start time.Time) (string, error) {
	var suffix [4]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		return "", fmt.Errorf("make run id: %w", err)
	}
	return start.UTC().Format(runLayout) + "-" + hex.EncodeToString(suffix[:]), nil
}

// hourFileName returns the name of run's file for the records ingested during
// the hour that holds t.
func hourFileName(t time.Time, run string) string {
	return "events-" + t.UTC().Format(hourFileLayout) + "Z-" + run + ".ndjson"
}

// hourOf returns the hour, in UTC, of the record's ingested_at.
func hourOf(record Record) time.Time {
	return record.IngestedAt.UTC().Truncate(time.Hour)
}

// Write writes the records to their hours' files and returns once they've
// reached the operating system. It doesn't sync to disk: a prototype trades
// that durability for speed.
func (s *HourFiles) Write(_ context.Context, records []Record) error {
	for len(records) > 0 {
		hour := hourOf(records[0])
		n := slices.IndexFunc(records, func(r Record) bool { return !hourOf(r).Equal(hour) })
		if n < 0 {
			n = len(records)
		}
		if err := s.writePart(hour, records[:n]); err != nil {
			return err
		}
		records = records[n:]
	}
	return nil
}

// Close closes the open file, then the directory.
func (s *HourFiles) Close() error {
	return errors.Join(s.closeFile(), s.root.Close())
}

// writePart writes records, all ingested in hour, to hour's file in one call.
// If the write fails, the file is cut back to its size before it, so no part
// of a line is left behind.
func (s *HourFiles) writePart(hour time.Time, records []Record) error {
	s.buf.Reset()
	for _, record := range records {
		if err := s.enc.Encode(record); err != nil {
			return fmt.Errorf("encode record: %w", err)
		}
	}
	if err := s.use(hour); err != nil {
		return err
	}
	n, err := s.file.Write(s.buf.Bytes())
	if err != nil {
		return s.rollBack(fmt.Errorf("write %s: %w", s.file.Name(), err))
	}
	s.created[s.name] += int64(n)
	return nil
}

// rollBack cuts the open file back to its size before the failed write, and
// closes it without writing anything more, so the next write reopens it
// cleanly. It returns cause joined with any error from doing so; if the cut
// fails, the reopen makes it.
func (s *HourFiles) rollBack(cause error) error {
	err := errors.Join(cause, s.file.Truncate(s.created[s.name]), s.file.Close())
	s.file = nil
	return err
}

// use makes hour's file the open one.
func (s *HourFiles) use(hour time.Time) error {
	if s.file != nil && hour.Equal(s.hour) {
		return nil
	}
	if err := s.closeFile(); err != nil {
		return err
	}
	name := hourFileName(hour, s.run)
	file, err := s.openFile(name)
	if err != nil {
		return err
	}
	s.file, s.name, s.hour = file, name, hour
	return nil
}

// openFile opens name for writing where its last good write ended. A name
// this run hasn't created yet is created, and must not exist already.
func (s *HourFiles) openFile(name string) (hourFile, error) {
	if _, ok := s.created[name]; ok {
		return s.reopenFile(name)
	}
	file, err := s.open(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL)
	if err != nil {
		return nil, fmt.Errorf("create hour file: %w", err)
	}
	s.created[name] = 0
	s.logger.Info("hour file created", "file", name)
	return file, nil
}

// reopenFile opens name, a file this run created, cut back to where its last
// good write ended: a failed write whose rollback couldn't cut the file left
// part of a line there, which the next record would be appended to. Writes go
// there through the file's offset rather than O_APPEND: on Windows an
// append-only handle can't be truncated, which rollBack needs.
func (s *HourFiles) reopenFile(name string) (hourFile, error) {
	file, err := s.open(name, os.O_WRONLY)
	if err != nil {
		return nil, fmt.Errorf("reopen hour file: %w", err)
	}
	size := s.created[name]
	if err := file.Truncate(size); err != nil {
		return nil, errors.Join(fmt.Errorf("reopen hour file: %w", err), file.Close())
	}
	if _, err := file.Seek(size, io.SeekStart); err != nil {
		return nil, errors.Join(fmt.Errorf("reopen hour file: %w", err), file.Close())
	}
	return file, nil
}

// closeFile closes the open file, if there is one.
func (s *HourFiles) closeFile() error {
	if s.file == nil {
		return nil
	}
	err := s.file.Close()
	s.file = nil
	if err != nil {
		return fmt.Errorf("close hour file: %w", err)
	}
	return nil
}
