package ingest

import (
	"encoding/json"
	"errors"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
)

// testRecord returns a stored record for event n, ingested at at.
func testRecord(n uint16, at time.Time) Record {
	batch := testBatch(testEvent("task_completed", n))
	return Record{Header: batch.Header, Event: batch.Events[0], IngestedAt: at}
}

func openHourFiles(t *testing.T, dir string) *HourFiles {
	t.Helper()
	sink, err := OpenHourFiles(dir, discardLogger())
	if err != nil {
		t.Fatalf("OpenHourFiles: %v", err)
	}
	return sink
}

func closeHourFiles(t *testing.T, sink *HourFiles) {
	t.Helper()
	if err := sink.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// writeRecords writes records through a new HourFiles sink on dir and closes
// it, as one run of the service would, and returns the run's id.
func writeRecords(t *testing.T, dir string, records ...Record) string {
	t.Helper()
	sink := openHourFiles(t, dir)
	if err := sink.Write(t.Context(), records); err != nil {
		t.Fatalf("Write: %v", err)
	}
	closeHourFiles(t, sink)
	return sink.run
}

// readLines returns each file in dir and its lines.
func readLines(t *testing.T, dir string) map[string][]string {
	t.Helper()
	files := make(map[string][]string)
	for name, content := range readFiles(t, dir) {
		for line := range strings.Lines(content) {
			files[name] = append(files[name], strings.TrimSuffix(line, "\n"))
		}
	}
	return files
}

// readFiles returns each file in dir and its contents.
func readFiles(t *testing.T, dir string) map[string]string {
	t.Helper()
	fsys := os.DirFS(dir)
	entries, err := fs.ReadDir(fsys, ".")
	if err != nil {
		t.Fatalf("read data directory: %v", err)
	}
	files := make(map[string]string)
	for _, e := range entries {
		b, err := fs.ReadFile(fsys, e.Name())
		if err != nil {
			t.Fatalf("read %s: %v", e.Name(), err)
		}
		files[e.Name()] = string(b)
	}
	return files
}

// requireLineCounts fails the test unless dir holds exactly the files in want,
// each with that many lines, every one of them whole JSON.
func requireLineCounts(t *testing.T, dir string, want map[string]int) {
	t.Helper()
	files := readLines(t, dir)
	if got := slices.Sorted(maps.Keys(files)); !slices.Equal(got, slices.Sorted(maps.Keys(want))) {
		t.Fatalf("data directory holds %v, want %v", got, slices.Sorted(maps.Keys(want)))
	}
	for name, lines := range files {
		if len(lines) != want[name] {
			t.Errorf("%s has %d lines, want %d", name, len(lines), want[name])
		}
		for i, line := range lines {
			if !json.Valid([]byte(line)) {
				t.Errorf("%s line %d isn't whole JSON: %q", name, i+1, line)
			}
		}
	}
}

// nov12 returns the given time of day on the tests' day, in UTC.
func nov12(hour, minute, second, nano int) time.Time {
	return time.Date(2026, 11, 12, hour, minute, second, nano, time.UTC)
}

func TestHourFilesWritesOneFilePerHourOfIngestionAndRun(t *testing.T) {
	dir := t.TempDir()
	plusTwo := time.FixedZone("UTC+2", 2*60*60)
	first := writeRecords(t, dir,
		testRecord(1, nov12(13, 0, 0, 0)),
		testRecord(2, nov12(13, 59, 59, 999_999_999)),
		testRecord(3, nov12(14, 0, 0, 0)),
		// Back to the earlier hour, and in another zone: files go by UTC.
		testRecord(4, time.Date(2026, 11, 12, 15, 30, 0, 0, plusTwo)),
	)
	// A restarted service writes its own files.
	second := writeRecords(t, dir, testRecord(5, nov12(13, 45, 0, 0)))

	requireLineCounts(t, dir, map[string]int{
		hourFileName(nov12(13, 0, 0, 0), first):  3,
		hourFileName(nov12(14, 0, 0, 0), first):  1,
		hourFileName(nov12(13, 0, 0, 0), second): 1,
	})
}

// A file is created exclusively, so two runs that somehow share an id fail
// rather than write to one file.
func TestHourFilesNeverShareAFileBetweenRuns(t *testing.T) {
	dir := t.TempDir()
	run := writeRecords(t, dir, testRecord(1, nov12(13, 0, 0, 0)))
	sink := openHourFiles(t, dir)
	sink.run = run
	err := sink.Write(t.Context(), []Record{testRecord(2, nov12(13, 30, 0, 0))})
	closeHourFiles(t, sink)
	if !errors.Is(err, fs.ErrExist) {
		t.Errorf("Write to another run's hour = %v, want an error wrapping fs.ErrExist", err)
	}
	requireLineCounts(t, dir, map[string]int{hourFileName(nov12(13, 0, 0, 0), run): 1})
}

// A record is in its file once Write returns, before Close: a reader of the
// raw zone sees what the service acknowledged.
func TestHourFilesWritesThroughBeforeClose(t *testing.T) {
	dir := t.TempDir()
	sink := openHourFiles(t, dir)
	defer closeHourFiles(t, sink)
	if err := sink.Write(t.Context(), []Record{testRecord(1, testNow())}); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if lines := readLines(t, dir)[hourFileName(testNow(), sink.run)]; len(lines) != 1 {
		t.Errorf("hour file has %d lines before Close, want 1", len(lines))
	}
}

// wrapOpens makes sink pass each file it opens from now on through wrap.
func wrapOpens(sink *HourFiles, wrap func(hourFile) hourFile) {
	open := sink.open
	sink.open = func(name string, flag int) (hourFile, error) {
		file, err := open(name, flag)
		if err != nil {
			return nil, err
		}
		return wrap(file), nil
	}
}

// errDiskFull is the error a tornFile's writes fail with.
var errDiskFull = errors.New("disk full")

// tornFile is an hour file that, while *failing is set, lets all but the end
// of each write reach the file and then fails with errDiskFull, as a disk
// filling up part-way through would.
type tornFile struct {
	hourFile
	failing *bool
}

func (f tornFile) Write(p []byte) (int, error) {
	if !*f.failing {
		return f.hourFile.Write(p)
	}
	n, err := f.hourFile.Write(p[:len(p)-10])
	return n, errors.Join(errDiskFull, err)
}

// tearWrites makes each file sink opens a tornFile, failing while *failing is
// set.
func tearWrites(sink *HourFiles, failing *bool) {
	wrapOpens(sink, func(file hourFile) hourFile { return tornFile{hourFile: file, failing: failing} })
}

// A write that fails part-way leaves no part of its batch in the file, and the
// sink goes on working: the retry in the same hour and the first write of the
// next hour both succeed.
func TestHourFilesRollsBackAFailedWrite(t *testing.T) {
	dir := t.TempDir()
	sink := openHourFiles(t, dir)
	failing := false
	tearWrites(sink, &failing)
	write := func(records ...Record) error { return sink.Write(t.Context(), records) }
	hour := testNow()

	if err := write(testRecord(1, hour), testRecord(2, hour)); err != nil {
		t.Fatalf("first write: %v", err)
	}
	failing = true
	if err := write(testRecord(3, hour), testRecord(4, hour)); !errors.Is(err, errDiskFull) {
		t.Fatalf("write to a full disk = %v, want the disk's error", err)
	}
	failing = false
	if err := write(testRecord(3, hour), testRecord(4, hour)); err != nil {
		t.Errorf("retry: %v", err)
	}
	if err := write(testRecord(5, hour.Add(time.Hour))); err != nil {
		t.Errorf("first write of the next hour: %v", err)
	}
	closeHourFiles(t, sink)

	requireLineCounts(t, dir, map[string]int{
		hourFileName(hour, sink.run):                4,
		hourFileName(hour.Add(time.Hour), sink.run): 1,
	})
}

// A file reopened for an earlier hour, at its end, is cut back to that end on
// a failed write, not to the start, and the retry still succeeds.
func TestHourFilesRollsBackAFailedWriteToAReopenedFile(t *testing.T) {
	dir := t.TempDir()
	sink := openHourFiles(t, dir)
	failing := false
	tearWrites(sink, &failing)
	write := func(records ...Record) error { return sink.Write(t.Context(), records) }
	hour, next := testNow(), testNow().Add(time.Hour)

	if err := write(testRecord(1, hour)); err != nil {
		t.Fatalf("write to the hour: %v", err)
	}
	// Writing the next hour closes the first hour's file.
	if err := write(testRecord(2, next)); err != nil {
		t.Fatalf("write to the next hour: %v", err)
	}
	failing = true
	if err := write(testRecord(3, hour), testRecord(4, hour)); !errors.Is(err, errDiskFull) {
		t.Fatalf("write to the reopened file on a full disk = %v, want the disk's error", err)
	}
	failing = false
	if err := write(testRecord(3, hour), testRecord(4, hour)); err != nil {
		t.Errorf("retry: %v", err)
	}
	closeHourFiles(t, sink)

	requireLineCounts(t, dir, map[string]int{
		hourFileName(hour, sink.run): 3,
		hourFileName(next, sink.run): 1,
	})
}

// tornClosedFile is a tornFile that, while *failing is set, also closes the
// file after each torn write, as a disk failing outright would: the rollback
// can't cut the file back, and the torn line stays in it.
type tornClosedFile struct {
	tornFile
}

func (f tornClosedFile) Write(p []byte) (int, error) {
	n, err := f.tornFile.Write(p)
	if *f.failing {
		err = errors.Join(err, f.Close())
	}
	return n, err
}

// tearWritesAndClose makes each file sink opens a tornClosedFile, failing
// while *failing is set.
func tearWritesAndClose(sink *HourFiles, failing *bool) {
	wrapOpens(sink, func(file hourFile) hourFile {
		return tornClosedFile{tornFile{hourFile: file, failing: failing}}
	})
}

// When a failed write's rollback can't cut the file back, the next write to
// that hour cuts it back before writing, so the file never holds part of a
// line.
func TestHourFilesCutsBackALineTheRollbackLeft(t *testing.T) {
	dir := t.TempDir()
	sink := openHourFiles(t, dir)
	failing := false
	tearWritesAndClose(sink, &failing)
	write := func(records ...Record) error { return sink.Write(t.Context(), records) }
	hour := testNow()

	if err := write(testRecord(1, hour)); err != nil {
		t.Fatalf("first write: %v", err)
	}
	failing = true
	err := write(testRecord(2, hour), testRecord(3, hour))
	if !errors.Is(err, errDiskFull) || !errors.Is(err, os.ErrClosed) {
		t.Fatalf("write to a failed disk = %v, want the disk's error and the rollback's failure", err)
	}
	failing = false
	if err := write(testRecord(2, hour), testRecord(3, hour)); err != nil {
		t.Errorf("retry: %v", err)
	}
	closeHourFiles(t, sink)

	requireLineCounts(t, dir, map[string]int{hourFileName(hour, sink.run): 3})
}

// writeThenTear writes record 1 to hour, then records 2 and 3 with *failing
// set, so that write tears, and clears *failing again.
func writeThenTear(t *testing.T, sink *HourFiles, failing *bool, hour time.Time) {
	t.Helper()
	if err := sink.Write(t.Context(), []Record{testRecord(1, hour)}); err != nil {
		t.Fatalf("first write: %v", err)
	}
	*failing = true
	if err := sink.Write(t.Context(), []Record{testRecord(2, hour), testRecord(3, hour)}); !errors.Is(err, errDiskFull) {
		t.Fatalf("write to a full disk = %v, want the disk's error", err)
	}
	*failing = false
}

// After a torn write the rollback couldn't cut back, the next batch to that
// hour is a different one, shorter than the torn part. A retry of the same
// records, as in the tests above, would cover any torn bytes left behind one
// for one, and hide them.
func TestHourFilesCutsBackALineTheRollbackLeftBeforeAShorterBatch(t *testing.T) {
	dir := t.TempDir()
	sink := openHourFiles(t, dir)
	failing := false
	tearWritesAndClose(sink, &failing)
	hour := testNow()

	writeThenTear(t, sink, &failing, hour)
	if err := sink.Write(t.Context(), []Record{testRecord(4, hour)}); err != nil {
		t.Errorf("next write: %v", err)
	}
	closeHourFiles(t, sink)

	requireLineCounts(t, dir, map[string]int{hourFileName(hour, sink.run): 2})
}

// The same, after a torn write the rollback could cut back.
func TestHourFilesRollsBackAFailedWriteBeforeAShorterBatch(t *testing.T) {
	dir := t.TempDir()
	sink := openHourFiles(t, dir)
	failing := false
	tearWrites(sink, &failing)
	hour := testNow()

	writeThenTear(t, sink, &failing, hour)
	if err := sink.Write(t.Context(), []Record{testRecord(4, hour)}); err != nil {
		t.Errorf("next write: %v", err)
	}
	closeHourFiles(t, sink)

	requireLineCounts(t, dir, map[string]int{hourFileName(hour, sink.run): 2})
}

// The rollback cuts a failed write back at once, not at the next write to its
// hour, which may never come: a sink closed straight after, as at shutdown,
// holds only whole lines.
func TestHourFilesRollsBackAFailedWriteBeforeClose(t *testing.T) {
	dir := t.TempDir()
	sink := openHourFiles(t, dir)
	failing := false
	tearWrites(sink, &failing)
	hour := testNow()

	writeThenTear(t, sink, &failing, hour)
	closeHourFiles(t, sink)

	requireLineCounts(t, dir, map[string]int{hourFileName(hour, sink.run): 1})
}

// The rollback cuts back to the end of every earlier good write, not just the
// last one: a file's good size is the sum of its writes, so two stored batches
// followed by a torn one keep both earlier lines.
func TestHourFilesRollsBackToTheEndOfEveryEarlierWrite(t *testing.T) {
	dir := t.TempDir()
	sink := openHourFiles(t, dir)
	failing := false
	tearWrites(sink, &failing)
	hour := testNow()
	for _, n := range []uint16{1, 2} {
		if err := sink.Write(t.Context(), []Record{testRecord(n, hour)}); err != nil {
			t.Fatalf("write %d: %v", n, err)
		}
	}
	failing = true
	if err := sink.Write(t.Context(), []Record{testRecord(3, hour)}); !errors.Is(err, errDiskFull) {
		t.Fatalf("write to a full disk = %v, want the disk's error", err)
	}
	failing = false
	closeHourFiles(t, sink)
	requireLineCounts(t, dir, map[string]int{hourFileName(hour, sink.run): 2})
}

// A torn first write to a new hour's file leaves the file behind, so the retry
// must reopen the file this run created; creating it again would fail on the
// existing file, and every retry in that hour with it.
func TestHourFilesRetriesAFirstWriteThatTore(t *testing.T) {
	dir := t.TempDir()
	sink := openHourFiles(t, dir)
	failing := true
	tearWrites(sink, &failing)
	hour := testNow()
	if err := sink.Write(t.Context(), []Record{testRecord(1, hour)}); !errors.Is(err, errDiskFull) {
		t.Fatalf("first write to a full disk = %v, want the disk's error", err)
	}
	failing = false
	if err := sink.Write(t.Context(), []Record{testRecord(1, hour)}); err != nil {
		t.Errorf("retry: %v", err)
	}
	closeHourFiles(t, sink)
	requireLineCounts(t, dir, map[string]int{hourFileName(hour, sink.run): 1})
}

// A torn write's rollback closes the file it went to, so a failed write
// leaks no handle; the next write opens the file afresh.
func TestHourFilesRollbackClosesTheFile(t *testing.T) {
	dir := t.TempDir()
	sink := openHourFiles(t, dir)
	defer closeHourFiles(t, sink)
	failing := true
	var opened *recordingFile
	wrapOpens(sink, func(file hourFile) hourFile {
		opened = &recordingFile{hourFile: file}
		return tornFile{hourFile: opened, failing: &failing}
	})
	if err := sink.Write(t.Context(), []Record{testRecord(1, testNow())}); !errors.Is(err, errDiskFull) {
		t.Fatalf("write to a full disk = %v, want the disk's error", err)
	}
	if opened == nil || !opened.closed {
		t.Error("the file a torn write went to was left open")
	}
}

// A data directory that doesn't exist yet is created with its parents: a fresh
// clone has no prototypes/data until the service's first run.
func TestOpenHourFilesCreatesAMissingDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "a", "b")
	sink, err := OpenHourFiles(dir, discardLogger())
	if err != nil {
		t.Fatalf("OpenHourFiles on a missing directory: %v", err)
	}
	closeHourFiles(t, sink)
}

// A file this run created that's gone when it's reopened fails the write,
// rather than being made afresh without its records; the sink goes on
// writing the other hours.
func TestHourFilesFailsAWriteWhenItsFileIsGone(t *testing.T) {
	dir := t.TempDir()
	sink := openHourFiles(t, dir)
	write := func(records ...Record) error { return sink.Write(t.Context(), records) }
	hour, next := testNow(), testNow().Add(time.Hour)

	if err := write(testRecord(1, hour)); err != nil {
		t.Fatalf("write to the hour: %v", err)
	}
	// Writing the next hour closes the first hour's file, so it can be
	// removed on every platform.
	if err := write(testRecord(2, next)); err != nil {
		t.Fatalf("write to the next hour: %v", err)
	}
	if err := os.Remove(filepath.Join(dir, hourFileName(hour, sink.run))); err != nil {
		t.Fatalf("remove the hour's file: %v", err)
	}
	err := write(testRecord(3, hour))
	if !errors.Is(err, fs.ErrNotExist) || !strings.Contains(err.Error(), "reopen hour file") {
		t.Errorf("write to the hour whose file is gone = %v, want the reopen to fail as not found", err)
	}
	if err := write(testRecord(4, next)); err != nil {
		t.Errorf("write to the next hour after the failure: %v", err)
	}
	closeHourFiles(t, sink)

	requireLineCounts(t, dir, map[string]int{hourFileName(next, sink.run): 2})
}

// closeFails is an hour file whose Close closes the real file, so nothing
// leaks, and then reports errIO, as a disk's I/O error on close would.
type closeFails struct{ hourFile }

func (f closeFails) Close() error { return errors.Join(f.hourFile.Close(), errIO) }

// A failure closing the previous hour's file fails the batch for the next hour
// without creating its file, and the sink recovers: the retry writes the next
// hour, and the earlier hour keeps its line.
func TestHourFilesRecoversWhenClosingThePreviousHourFails(t *testing.T) {
	dir := t.TempDir()
	sink := openHourFiles(t, dir)
	first := true
	wrapOpens(sink, func(file hourFile) hourFile {
		if !first {
			return file
		}
		first = false
		return closeFails{file}
	})
	write := func(records ...Record) error { return sink.Write(t.Context(), records) }
	hour, next := testNow(), testNow().Add(time.Hour)

	if err := write(testRecord(1, hour)); err != nil {
		t.Fatalf("write to the hour: %v", err)
	}
	err := write(testRecord(2, next))
	if !errors.Is(err, errIO) || !strings.Contains(err.Error(), "close hour file") {
		t.Fatalf("write to the next hour = %v, want the previous hour's file failing to close", err)
	}
	requireLineCounts(t, dir, map[string]int{hourFileName(hour, sink.run): 1})
	if err := write(testRecord(2, next)); err != nil {
		t.Errorf("retry of the next hour: %v", err)
	}
	closeHourFiles(t, sink)
	requireLineCounts(t, dir, map[string]int{hourFileName(hour, sink.run): 1, hourFileName(next, sink.run): 1})
}

// errIO is the error a failing file's Truncate, Seek or Close returns, as a
// disk's I/O error would.
var errIO = errors.New("input/output error")

// recordingFile is an hour file that records whether it was written to or
// closed.
type recordingFile struct {
	hourFile
	written, closed bool
}

func (f *recordingFile) Write(p []byte) (int, error) {
	f.written = true
	return f.hourFile.Write(p)
}

func (f *recordingFile) Close() error {
	f.closed = true
	return f.hourFile.Close()
}

// truncateFails is a recordingFile whose Truncate fails with errIO.
type truncateFails struct{ *recordingFile }

func (truncateFails) Truncate(int64) error { return errIO }

// seekFails is a recordingFile whose Seek fails with errIO.
type seekFails struct{ *recordingFile }

func (seekFails) Seek(int64, int) (int64, error) { return 0, errIO }

// A file reopened for an earlier hour that can't be cut back to where its last
// good write ended, or have its offset put there, is closed again and fails
// the write, with nothing written to it.
func TestHourFilesClosesAFileWhoseReopenFails(t *testing.T) {
	tests := []struct {
		desc string
		fail func(*recordingFile) hourFile
	}{
		{"truncate fails", func(f *recordingFile) hourFile { return truncateFails{f} }},
		{"seek fails", func(f *recordingFile) hourFile { return seekFails{f} }},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			requireFailedReopenClosesTheFile(t, tt.fail)
		})
	}
}

// requireFailedReopenClosesTheFile writes an hour, then the next hour, which
// closes the first hour's file, then the first hour again, whose file is
// reopened through fail. It fails the test unless that write fails with the
// reopen's error, and the reopened file is closed, never written to and left
// as it was.
func requireFailedReopenClosesTheFile(t *testing.T, fail func(*recordingFile) hourFile) {
	t.Helper()
	dir := t.TempDir()
	sink := openHourFiles(t, dir)
	defer closeHourFiles(t, sink)
	write := func(records ...Record) error { return sink.Write(t.Context(), records) }
	hour, next := testNow(), testNow().Add(time.Hour)

	if err := write(testRecord(1, hour)); err != nil {
		t.Fatalf("write to the hour: %v", err)
	}
	// Writing the next hour closes the first hour's file.
	if err := write(testRecord(2, next)); err != nil {
		t.Fatalf("write to the next hour: %v", err)
	}
	name := hourFileName(hour, sink.run)
	before := readFiles(t, dir)[name]
	var reopened *recordingFile
	wrapOpens(sink, func(file hourFile) hourFile {
		reopened = &recordingFile{hourFile: file}
		return fail(reopened)
	})

	err := write(testRecord(3, hour))
	if !errors.Is(err, errIO) || !strings.Contains(err.Error(), "reopen hour file") {
		t.Errorf("write to the hour whose reopen fails = %v, want the reopen's error", err)
	}
	if reopened == nil {
		t.Fatal("the hour's file wasn't reopened")
	}
	if !reopened.closed {
		t.Error("the file whose reopen failed was left open")
	}
	if reopened.written {
		t.Error("the file whose reopen failed was written to")
	}
	if after := readFiles(t, dir)[name]; after != before {
		t.Errorf("the hour's file holds %q after the failed reopen, want %q as before", after, before)
	}
}

// NDJSON isn't HTML, so <, > and & are stored as they are.
func TestHourFilesDoesNotEscapeHTML(t *testing.T) {
	dir := t.TempDir()
	record := testRecord(1, testNow())
	record.App = "<a&b>"
	run := writeRecords(t, dir, record)
	lines := readLines(t, dir)[hourFileName(testNow(), run)]
	if len(lines) != 1 || !strings.Contains(lines[0], `"app":"<a&b>"`) {
		t.Errorf("hour file lines %q, want one with the app stored unescaped", lines)
	}
}

// A line carries every envelope field and ingested_at, so the raw zone can be
// replayed into any store.
func TestHourFilesStoresEveryEnvelopeField(t *testing.T) {
	dir := t.TempDir()
	record := testRecord(1, testNow())
	// Optional fields, set so the test sees them.
	record.Region = "GB"
	record.Subject.ID = "subject"
	record.Props = json.RawMessage(`{"kind":"crash","source":"platform"}`)
	run := writeRecords(t, dir, record)

	lines := readLines(t, dir)[hourFileName(testNow(), run)]
	if len(lines) != 1 {
		t.Fatalf("hour file has %d lines, want 1", len(lines))
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(lines[0]), &fields); err != nil {
		t.Fatalf("decode line %q: %v", lines[0], err)
	}
	want := []string{
		"envelope_version", "app", "app_version", "build", "env", "platform", "os_major", "device_tier",
		"network_type", "region", "tenant", "subject", "consent", "sent_at", "sdk_version",
		"id", "name", "schema_version", "event_time", "category", "sample_rate", "props",
		"ingested_at",
	}
	if got := slices.Sorted(maps.Keys(fields)); !slices.Equal(got, slices.Sorted(slices.Values(want))) {
		t.Errorf("line has fields %v, want %v", got, slices.Sorted(slices.Values(want)))
	}
	var got Record
	if err := json.Unmarshal([]byte(lines[0]), &got); err != nil {
		t.Fatalf("decode line %q: %v", lines[0], err)
	}
	if got.ID != record.ID || !got.IngestedAt.Equal(record.IngestedAt) || string(got.Props) != string(record.Props) {
		t.Errorf("line decodes to id %s, ingested_at %v, props %s; want %s, %v, %s",
			got.ID, got.IngestedAt, got.Props, record.ID, record.IngestedAt, record.Props)
	}
}

func TestNewRunIDNamesTheStartAndDiffersEachTime(t *testing.T) {
	start := time.Date(2026, 11, 12, 8, 4, 5, 0, time.FixedZone("UTC-5", -5*60*60))
	first, err := newRunID(start)
	if err != nil {
		t.Fatalf("newRunID: %v", err)
	}
	second, err := newRunID(start)
	if err != nil {
		t.Fatalf("newRunID: %v", err)
	}
	if want := regexp.MustCompile(`^20261112T130405Z-[0-9a-f]{8}$`); !want.MatchString(first) {
		t.Errorf("newRunID(%v) = %q, want the start in UTC and 8 hex digits", start, first)
	}
	if first == second {
		t.Errorf("newRunID gave %q twice, want a different suffix each time", first)
	}
}
