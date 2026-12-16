package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/greenm0nk/telemetry/prototypes/generator"
)

// runAsGenerator, set to 1 in this test binary's environment, makes it run
// as the generator itself, so a test can run the command with its flags.
const runAsGenerator = "TELEMETRY_TEST_RUN_GENERATOR"

// nowhere is a URL nothing listens on, for a run the command should refuse:
// one that wrongly starts fails on it, with an error of its own, rather than
// reaching a service on the default port.
const nowhere = "http://127.0.0.1:1/v1/events"

func TestMain(m *testing.M) {
	if os.Getenv(runAsGenerator) == "1" {
		main()
		return
	}
	m.Run()
}

// runGenerator runs the test binary as the generator with args, and returns
// what it logged and its exit status.
func runGenerator(t *testing.T, args ...string) (logged string, code int) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], args...) //nolint:gosec // G204: the test binary itself, run as the generator.
	cmd.Env = append(os.Environ(), runAsGenerator+"=1")
	out, err := cmd.CombinedOutput()
	if err == nil {
		return string(out), 0
	}
	exitErr, ok := errors.AsType[*exec.ExitError](err)
	if !ok {
		t.Fatalf("run the generator: %v", err)
	}
	return string(out), exitErr.ExitCode()
}

// A word left after the flags is refused before anything is sent. A bool
// flag takes no value of its own and parsing stops at the first word that
// isn't a flag, so -keep-going false would otherwise turn it on and drop
// every flag after it; the error names -keep-going only for a word right after
// it, whatever the word. The URL comes first, so that a run that wrongly
// starts finds nothing listening rather than a service on the default port.
func TestTheCommandRefusesAWordAfterItsFlags(t *testing.T) {
	tests := []struct {
		word string
		args []string
		want string
	}{
		{"false", []string{"-keep-going", "false", "-days", "0"}, "-keep-going takes no value"},
		{"yes", []string{"-keep-going", "yes"}, "-keep-going takes no value"},
		{"typical", []string{"-load", "1", "typical"}, "each value goes right after its flag"},
		{"1", []string{"-days", "7", "1"}, "each value goes right after its flag"},
	}
	for _, tt := range tests {
		t.Run(tt.word, func(t *testing.T) {
			logged, code := runGenerator(t, append([]string{"-url", nowhere}, tt.args...)...)
			if code != 1 {
				t.Fatalf("the command exited %d, want 1; it logged:\n%s", code, logged)
			}
			if want := `argument \"` + tt.word + `\" after the flags, want none: ` + tt.want; !strings.Contains(logged, want) {
				t.Errorf("the command logged\n%s\nwant an error naming the stray word, %s", logged, want)
			}
			if strings.Contains(logged, "generator finished") {
				t.Errorf("the command logged\n%s\nwant no end line: nothing was run", logged)
			}
		})
	}
}

// The hint names -keep-going only when the stray word comes right after it,
// in either dash form, and not after -keep-going=true, which took its value;
// a stray word with no flag before it gets the other hint.
func TestStrayArgumentNamesKeepGoingOnlyRightAfterIt(t *testing.T) {
	tests := []struct {
		parsed []string
		word   string
		want   string
	}{
		{nil, "typical", "each value goes right after its flag"},
		{[]string{"--keep-going"}, "false", "-keep-going takes no value"},
		{[]string{"-keep-going=true"}, "x", "each value goes right after its flag"},
	}
	for _, tt := range tests {
		err := strayArgument(tt.parsed, tt.word)
		if want := fmt.Sprintf("argument %q after the flags, want none: %s", tt.word, tt.want); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("strayArgument(%q, %q) = %v, want an error containing %s", tt.parsed, tt.word, err, want)
		}
	}
}

// -pace and -bad-share reach Send, which refuses a pace outside its range, and
// a bad share without -keep-going, before anything is sent. The error is
// Send's own, since a run that wrongly starts exits 1 too, failing to reach
// nowhere.
func TestTheCommandHandsPaceAndBadShareToSendsChecks(t *testing.T) {
	tests := []struct {
		args []string
		want string
	}{
		{[]string{"-pace", "2000", "-days", "1"}, "pace 2000 batches a second, want 0"},
		{[]string{"-bad-share", "0.5"}, "bad share 0.5 needs keep-going"},
	}
	for _, tt := range tests {
		t.Run(tt.args[0], func(t *testing.T) {
			logged, code := runGenerator(t, append([]string{"-url", nowhere}, tt.args...)...)
			if code != 1 {
				t.Fatalf("the command exited %d, want 1; it logged:\n%s", code, logged)
			}
			if !strings.Contains(logged, tt.want) {
				t.Errorf("the command logged\n%s\nwant Send's refusal, %s", logged, tt.want)
			}
		})
	}
}

// Without -days, -start and -pace are refused, even at their defaults, with an
// error naming the flag to add. -days 0 counts as given.
func TestTheCommandRefusesSimulatedDaysFlagsWithoutDays(t *testing.T) {
	tests := []struct {
		args []string
		want string
	}{
		{[]string{"-start", "2026-11-01"}, "-start needs -days, as in -days 1"},
		{[]string{"-pace", "5"}, "-pace needs -days, as in -days 1"},
		{[]string{"-pace", "0"}, "-pace needs -days, as in -days 1"},
		{[]string{"-days", "0"}, "days 0, want at least 1"},
	}
	for _, tt := range tests {
		t.Run(strings.Join(tt.args, " "), func(t *testing.T) {
			logged, code := runGenerator(t, append([]string{"-url", nowhere}, tt.args...)...)
			if code != 1 {
				t.Fatalf("the command exited %d, want 1; it logged:\n%s", code, logged)
			}
			if !strings.Contains(logged, tt.want) {
				t.Errorf("the command logged\n%s\nwant the error %s", logged, tt.want)
			}
		})
	}
}

// -load is 10x for events dated now and 1x for simulated days unless it's
// given, and -load given counts in both, at either default too.
func TestLoadsDefaultDependsOnTheMode(t *testing.T) {
	for _, tt := range []struct {
		args []string
		want int
	}{
		{nil, liveLoad},
		{[]string{"-days", "7"}, simulatedLoad},
		{[]string{"-load", strconv.Itoa(simulatedLoad)}, simulatedLoad},
		{[]string{"-days", "7", "-load", strconv.Itoa(liveLoad)}, liveLoad},
		{[]string{"-load", "3"}, 3},
	} {
		p := requirePlan(t, tt.args...)
		if want := tt.want * generator.InstallsAt1x; p.cfg.Installs != want {
			t.Errorf("the flags %q make %d installs, want %d, %dx", tt.args, p.cfg.Installs, want, tt.want)
		}
	}
}

// The flags that shape the events reach the run, and so do their defaults.
func TestTheFlagsDescribeTheRun(t *testing.T) {
	week := generator.Config{
		Seed: 1, Installs: simulatedLoad * generator.InstallsAt1x, Rate: generator.Lean,
		Start: time.Date(2026, time.November, 1, 0, 0, 0, 0, time.UTC), Days: 7, EventTime: generator.ExactTime,
	}
	other := week
	other.Seed, other.Rate, other.EventTime = 9, generator.Typical, generator.DayTime
	other.Start = week.Start.AddDate(0, 0, 2)
	for _, tt := range []struct {
		args []string
		want generator.Config
	}{
		{[]string{"-days", "7"}, week},
		{[]string{"-days", "7", "-seed", "9", "-rate", "typical", "-event-time", "day", "-start", other.Start.Format(time.DateOnly)}, other},
	} {
		if got := requirePlan(t, tt.args...).cfg; got != tt.want {
			t.Errorf("the flags %q describe %+v, want %+v", tt.args, got, tt.want)
		}
	}
}

// A flag's value the generator can't read is refused, with an error naming it.
func TestTheFlagsRefuseAValueTheyCantRead(t *testing.T) {
	for _, args := range [][]string{{"-rate", "fast"}, {"-event-time", "hourly"}, {"-days", "1", "-start", "1/11/2026"}} {
		bad := strconv.Quote(args[len(args)-1])
		if _, err := parsePlan(args); err == nil || !strings.Contains(err.Error(), bad) {
			t.Errorf("parsePlan(%q) = %v, want an error naming %s", args, err, bad)
		}
	}
}

// requirePlan returns the run the command's flags args describe.
func requirePlan(t *testing.T, args ...string) plan {
	t.Helper()
	p, err := parsePlan(args)
	if err != nil {
		t.Fatalf("parsePlan(%q): %v", args, err)
	}
	return p
}

// errSignal stands in for the cause signal.NotifyContext ends its context with,
// since a test can't send Ctrl+C to a process on every system.
var errSignal = errors.New("a signal, for the test")

// A signal ends a run of events dated now with no error, and so exit status 0,
// and simulated days with one. Either way the end line counts the batch
// answered before it.
func TestASignalEndsOnlySimulatedDaysWithAnError(t *testing.T) {
	for _, tt := range []struct {
		desc string
		args []string
		want error
	}{
		// Over three batches a second, so the test is short.
		{"events dated now", []string{"-load", "20", "-rate", "typical"}, nil},
		{"simulated days", []string{"-days", "7"}, errSignal},
	} {
		t.Run(tt.desc, func(t *testing.T) {
			logged, err := sendUntilSecondBatch(t, tt.args...)
			if !errors.Is(err, tt.want) {
				t.Errorf("the run ended with %v, want %v", err, tt.want)
			}
			if line := endLine(t, logged); !strings.Contains(line, " batches=1 ") {
				t.Errorf("the end line is\n%s\nwant it to count the 1 batch answered", line)
			}
		})
	}
}

// sendUntilSecondBatch runs the command's plan for args against a service that
// takes the first batch, and whose second ends the run's context, as a signal
// does, and is never answered. It returns what the run logged, and its error.
func sendUntilSecondBatch(t *testing.T, args ...string) (logged string, err error) {
	t.Helper()
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		readBatch(t, r)
		if requests.Add(1) == 1 {
			acceptBatch(t, w)
			return
		}
		cancel(errSignal)
		<-r.Context().Done()
	}))
	defer srv.Close()
	var logs bytes.Buffer
	p := requirePlan(t, append([]string{"-url", srv.URL}, args...)...)
	err = p.send(ctx, slog.New(slog.NewTextHandler(&logs, nil)))
	return logs.String(), err
}

// Each client posts with a Poster of its own, as Send needs: one shared by
// four clients would race, and the end line would count each batch it sent
// four times. The service takes the first batches and refuses the next, which
// ends the run after the end line, with the refusal counted on it.
func TestTheCommandGivesEachClientAPosterOfItsOwn(t *testing.T) {
	const taken = 40
	var answers atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		readBatch(t, r)
		if answers.Add(1) > taken {
			http.Error(w, "refused by the test", http.StatusBadRequest)
			return
		}
		acceptBatch(t, w)
	}))
	defer srv.Close()
	logged, code := runGenerator(t, "-url", srv.URL, "-days", "1", "-clients", "4")
	if code != 1 {
		t.Fatalf("the command exited %d, want 1, at the refusal; it logged:\n%s", code, logged)
	}
	finished, failed := strings.Index(logged, "generator finished"), strings.Index(logged, "generator failed")
	if finished < 0 || failed < finished {
		t.Fatalf("the command logged\n%s\nwant the end line, then the refusal", logged)
	}
	match := regexp.MustCompile(`\bbatches=(\d+)`).FindStringSubmatch(logged[finished:])
	if match == nil {
		t.Fatalf("the end line has no batches count; the command logged:\n%s", logged)
	}
	batches, err := strconv.Atoi(match[1])
	if err != nil {
		t.Fatalf("read the batches count %q: %v", match[1], err)
	}
	if batches < 1 || batches > taken {
		t.Errorf("the end line counts %d batches, want 1 to the %d the service took", batches, taken)
	}
	if !strings.Contains(logged[finished:failed], "failed.400=") {
		t.Errorf("the end line counts no 400; the command logged:\n%s", logged)
	}
}

// readBatch reads the batch r posts to its end.
func readBatch(t *testing.T, r *http.Request) {
	t.Helper()
	if _, err := io.Copy(io.Discard, r.Body); err != nil {
		t.Errorf("read batch: %v", err)
	}
}

// acceptBatch answers a batch with a 200 accepting one event.
func acceptBatch(t *testing.T, w http.ResponseWriter) {
	t.Helper()
	if _, err := io.WriteString(w, `{"accepted":1,"duplicates":0}`); err != nil {
		t.Errorf("answer: %v", err)
	}
}

// With -clients 4, the command posts four batches at once, and keeps a
// connection for each client between batches. The service holds the first
// eight in two rounds of four, and hangs up on the ninth, which ends the run.
// Each client reads its answer to the end, and Go's transport puts the
// connection back in its idle pool before that read returns, so with an idle
// connection kept for each client, the second round goes over the first
// round's four. The pace, a batch every 50 ms, leaves all four idle at once
// between the rounds, so with fewer kept, the transport closes the rest and
// the second round dials new ones; without it, a client could take its
// connection back before the next was put in the pool, and none would be
// closed.
func TestTheCommandPostsFromEachClientAtOnceOverConnectionsItKeeps(t *testing.T) {
	const clients, rounds = 4, 2
	srv := newRoundsService(t, clients, rounds)
	logged, code := runGenerator(t, "-url", srv.URL, "-days", "1", "-clients", strconv.Itoa(clients), "-pace", "20")
	if code != 1 {
		t.Fatalf("the command exited %d, want 1, at the hang-up; it logged:\n%s", code, logged)
	}
	srv.Close()
	for round := range rounds {
		if !srv.filled(round) {
			t.Errorf("round %d never had its %d requests in flight at once", round+1, clients)
		}
	}
	if got := srv.connections(); got > clients {
		t.Errorf("the requests came over %d connections, want at most %d, one kept for each client", got, clients)
	}
}

// roundHold bounds how long a roundsService holds a request for its round.
const roundHold = 10 * time.Second

// roundsService is a test service that holds the first batches in rounds of a
// given size, each request until all of its round are in flight at once, or
// for roundHold at most: a command posting fewer at a time fails the test then,
// rather than hangs it. It hangs up on every request after the rounds, which
// ends a run even with -keep-going, and notes the connection each request came
// over.
type roundsService struct {
	*httptest.Server
	size     int
	hold     <-chan struct{}
	requests atomic.Int32
	inFlight []atomic.Int32
	// full[i] is closed once all of round i are in flight at once.
	full    []chan struct{}
	mu      sync.Mutex
	remotes map[string]bool
}

// newRoundsService starts a roundsService holding the given number of rounds
// of size requests, closed as the test ends.
func newRoundsService(t *testing.T, size, rounds int) *roundsService {
	t.Helper()
	hold, release := context.WithTimeout(t.Context(), roundHold)
	t.Cleanup(release)
	s := &roundsService{
		size:     size,
		hold:     hold.Done(),
		inFlight: make([]atomic.Int32, rounds),
		full:     make([]chan struct{}, rounds),
		remotes:  make(map[string]bool),
	}
	for i := range s.full {
		s.full[i] = make(chan struct{})
	}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.serve(t, w, r)
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *roundsService) serve(t *testing.T, w http.ResponseWriter, r *http.Request) {
	readBatch(t, r)
	s.mu.Lock()
	s.remotes[r.RemoteAddr] = true
	s.mu.Unlock()
	n := int(s.requests.Add(1))
	if n > s.size*len(s.full) {
		hangUp(t, w)
		return
	}
	s.wait((n - 1) / s.size)
	acceptBatch(t, w)
}

// wait holds a request of the given round until all of the round are in
// flight at once, or the hold ends.
func (s *roundsService) wait(round int) {
	if int(s.inFlight[round].Add(1)) == s.size {
		close(s.full[round])
	}
	defer s.inFlight[round].Add(-1)
	select {
	case <-s.full[round]:
	case <-s.hold:
	}
}

// filled reports whether all of the given round were ever in flight at once.
func (s *roundsService) filled(round int) bool {
	select {
	case <-s.full[round]:
		return true
	default:
		return false
	}
}

// connections returns how many connections the requests came over.
func (s *roundsService) connections() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.remotes)
}

// By default, the command posts from one client, one batch at a time, and
// stops at the first answer other than 200; with -keep-going, it carries on
// past that answer, until a request gets none.
func TestTheCommandStopsAtARefusalUnlessKeepingGoing(t *testing.T) {
	tests := []struct {
		desc string
		args []string
		// requests is how many the service gets, and batches how many of
		// them it takes, as the end line counts them.
		requests int32
		batches  int
	}{
		// The refusal ends the run, after the batches taken before it.
		{"by default", nil, refusedRequest, refusedRequest - 1},
		// The run goes past the refusal, to the hang-up, which ends it.
		{"with -keep-going", []string{"-keep-going"}, hungUpRequest, hungUpRequest - 2},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			requireEndsAfter(t, tt.args, tt.requests, tt.batches)
		})
	}
}

// requireEndsAfter fails the test unless the command, run with args against a
// refusingService, exits 1 after the given number of requests, sent one at a
// time, with an end line counting the given number of batches and the one 400.
func requireEndsAfter(t *testing.T, args []string, requests int32, batches int) {
	t.Helper()
	srv := newRefusingService(t)
	logged, code := runGenerator(t, append([]string{"-url", srv.URL, "-days", "1"}, args...)...)
	if code != 1 {
		t.Fatalf("the command exited %d, want 1; it logged:\n%s", code, logged)
	}
	srv.Close()
	if got := srv.requests.Load(); got != requests {
		t.Errorf("the service got %d requests, want %d; the command logged:\n%s", got, requests, logged)
	}
	if srv.overlapped.Load() {
		t.Error("the service had two requests in flight at once, want one at a time from the default one client")
	}
	line := endLine(t, logged)
	if want := fmt.Sprintf(" batches=%d ", batches); !strings.Contains(line, want) {
		t.Errorf("the end line is\n%s\nwant it to count %d batches", line, batches)
	}
	if !strings.HasSuffix(line, " failed.400=1") {
		t.Errorf("the end line is\n%s\nwant it to end with the one 400, failed.400=1", line)
	}
}

// refusedRequest is the request, counted in order of arrival, that a
// refusingService answers with a 400, and hungUpRequest the one it hangs up on.
const (
	refusedRequest = 3
	hungUpRequest  = 6
)

// firstHold is how long a refusingService holds the first request.
const firstHold = 500 * time.Millisecond

// refusingService is a test service that answers each batch with a 200, but
// for the refusedRequest-th, a 400, and the hungUpRequest-th, none at all,
// which ends a run even with -keep-going. It counts the requests, and notes
// whether two were ever in flight at once. It holds the first for firstHold,
// since only a wait can show that no second client posts: one would post
// within milliseconds. One client can't post again until it's answered, so
// the hold costs its time but can't fail a command with one client.
type refusingService struct {
	*httptest.Server
	requests   atomic.Int32
	inFlight   atomic.Int32
	overlapped atomic.Bool
}

// newRefusingService starts a refusingService, closed as the test ends.
func newRefusingService(t *testing.T) *refusingService {
	t.Helper()
	s := &refusingService{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.serve(t, w, r)
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *refusingService) serve(t *testing.T, w http.ResponseWriter, r *http.Request) {
	// The count drops as the handler returns, before its answer is sent, so
	// a client's next request never meets its last one still counted.
	if s.inFlight.Add(1) > 1 {
		s.overlapped.Store(true)
	}
	defer s.inFlight.Add(-1)
	readBatch(t, r)
	n := s.requests.Add(1)
	if n == 1 {
		hold, release := context.WithTimeout(r.Context(), firstHold)
		defer release()
		<-hold.Done()
	}
	switch n {
	case refusedRequest:
		http.Error(w, "refused by the test", http.StatusBadRequest)
	case hungUpRequest:
		hangUp(t, w)
	default:
		acceptBatch(t, w)
	}
}

// hangUp closes the request's connection without an answer. Go's transport
// doesn't send a POST again when it goes unanswered, so the run ends on it.
func hangUp(t *testing.T, w http.ResponseWriter) {
	t.Helper()
	conn, _, err := http.NewResponseController(w).Hijack()
	if err != nil {
		t.Errorf("hijack: %v", err)
		return
	}
	if err := conn.Close(); err != nil {
		t.Errorf("close the connection: %v", err)
	}
}

// endLine returns the line the command logged as its run ended.
func endLine(t *testing.T, logged string) string {
	t.Helper()
	for line := range strings.Lines(logged) {
		if strings.Contains(line, `msg="generator finished"`) {
			return strings.TrimSpace(line)
		}
	}
	t.Fatalf("the command logged no end line:\n%s", logged)
	return ""
}

// The posters' client keeps an idle connection for each of them, on a copy of
// the default transport, and bounds each batch's round trip.
func TestNewHTTPClientKeepsAConnectionForEachClient(t *testing.T) {
	const clients = 8
	client := newHTTPClient(clients)
	if client.Transport == http.DefaultTransport {
		t.Fatal("client uses the default transport, want a copy")
	}
	transport, ok := client.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("client's transport is a %T, want an *http.Transport", client.Transport)
	}
	// A transport built from scratch would keep idle connections for ever.
	if defaults := http.DefaultTransport.(*http.Transport); transport.IdleConnTimeout != defaults.IdleConnTimeout {
		t.Errorf("client drops idle connections after %v, want the default transport's %v", transport.IdleConnTimeout, defaults.IdleConnTimeout)
	}
	if transport.MaxIdleConnsPerHost != clients {
		t.Errorf("client keeps %d idle connections a host, want %d", transport.MaxIdleConnsPerHost, clients)
	}
	if client.Timeout != requestTimeout {
		t.Errorf("client's timeout %v, want %v", client.Timeout, requestTimeout)
	}
}

// The last line is the one it was before the failure counts when nothing
// failed, as the README's step 4 shows, and otherwise adds them, by status in
// order.
func TestFinishedLine(t *testing.T) {
	totals := generator.Totals{Batches: 9481, Events: 15013, Accepted: 15013}
	const before = `level=INFO msg="generator finished" batches=9481 events=15013 accepted=15013 duplicates=0`
	tests := []struct {
		desc    string
		summary generator.Summary
		want    string
	}{
		{"nothing failed", generator.Summary{Totals: totals, Failed: map[int]int{}}, before},
		{"no failure counts", generator.Summary{Totals: totals}, before},
		{
			"some failed",
			generator.Summary{Totals: totals, Failed: map[int]int{500: 3, 400: 48, 415: 47}},
			before + " failed.400=48 failed.415=47 failed.500=3",
		},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			// Go ranges over a map in a new order each time, so a line not
			// sorted by status would fail one of these tries.
			for range 20 {
				if got := finishedLine(t, tt.summary); got != tt.want {
					t.Fatalf("last line\n%s\nwant\n%s", got, tt.want)
				}
			}
		})
	}
}

// finishedLine returns the line run logs for s, without its time.
func finishedLine(t *testing.T, s generator.Summary) string {
	t.Helper()
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{ReplaceAttr: dropTime}))
	logger.LogAttrs(t.Context(), slog.LevelInfo, "generator finished", finishedAttrs(s)...)
	return strings.TrimSuffix(buf.String(), "\n")
}

func dropTime(groups []string, a slog.Attr) slog.Attr {
	if len(groups) == 0 && a.Key == slog.TimeKey {
		return slog.Attr{}
	}
	return a
}
