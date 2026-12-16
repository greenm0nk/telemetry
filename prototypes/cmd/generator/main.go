// Command generator posts the demo app's synthetic events to the prototypes'
// ingest service: events dated now, until it's stopped, or with -days, that
// many simulated days, from a fixed seed.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/greenm0nk/telemetry/prototypes/generator"
)

// requestTimeout bounds one batch's round trip.
const requestTimeout = 30 * time.Second

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := run(logger); err != nil {
		logger.Error("generator failed", "err", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	p, err := parsePlan(os.Args[1:])
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// After the first signal, the default handling returns, so a second one
	// quits at once.
	context.AfterFunc(ctx, stop)
	return p.send(ctx, logger)
}

// The -load each mode has when the flag isn't given.
const (
	// liveLoad makes about a batch a second at the lean rate, so charts move.
	liveLoad = 10
	// simulatedLoad is the 1x load.
	simulatedLoad = 1
)

// mode is what differs between sending events dated now and simulated days.
type mode struct {
	send func(context.Context, generator.Config, generator.Traffic, func() *generator.Poster) (generator.Summary, error)
	// load is the mode's -load when the flag isn't given.
	load int
}

// modeFor returns the mode of a run given the flags named in given: simulated
// days with -days, and otherwise events dated now, which refuse the simulated
// days' -start and -pace.
func modeFor(given map[string]bool) (mode, error) {
	if given["days"] {
		return mode{send: generator.Send, load: simulatedLoad}, nil
	}
	for _, name := range []string{"start", "pace"} {
		if given[name] {
			return mode{}, fmt.Errorf("-%s needs -days, as in -days 1: without it, events are dated now, and sent at the pace -load and -rate make", name)
		}
	}
	return mode{send: generator.SendLive, load: liveLoad}, nil
}

// plan is a run as the command's flags describe it.
type plan struct {
	mode    mode
	cfg     generator.Config
	traffic generator.Traffic
	url     string
}

// parsePlan returns the run args, the command's flags, describe. As flag.Parse
// does, it exits on a flag it doesn't know, and on -help.
func parsePlan(args []string) (plan, error) {
	flags := flag.NewFlagSet(os.Args[0], flag.ExitOnError)
	seed := flags.Uint64("seed", 1, "seed for every random choice; with -days, the same flags send the same events, but events dated now never repeat")
	load := flags.Int("load", liveLoad, fmt.Sprintf(
		"load multiplier: 1 is 1x, 15,000 monthly active installs; 10 is 10x; %d by default with -days",
		simulatedLoad))
	rateName := flags.String("rate", "lean", "events per install a month: lean (30) or typical (300)")
	start := flags.String("start", "2026-11-01", "first simulated day, YYYY-MM-DD; needs -days")
	days := flags.Int("days", 0, "simulated days to send; without it, events dated now are sent until the run is stopped")
	eventTimeName := flags.String("event-time", "exact",
		"each event's time: exact, its own instant, or day, its day's midnight in UTC, as the demo app's clients send it")
	keepGoing := flags.Bool("keep-going", false, fmt.Sprintf(
		"carry on past answers other than 200, rather than stopping at the first, and send a batch answered 500 again, up to %d times in all",
		generator.MaxAttempts))
	pace := flags.Float64("pace", 0, fmt.Sprintf(
		"batches a second, across all clients, %g to %g; 0 sends them as fast as the clients go; needs -days",
		generator.MinPace, generator.MaxPace))
	clients := flags.Int("clients", 1, fmt.Sprintf("batches posted at once, each by a client of its own, 1 to %d", generator.MaxClients))
	badShare := flags.Float64("bad-share", 0,
		"share of batches, 0 to 1, made invalid, for a 400 or a 415, chosen from the seed; needs -keep-going")
	url := flags.String("url", "http://127.0.0.1:8080/v1/events", "the ingest service's POST /v1/events")
	if err := flags.Parse(args); err != nil {
		return plan{}, fmt.Errorf("parse flags: %w", err)
	}
	// Parsing stops at the first word that isn't a flag, and would drop every
	// flag after it.
	if flags.NArg() > 0 {
		return plan{}, strayArgument(args[:len(args)-flags.NArg()], flags.Arg(0))
	}

	// By what was given, not by value: a flag given its default was asked for.
	given := make(map[string]bool)
	flags.Visit(func(f *flag.Flag) { given[f.Name] = true })
	m, err := modeFor(given)
	if err != nil {
		return plan{}, err
	}
	if !given["load"] {
		*load = m.load
	}
	rate, err := generator.ParseRate(*rateName)
	if err != nil {
		return plan{}, err
	}
	first, err := time.Parse(time.DateOnly, *start)
	if err != nil {
		return plan{}, fmt.Errorf("start: %w", err)
	}
	eventTime, err := generator.ParseEventTime(*eventTimeName)
	if err != nil {
		return plan{}, err
	}
	return plan{
		mode: m,
		cfg: generator.Config{
			Seed:      *seed,
			Installs:  generator.InstallsAt1x * *load,
			Rate:      rate,
			Start:     first,
			Days:      *days,
			EventTime: eventTime,
		},
		traffic: generator.Traffic{Clients: *clients, Pace: *pace, KeepGoing: *keepGoing, BadShare: *badShare},
		url:     *url,
	}, nil
}

// send sends what p describes until it's all sent or ctx is done, logs the
// run's totals, and returns the error that ended it, if one did. ctx done is an
// error only for simulated days.
func (p plan) send(ctx context.Context, logger *slog.Logger) error {
	httpClient := newHTTPClient(p.traffic.Clients)
	summary, err := p.mode.send(ctx, p.cfg, p.traffic, func() *generator.Poster { return generator.NewPoster(httpClient, p.url) })
	logger.LogAttrs(ctx, slog.LevelInfo, "generator finished", finishedAttrs(summary)...)
	return err
}

// strayArgument returns the error for word, the first left after parsed, the
// arguments the flags took. A bool flag takes its value only as -flag=value,
// so a word right after -keep-going is most likely the value meant for it.
func strayArgument(parsed []string, word string) error {
	if len(parsed) > 0 && strings.TrimLeft(parsed[len(parsed)-1], "-") == "keep-going" {
		return fmt.Errorf("argument %q after the flags, want none: -keep-going takes no value, and -keep-going=false turns it off", word)
	}
	return fmt.Errorf("argument %q after the flags, want none: each value goes right after its flag, as in -rate typical", word)
}

// newHTTPClient returns the client the posters share, keeping an idle
// connection for each of the given number of them: the default keeps two to a
// host, so more clients would open a new connection for many batches.
func newHTTPClient(clients int) *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = clients
	return &http.Client{Transport: transport, Timeout: requestTimeout}
}

// finishedAttrs returns the attributes of the line logged as the run ends: the
// batches answered with a 200 and their events, then any other answers by
// status, in order, such as failed.400=3.
func finishedAttrs(s generator.Summary) []slog.Attr {
	t := s.Totals
	attrs := []slog.Attr{
		slog.Int("batches", t.Batches), slog.Int("events", t.Events),
		slog.Int("accepted", t.Accepted), slog.Int("duplicates", t.Duplicates),
	}
	if len(s.Failed) == 0 {
		return attrs
	}
	failed := make([]slog.Attr, 0, len(s.Failed))
	for _, status := range slices.Sorted(maps.Keys(s.Failed)) {
		failed = append(failed, slog.Int(strconv.Itoa(status), s.Failed[status]))
	}
	return append(attrs, slog.GroupAttrs("failed", failed...))
}
