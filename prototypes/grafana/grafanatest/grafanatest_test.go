package grafanatest

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/greenm0nk/telemetry/prototypes/paneltime"
)

// answering returns the URL of a fake Grafana that answers every request
// with status, closed when the test ends.
func answering(t *testing.T, status int) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
	}))
	t.Cleanup(server.Close)
	return server.URL
}

// The sign-in check passes a Grafana that refuses a query with no session
// with a 401, and fails one that answers it with a 200, as Grafana with
// anonymous access on would.
func TestSignInCheckNeedsA401(t *testing.T) {
	if problem, err := signInProblem(t.Context(), answering(t, http.StatusUnauthorized)); err != nil || problem != "" {
		t.Errorf("against a 401: problem %q, error %v; want neither", problem, err)
	}
	problem, err := signInProblem(t.Context(), answering(t, http.StatusOK))
	if want := fmt.Sprintf("%d %s, want %d", http.StatusOK, http.StatusText(http.StatusOK), http.StatusUnauthorized); err != nil || !strings.Contains(problem, want) {
		t.Errorf("against a 200: problem %q, error %v; want one naming the 200", problem, err)
	}
}

// fatalTB is a testing.TB whose Fatal and Fatalf keep the message and stop
// the goroutine that called them, as a real t.Fatal stops a test, without
// failing the test it wraps.
type fatalTB struct {
	testing.TB
	stopped string
}

func (f *fatalTB) Fatal(args ...any) {
	f.stopped = fmt.Sprint(args...)
	runtime.Goexit()
}

func (f *fatalTB) Fatalf(format string, args ...any) {
	f.stopped = fmt.Sprintf(format, args...)
	runtime.Goexit()
}

// SignIn stops at the sign-in check against a server that answers a query
// with no session with a 200, as Grafana with anonymous access on would, so
// no request, and no password, reaches its /login.
func TestSignInSendsNoPasswordWithoutA401(t *testing.T) {
	var loginReached atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/login" {
			loginReached.Store(true)
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)
	fake := &fatalTB{TB: t}
	done := make(chan struct{})
	go func() {
		defer close(done)
		SignIn(fake, server.URL, Viewer, "a password")
	}()
	<-done
	if want := fmt.Sprintf("%d %s, want %d", http.StatusOK, http.StatusText(http.StatusOK), http.StatusUnauthorized); !strings.Contains(fake.stopped, want) {
		t.Errorf("SignIn stopped with %q, empty if it went on, want a t.Fatal naming the 200", fake.stopped)
	}
	if loginReached.Load() {
		t.Error("a request reached /login, want none before a 401")
	}
}

// openingSpan reads a range from now-<duration> to now as the duration, and
// refuses an absolute range, one that doesn't end now, a duration Go can't
// read, such as Grafana's days, and one not above 0.
func TestOpeningSpanReadsARelativeRange(t *testing.T) {
	for _, r := range []struct {
		from, to string
		want     time.Duration
	}{
		{"now-30m", "now", 30 * time.Minute},
		{"now-6h", "now", 6 * time.Hour},
		{"2026-11-01T00:00:00Z", "2026-11-08T00:00:00Z", 0},
		{"now-30m", "now-5m", 0},
		{"now-7d", "now", 0},
		{"now-0s", "now", 0},
	} {
		got, err := openingSpan(r.from, r.to)
		if got != r.want || (err == nil) != (r.want > 0) {
			t.Errorf("openingSpan(%q, %q) = %v, %v; want %v, and an error only for 0", r.from, r.to, got, err, r.want)
		}
	}
}

// linkedRange reads the one link with a range, and refuses none, two, a range
// that isn't two times in milliseconds, and a link that isn't a URL.
func TestLinkedRangeReadsTheOneLinkWithARange(t *testing.T) {
	want := paneltime.TimeRange{
		From: time.Date(2026, time.March, 1, 0, 0, 0, 0, time.UTC),
		To:   time.Date(2026, time.March, 8, 0, 0, 0, 0, time.UTC),
	}
	const page = "/d/some-dashboard"
	ranged := Link{Title: "ranged", URL: page + "?from=" + strconv.FormatInt(want.From.UnixMilli(), 10) + "&to=" + strconv.FormatInt(want.To.UnixMilli(), 10)}
	plain := Link{Title: "plain", URL: page}
	for _, r := range []struct {
		desc  string
		links []Link
		ok    bool
	}{
		{"a range and a plain link", []Link{plain, ranged}, true},
		{"no links", nil, false},
		{"no range", []Link{plain}, false},
		{"two ranges", []Link{ranged, ranged}, false},
		{"a relative range", []Link{{Title: "relative", URL: page + "?from=now-7d&to=now"}}, false},
		{"no end", []Link{{Title: "no end", URL: page + "?from=0"}}, false},
		{"not a URL", []Link{{Title: "not a URL", URL: "%zz"}, ranged}, false},
	} {
		got, err := linkedRange(r.links)
		if (err == nil) != r.ok {
			t.Errorf("%s: linkedRange = %v, %v; want an error: %t", r.desc, got, err, !r.ok)
		}
		if r.ok && got != want {
			t.Errorf("%s: linkedRange = %v, want %v", r.desc, got, want)
		}
	}
}
