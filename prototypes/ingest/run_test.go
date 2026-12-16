package ingest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

func TestListenBindsOnlyTheLoopbackAddressGiven(t *testing.T) {
	ln, err := listen(netip.MustParseAddr(loopback), 0)
	if err != nil {
		t.Fatalf("listen on %s, port 0: %v", loopback, err)
	}
	t.Cleanup(func() {
		if err := ln.Close(); err != nil {
			t.Errorf("close listener: %v", err)
		}
	})
	addr, ok := ln.Addr().(*net.TCPAddr)
	if !ok {
		t.Fatalf("listener address is a %T, want a TCP address", ln.Addr())
	}
	if !addr.IP.Equal(net.IPv4(127, 0, 0, 1)) {
		t.Errorf("listener IP is %v, want 127.0.0.1 only", addr.IP)
	}
	if got := boundPort(ln); got == 0 || got != addr.Port {
		t.Errorf("boundPort = %d, want the port picked, %d", got, addr.Port)
	}
}

// closeCountingSink is a sink that counts the calls to its Close.
type closeCountingSink struct {
	memorySink
	closes int
}

func (s *closeCountingSink) Close() error {
	s.closes++
	return nil
}

// A command that opened its sink and then can't listen still closes the sink.
func TestRunClosesTheSinkWhenItCantListen(t *testing.T) {
	sink := &closeCountingSink{}
	open := func(string) (SinkCloser, error) { return sink, nil }
	args := []string{"-port", heldPort(t), "-data", t.TempDir()}
	err := Run(t.Context(), args, discardLogger(), open)
	if opErr, ok := errors.AsType[*net.OpError](err); !ok || opErr.Op != "listen" {
		t.Errorf("Run on a port in use = %v, want the listen error", err)
	}
	if sink.closes != 1 {
		t.Errorf("sink closed %d times, want once", sink.closes)
	}
}

// A command closes its sink, once, after the service stops.
func TestRunClosesTheSinkAfterServing(t *testing.T) {
	sink := &closeCountingSink{}
	open := func(string) (SinkCloser, error) { return sink, nil }
	// Already done, so the service stops as soon as it's started.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := Run(ctx, []string{"-port", "0", "-data", t.TempDir()}, discardLogger(), open); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if sink.closes != 1 {
		t.Errorf("sink closed %d times, want once", sink.closes)
	}
}

// Locally the client's address is the loopback address the service listens
// on, so the command logs the port it got, never the address.
func TestRunLogsThePortButNeverTheAddress(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	open := func(dir string) (SinkCloser, error) {
		sink, err := OpenHourFiles(dir, logger)
		if err != nil {
			return nil, err
		}
		return sink, nil
	}
	// Already done, so the service stops as soon as it's started.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := Run(ctx, []string{"-port", "0", "-data", t.TempDir()}, logger, open); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !regexp.MustCompile(`msg="ingest listening on the loopback interface" port=[1-9][0-9]* `).MatchString(logs.String()) {
		t.Errorf("logs %q, want the port picked logged", logs.String())
	}
	if !strings.Contains(logs.String(), `msg="ingest stopped"`) {
		t.Errorf("logs %q, want the run's totals logged", logs.String())
	}
	if strings.Contains(logs.String(), loopback) {
		t.Errorf("logs hold the address %s:\n%s", loopback, logs.String())
	}
}

// unassigned is an address reserved for documentation (RFC 5737), so no
// machine has it, and a listen on it fails before it opens a port.
const unassigned = "192.0.2.1"

// openNothing returns an open for Run that fails the test, and ends the run,
// if it's called.
func openNothing(t *testing.T) func(string) (SinkCloser, error) {
	return func(string) (SinkCloser, error) {
		t.Error("Run opened its sink, want it to end first")
		return nil, errors.New("the test opens no sink")
	}
}

// heldPort returns a port of the loopback address that a listener holds until
// the test ends.
func heldPort(t *testing.T) string {
	t.Helper()
	held := listenLocal(t)
	t.Cleanup(func() {
		if err := held.Close(); err != nil {
			t.Errorf("close the held listener: %v", err)
		}
	})
	return strconv.Itoa(boundPort(held))
}

// Without -listen the service listens on 127.0.0.1, and with it on the address
// it names. Both listens fail, on a port in use and on an address no machine
// has, so their errors say where, and nothing opens beyond loopback.
func TestRunListensOnTheAddressListenNames(t *testing.T) {
	port := heldPort(t)
	for _, r := range []struct {
		desc string
		args []string
		want string
	}{
		{"no -listen", nil, loopback},
		{"-listen " + unassigned, []string{"-listen", unassigned}, unassigned},
	} {
		open := func(string) (SinkCloser, error) { return &closeCountingSink{}, nil }
		// Already done, so a listen that works fails the test, not hangs it.
		err := Run(signalledContext(t), append(r.args, "-port", port, "-data", t.TempDir()), discardLogger(), open)
		opErr, ok := errors.AsType[*net.OpError](err)
		if !ok || opErr.Op != "listen" || opErr.Addr.String() != net.JoinHostPort(r.want, port) {
			t.Errorf("Run with %s = %v, want the error of a listen on %s", r.desc, err, net.JoinHostPort(r.want, port))
		}
	}
}

// -listen takes only an IP address: Run refuses a name, an address with its
// port, and an empty value, naming the flag, before it opens the sink.
func TestRunRefusesAListenThatIsntAnIPAddress(t *testing.T) {
	for _, value := range []string{"", "localhost", net.JoinHostPort(loopback, "8080")} {
		err := Run(t.Context(), []string{"-listen", value, "-port", "0"}, discardLogger(), openNothing(t))
		if err == nil || !strings.Contains(err.Error(), "flag -listen") {
			t.Errorf("Run with -listen %q = %v, want an error naming the flag", value, err)
		}
	}
}

// Every loopback address gets the one line CI waits for, which doesn't name
// it; any other gets a warning that does.
func TestLogListeningWarnsOfAnyAddressButLoopback(t *testing.T) {
	const onLoopback = `level=INFO msg="ingest listening on the loopback interface"`
	warning := func(address string) string {
		return `level=WARN msg="` + beyondLoopbackWarning + `" address=` + address
	}
	for _, r := range []struct{ addr, want string }{
		{loopback, onLoopback},
		{"127.0.0.2", onLoopback},
		{"::1", onLoopback},
		{"0.0.0.0", warning("0.0.0.0")},
		{"::", warning("::")},
		{unassigned, warning(unassigned)},
	} {
		var logs bytes.Buffer
		logListening(textLogger(&logs), netip.MustParseAddr(r.addr), 8080, "events")
		_, line, _ := strings.Cut(logs.String(), " ")
		if want := r.want + " port=8080 data=events\n"; line != want {
			t.Errorf("logListening on %s logged %q after its time, want %q", r.addr, line, want)
		}
	}
}

// A probe passes when the port accepts a connection, and fails when nothing
// listens. Either way it comes before anything else: it logs nothing, not even
// that the build isn't a production one, opens no sink, and never reads the
// ops config, which is missing.
func TestRunProbesThePortBeforeAnythingElse(t *testing.T) {
	port := heldPort(t)
	missing := filepath.Join(t.TempDir(), "missing.json")
	for _, r := range []struct {
		desc string
		args []string
		// want starts the error's text, or is "<nil>" for none.
		want string
	}{
		{"a port in use", []string{"-port", port}, "<nil>"},
		{"a port in use, with -listen 0.0.0.0", []string{"-listen", "0.0.0.0", "-port", port}, "<nil>"},
		{"a port nothing listens on", []string{"-port", "1"}, "probe: dial "},
	} {
		var logs bytes.Buffer
		err := Run(t.Context(), append(r.args, "-probe", "-"+opsConfigFlag, missing), textLogger(&logs), openNothing(t))
		if !strings.HasPrefix(fmt.Sprint(err), r.want) {
			t.Errorf("probe of %s = %v, want %q", r.desc, err, r.want)
		}
		if logs.Len() != 0 {
			t.Errorf("probe of %s logged %q, want nothing", r.desc, logs.String())
		}
	}
}

// A probe stops when its context does, as on Ctrl+C.
func TestRunStopsAProbeWithItsContext(t *testing.T) {
	args := []string{"-probe", "-port", heldPort(t)}
	if err := Run(signalledContext(t), args, discardLogger(), openNothing(t)); !errors.Is(err, context.Canceled) {
		t.Errorf("probe with its context done = %v, want context.Canceled", err)
	}
}
