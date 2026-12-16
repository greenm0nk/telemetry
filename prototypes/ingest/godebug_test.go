// The test binary's own GODEBUG default holds tracebacklabels at the
// runtime's default, on. A test that sets GODEBUG with t.Setenv, and its
// cleanup that puts it back, make the runtime reread the variable, and the
// reread turns off each of its switchable settings that neither the variable
// nor the binary's default names, tracebacklabels among them, so labelled
// goroutines would lose their labels in tracebacks for the rest of the run.
//
//go:debug tracebacklabels=1

package ingest

import (
	"context"
	"log"
	"os"
	"runtime"
	"runtime/pprof"
	"strings"
	"testing"
)

// TestMain clears a developer's GODEBUG before any test runs: a production
// build refuses to start its export with a debug-output switch on, so a
// switch left on in the shell would fail every test that turns the export
// on. No single helper runs first in all of those tests, and the tests about
// GODEBUG set it themselves, after this. It says so on stderr when it clears
// a value, without the value, so a developer who set one for a reason knows
// the tests ran without it.
func TestMain(m *testing.M) {
	cleared := os.Getenv("GODEBUG") != ""
	if err := os.Unsetenv("GODEBUG"); err != nil {
		log.Fatalf("clear GODEBUG: %v", err)
	}
	if cleared {
		log.Print("cleared GODEBUG for these tests; tests that need it set their own")
	}
	m.Run()
}

// Setting GODEBUG for a test, and putting it back, leaves the runtime's
// tracebacklabels at its default, on: a labelled goroutine's stack header
// still carries its labels afterwards.
func TestSettingGODEBUGKeepsTracebackLabels(t *testing.T) {
	// A clean context, so the labels are only this test's.
	pprof.Do(context.Background(), pprof.Labels("probe", "tracebacklabels"), func(context.Context) {
		t.Run("with GODEBUG set", func(t *testing.T) {
			t.Setenv("GODEBUG", "http2debug=0")
		})
		// The subtest's cleanup has put GODEBUG back, and the runtime has
		// reread it.
		buf := make([]byte, 1<<10)
		header, _, _ := strings.Cut(string(buf[:runtime.Stack(buf, false)]), "\n")
		if want := " {probe: tracebacklabels}:"; !strings.HasSuffix(header, want) {
			t.Errorf("the stack's header %q, want it to end in the labels, %q", header, want)
		}
	})
}
