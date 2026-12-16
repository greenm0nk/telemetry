package ingest

import (
	"bytes"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// debugOutputSwitches names the switches that turn on debug output, as Go
// 1.27.5 reads them, sorted and once each, and nothing that holds a value.
func TestDebugOutputSwitchesNamesWhatPrintsDebugOutput(t *testing.T) {
	// Every name debugOutputSwitches can give.
	names := []string{"gcpacertrace", "gctrace", "http2debug", "inittrace", "netdns", "scavtrace", "scheddetail", "schedtrace"}
	type switchRow struct {
		godebug string
		want    []string
	}
	rows := []switchRow{
		{"", nil},
		// net/http and x/net/http2 look for the text anywhere.
		{"http2debug=1", []string{"http2debug"}},
		{"http2debug=2", []string{"http2debug"}},
		{"xhttp2debug=1", []string{"http2debug"}},
		{"http2debug=10", []string{"http2debug"}},
		{"http2debug=0", nil},
		{"http2debug=", nil},
		{"http2debug=0,http2debug=1", []string{"http2debug"}},
		// The value ends at the next comma.
		{"http2debug=0,x509sha1=1", nil},
		// netdns: the mode is no debug output; a level other than 0 is.
		{"netdns=go", nil},
		{"netdns=cgo", nil},
		{"netdns=0", nil},
		{"netdns=go+0", nil},
		// The level must lead its part: net reads go1 as a mode, if an unknown
		// one, and gives it no debug level.
		{"netdns=go1", nil},
		{"netdns=1", []string{"netdns"}},
		{"netdns=2", []string{"netdns"}},
		{"netdns=go+1", []string{"netdns"}},
		{"netdns=2+cgo", []string{"netdns"}},
		{"netdns=cgo+2", []string{"netdns"}},
		// Only the exact key counts for netdns and the runtime's.
		{"xnetdns=1,xgctrace=1", nil},
		// The runtime reads a trace with an empty value, or none, as off.
		{"gctrace=", nil},
		{"gctrace", nil},
		// Compatibility settings and runtime checks print no debug output.
		{"x509sha1=1,http2client=0,panicnil=1,netdns=go,cgocheck=2,invalidptr=0,x509sslcertoverrideplatform=0", nil},
		{"schedtrace=1000,netdns=go+1,http2debug=2,gctrace=1,gctrace=2", []string{"gctrace", "http2debug", "netdns", "schedtrace"}},
	}
	for _, name := range []string{"gctrace", "gcpacertrace", "inittrace", "scavtrace", "schedtrace", "scheddetail"} {
		rows = append(rows, switchRow{name + "=1", []string{name}}, switchRow{name + "=0", nil})
	}
	for _, r := range rows {
		got := debugOutputSwitches(r.godebug)
		if !slices.Equal(got, r.want) {
			t.Errorf("debugOutputSwitches(%q) = %q, want %q", r.godebug, got, r.want)
		}
		if i := slices.IndexFunc(got, func(name string) bool { return !slices.Contains(names, name) }); i >= 0 {
			t.Errorf("debugOutputSwitches(%q) gives %q, which isn't a switch's name", r.godebug, got[i])
		}
	}
}

// A production build refuses any debug-output switch, naming each but no
// value; any other build refuses none, and neither refuses when none is on.
func TestRefuseDebugOutputRefusesOnlyInAProductionBuild(t *testing.T) {
	for _, r := range []struct {
		desc       string
		production bool
		switches   []string
		want       string
	}{
		{"production, none on", true, nil, ""},
		{"production, one on", true, []string{"http2debug"}, "GODEBUG turns on debug output (http2debug), which a production build refuses"},
		{"production, two on", true, []string{"gctrace", "netdns"}, "GODEBUG turns on debug output (gctrace, netdns), which a production build refuses"},
		{"non-production, none on", false, nil, ""},
		{"non-production, two on", false, []string{"gctrace", "netdns"}, ""},
	} {
		err := refuseDebugOutput(r.production, r.switches)
		if r.want == "" {
			if err != nil {
				t.Errorf("refuseDebugOutput(%s) = %v, want nil", r.desc, err)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), r.want) || strings.Contains(err.Error(), "=") {
			t.Errorf("refuseDebugOutput(%s) = %v, want an error holding %q and no value", r.desc, err, r.want)
		}
	}
}

// With GODEBUG turning on http2debug and the export on, a production build
// refuses to start, sending nothing and naming the switch but not its value;
// any other build starts, warns of the switch, and exports. net/http reads
// http2debug once, at init, so setting it here turns on no debug output in
// the test process. The runtime rereads GODEBUG on each change, but keeps its
// own settings at their defaults, as godebug_test.go's //go:debug line sees
// to.
func TestRunWithHTTP2DebugOnFollowsTheBuild(t *testing.T) {
	requireRunFollowsTheBuild(t, "http2debug=1", "http2debug")
}

// A switch found by its key, gctrace here, set in the GODEBUG variable next
// to the binary's own DefaultGODEBUG, tracebacklabels=1 from godebug_test.go,
// is read as a setting of its own, not run into the default's last one: a
// production build refuses it, and any other build warns of it and exports.
// The runtime reads gctrace only as the process starts, not when GODEBUG
// changes, so setting it here starts no GC tracing in the test process.
func TestRunWithGCTraceOnNextToTheDefaultFollowsTheBuild(t *testing.T) {
	if defaultGODEBUG() == "" {
		t.Fatal("the test binary has no DefaultGODEBUG, want godebug_test.go's tracebacklabels=1 for GODEBUG to join")
	}
	requireRunFollowsTheBuild(t, "gctrace=1", "gctrace")
}

// requireRunFollowsTheBuild sets the GODEBUG variable to godebug, which turns
// on the debug-output switch called name, and runs the command with the
// export on. A production build must refuse to start, sending nothing, and
// naming the switch but not godebug; any other build must start, warn of the
// switch, and export.
func requireRunFollowsTheBuild(t *testing.T, godebug, name string) {
	t.Helper()
	clearResourceEnv(t)
	t.Setenv("GODEBUG", godebug)
	rcv := startOTLPReceiver(t, http.StatusOK)
	if productionBuild {
		err := runRefused(t, discardLogger(), plainRun(t, rcv), rcv)
		requireNamesNoValue(t, err, []string{name, "production build refuses"}, []string{godebug})
		return
	}

	var logs bytes.Buffer
	if _, err := runStopped(t, textLogger(&logs), plainRun(t, rcv)); err != nil {
		t.Fatalf("Run: %v", err)
	}
	want := `level=WARN msg="` + debugSwitchesWarning + `" switches=` + name
	if !strings.Contains(logs.String(), want) {
		t.Errorf("logs %q, want %q", logs.String(), want)
	}
	within(t, rcv.received, "the export")
}

// With the export off, neither build checks GODEBUG's debug output, since no
// credential is at stake: with http2debug on, Run still starts, logs that the
// export is off, and neither refuses nor warns of the switch.
func TestRunWithTheExportOffLeavesDebugOutputAlone(t *testing.T) {
	t.Setenv("GODEBUG", "http2debug=1")
	var logs bytes.Buffer
	if _, err := runStopped(t, textLogger(&logs), opsRun{}); err != nil {
		t.Fatalf("Run with the export off: %v, want no error", err)
	}
	if !strings.Contains(logs.String(), `msg="ops metrics export off: no -ops-config given"`) {
		t.Errorf("logs %q, want the export logged as off", logs.String())
	}
	if strings.Contains(logs.String(), debugSwitchesWarning) {
		t.Errorf("logs %q, want no warning of debug output", logs.String())
	}
}

// With the export on and GODEBUG unset, as TestMain leaves it, so turning on
// no debug output, neither build refuses or warns of it.
func TestRunWithNoDebugOutputOnDoesntWarnOfIt(t *testing.T) {
	clearResourceEnv(t)
	rcv := startOTLPReceiver(t, http.StatusOK)
	var logs bytes.Buffer
	if _, err := runStopped(t, textLogger(&logs), plainRun(t, rcv)); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !strings.Contains(logs.String(), `msg="ops metrics export on, over OTLP/HTTP"`) {
		t.Errorf("logs %q, want the export logged as on", logs.String())
	}
	if strings.Contains(logs.String(), debugSwitchesWarning) {
		t.Errorf("logs %q, want no warning of debug output", logs.String())
	}
}

// A build without the production tag warns that it isn't one even when its
// flags fail; a production build logs no warning.
func TestRunSaysItIsntAProductionBuildEvenWhenItsFlagsFail(t *testing.T) {
	var logs bytes.Buffer
	open := func(string) (SinkCloser, error) {
		t.Error("Run opened its sink, want it to fail on its flags first")
		return &closeCountingSink{}, nil
	}
	err := run(t.Context(), []string{"-bogus"}, textLogger(&logs), open, opsDeps{})
	if err == nil || !strings.Contains(err.Error(), "parse flags") {
		t.Errorf("Run with -bogus = %v, want the flags' error", err)
	}
	first, _, _ := strings.Cut(logs.String(), "\n")
	if got := strings.Contains(first, `level=WARN msg="`+notProductionWarning+`"`); got != !productionBuild {
		t.Errorf("Run with -bogus, production build %t: first line %q, want the warning: %t", productionBuild, first, !productionBuild)
	}
}

// The export checks GODEBUG's debug output before it reads its config, so a
// refused build never reads the token. Here the token file is missing: a
// production build refuses on http2debug, never reaching the token file, and
// any other build warns of the switch, then fails on the token file.
func TestRunChecksDebugOutputBeforeReadingTheToken(t *testing.T) {
	clearResourceEnv(t)
	t.Setenv("GODEBUG", "http2debug=1")
	rcv := startTLSReceiver(t, http.StatusOK)
	r := runWith(t, rcv, withTokenFile(t, rcv, filepath.Join(t.TempDir(), "missing.token")))
	var logs bytes.Buffer
	err := runRefused(t, textLogger(&logs), r, rcv)
	if productionBuild {
		requireNamesNoValue(t, err, []string{"http2debug", "production build refuses"}, []string{"http2debug=1"})
		if err != nil && strings.Contains(err.Error(), "token_file") {
			t.Errorf("Run = %v, want it refused before the token file is read", err)
		}
		return
	}

	requireNamesNoValue(t, err, []string{"read token_file"}, []string{"http2debug=1"})
	// Run returned on the token file, so the warning came before it.
	want := `level=WARN msg="` + debugSwitchesWarning + `" switches=http2debug`
	if !strings.Contains(logs.String(), want) {
		t.Errorf("logs %q, want %q", logs.String(), want)
	}
}

// Every Run but a probe of a build without the production tag logs first that
// it isn't one, with the export off or on; a production build never does. The
// export on line names the build.
func TestRunSaysWhenItIsntAProductionBuild(t *testing.T) {
	clearResourceEnv(t)
	rcv := startOTLPReceiver(t, http.StatusOK)
	wantBuild := map[bool]string{true: "build=production", false: "build=non-production"}[productionBuild]
	for _, r := range []struct {
		desc string
		run  opsRun
		// exportOn is whether the run logs the export on line.
		exportOn bool
	}{
		{"export off", opsRun{}, false},
		{"export on", plainRun(t, rcv), true},
	} {
		var logs bytes.Buffer
		if _, err := runStopped(t, textLogger(&logs), r.run); err != nil {
			t.Fatalf("Run with %s: %v", r.desc, err)
		}
		first, _, _ := strings.Cut(logs.String(), "\n")
		if got := strings.Contains(first, `level=WARN msg="`+notProductionWarning+`"`); got != !productionBuild {
			t.Errorf("Run with %s, production build %t: first line %q, want the warning: %t", r.desc, productionBuild, first, !productionBuild)
		}
		if got := strings.Count(logs.String(), notProductionWarning); got > 1 {
			t.Errorf("Run with %s logged the warning %d times, want at most once", r.desc, got)
		}
		if got := strings.Contains(logs.String(), `msg="ops metrics export on, over OTLP/HTTP"`) && strings.Contains(logs.String(), wantBuild); got != r.exportOn {
			t.Errorf("logs of Run with %s %q, want the export on line with %s: %t", r.desc, logs.String(), wantBuild, r.exportOn)
		}
	}
}
