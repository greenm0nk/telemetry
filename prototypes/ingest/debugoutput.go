package ingest

import (
	"fmt"
	"log/slog"
	"os"
	"runtime/debug"
	"slices"
	"strings"
)

// notProductionWarning is logged first on every Run but a probe of a build
// without the production tag.
const notProductionWarning = "not a production build: debug output may include credentials; build production with -tags production"

// debugSwitchesWarning is logged by a build without the production tag when
// the ops metrics export is on with debug-output switches on.
const debugSwitchesWarning = "GODEBUG turns on debug output, which may print the ops metrics export's credentials, its endpoint and network errors"

// warnOfNonProductionBuild logs, in a build without the production tag, that
// it isn't one.
func warnOfNonProductionBuild(logger *slog.Logger) {
	if !productionBuild {
		logger.Warn(notProductionWarning)
	}
}

// buildKind names the build for the logs: production, or non-production.
func buildKind() string {
	if productionBuild {
		return "production"
	}
	return "non-production"
}

// checkDebugOutput refuses switches, the debug-output switches on, in a
// production build, as refuseDebugOutput decides, and warns of them in any
// other. The ops metrics export calls it before it reads its token.
func checkDebugOutput(logger *slog.Logger, switches []string) error {
	if err := refuseDebugOutput(productionBuild, switches); err != nil {
		return err
	}
	if len(switches) > 0 {
		logger.Warn(debugSwitchesWarning, "switches", strings.Join(switches, ","))
	}
	return nil
}

// refuseDebugOutput returns the error a production build refuses switches,
// the debug-output switches on, with, naming them but never their values. It
// returns nil when none is on, and always in a build that isn't production,
// which warns instead.
func refuseDebugOutput(production bool, switches []string) error {
	if !production || len(switches) == 0 {
		return nil
	}
	return fmt.Errorf("GODEBUG turns on debug output (%s), which a production build refuses while the ops metrics export is on: "+
		"unset them, in the GODEBUG variable or the build's godebug settings", strings.Join(switches, ", "))
}

// godebugSettings returns the GODEBUG settings the process runs with: the
// binary's DefaultGODEBUG, which go.mod's godebug lines and //go:debug
// directives set, then the GODEBUG variable, which overrides it.
func godebugSettings() string {
	return defaultGODEBUG() + "," + os.Getenv("GODEBUG")
}

// defaultGODEBUG returns the binary's DefaultGODEBUG build setting, or ""
// when it has none.
func defaultGODEBUG() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return ""
	}
	for _, s := range info.Settings {
		if s.Key == "DefaultGODEBUG" {
			return s.Value
		}
	}
	return ""
}

// debugOutputSwitches returns the sorted names of the debug-output switches
// godebug turns on, never their values, read as Go 1.27.5 reads them:
// http2debug, netdns with a debug level, and the runtime's traces. Any other
// setting, a compatibility setting or a runtime check, prints nothing that
// could hold the ops metrics export's credentials.
func debugOutputSwitches(godebug string) []string {
	var on []string
	if http2DebugOn(godebug) {
		on = append(on, "http2debug")
	}
	for element := range strings.SplitSeq(godebug, ",") {
		key, value, _ := strings.Cut(element, "=")
		if elementTurnsOn(key, value) {
			on = append(on, key)
		}
	}
	slices.Sort(on)
	return slices.Compact(on)
}

// http2DebugOn reports whether godebug turns on HTTP/2's debug logs. net/http
// and golang.org/x/net/http2 look for the text "http2debug=1" or "=2" anywhere
// in it, even inside another key; this counts any value after "http2debug=",
// up to the next comma, but 0 and none.
func http2DebugOn(godebug string) bool {
	rest := godebug
	for {
		_, after, found := strings.Cut(rest, "http2debug=")
		if !found {
			return false
		}
		value, _, _ := strings.Cut(after, ",")
		if value != "" && value != "0" {
			return true
		}
		rest = after
	}
}

// elementTurnsOn reports whether one GODEBUG element, key=value, turns on a
// debug-output switch other than http2debug: netdns with a debug level, or a
// runtime trace at any value but 0 and none (runtime/runtime1.go and
// runtime/extern.go).
func elementTurnsOn(key, value string) bool {
	switch key {
	case "netdns":
		return netdnsDebugOn(value)
	case "gctrace", "gcpacertrace", "inittrace", "scavtrace", "schedtrace", "scheddetail":
		return value != "" && value != "0"
	}
	return false
}

// netdnsDebugOn reports whether value, a netdns setting, has a debug level
// other than 0, as net/conf.go's goDebugNetDNS reads it: split once at the
// first '+', a part that starts with a digit is the level. So go, cgo, 0 and
// go+0 have none, and 1, go+1, 2+cgo and cgo+2 have one.
func netdnsDebugOn(value string) bool {
	first, second, _ := strings.Cut(value, "+")
	return debugLevelOn(first) || debugLevelOn(second)
}

// debugLevelOn reports whether part, of a netdns setting, starts with a debug
// level other than 0: leading digits that aren't all zeros.
func debugLevelOn(part string) bool {
	digits := part[:len(part)-len(strings.TrimLeft(part, "0123456789"))]
	return strings.Trim(digits, "0") != ""
}
