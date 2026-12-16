//go:build !production

package ingest

import (
	"bytes"
	"strings"
	"testing"
)

// Without the production tag, the build is the non-production one, which
// allows debug output with a warning instead of refusing it.
func TestThePlainBuildIsntProduction(t *testing.T) {
	if productionBuild {
		t.Fatal("productionBuild is true without the production tag")
	}
	if err := refuseDebugOutput(productionBuild, []string{"http2debug"}); err != nil {
		t.Errorf("refuseDebugOutput in the plain build = %v, want nil", err)
	}
}

// The plain build's warning names every switch on, joined by commas, as the
// attribute's whole value, and lets the export go on.
func TestThePlainBuildWarnsOfEverySwitchOn(t *testing.T) {
	var logs bytes.Buffer
	if err := checkDebugOutput(textLogger(&logs), []string{"http2debug", "netdns"}); err != nil {
		t.Fatalf("checkDebugOutput in the plain build = %v, want nil", err)
	}
	want := `level=WARN msg="` + debugSwitchesWarning + `" switches=http2debug,netdns` + "\n"
	if !strings.Contains(logs.String(), want) {
		t.Errorf("logs %q, want %q", logs.String(), want)
	}
}
