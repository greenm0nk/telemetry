//go:build production

package ingest

import "testing"

// With the production tag, the build is the production one, which refuses
// debug output while the ops metrics export is on.
func TestTheProductionBuildIsProduction(t *testing.T) {
	if !productionBuild {
		t.Fatal("productionBuild is false with the production tag")
	}
	if err := refuseDebugOutput(productionBuild, []string{"http2debug"}); err == nil {
		t.Error("refuseDebugOutput in the production build = nil, want the switch refused")
	}
}
