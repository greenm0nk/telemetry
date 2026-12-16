package ingest

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// gopsutilPrefix starts the import path of every gopsutil package.
const gopsutilPrefix = "github.com/shirou/gopsutil/"

// gopsutilProcessPackage is the gopsutil package the service reads its own
// process through on Linux and macOS.
const gopsutilProcessPackage = "github.com/shirou/gopsutil/v4/process"

// ingestImportPath is this package's import path.
const ingestImportPath = "github.com/greenm0nk/telemetry/prototypes/ingest"

// everyBuildTag names every build tag the repository's files use, as go
// list's -tags takes them.
const everyBuildTag = "citest,production,postgresstack,chtest,opsstack,collectorstack,kafkastack,googlestack"

// No Windows build of the module's packages, their tests included, links a
// gopsutil package, with no build tag or with every one: gopsutil's Windows
// process package enables SeDebugPrivilege on the process's token as it
// loads. The Linux listing, where the service reads through gopsutil, must
// find it, so a listing that reads nothing can't pass.
func TestNoWindowsBuildLinksGopsutil(t *testing.T) {
	linux := gopsutilImports(listImports(t, "linux", ""))
	if want := ingestImportPath + " imports " + gopsutilProcessPackage; !slices.Contains(linux, want) {
		t.Fatalf("the Linux listing's imports of gopsutil are %q, want %q among them", linux, want)
	}
	for _, tags := range []string{"", everyBuildTag} {
		if found := gopsutilImports(listImports(t, "windows", tags)); len(found) > 0 {
			t.Errorf("with tags %q, a Windows build links gopsutil:\n%s", tags, strings.Join(found, "\n"))
		}
	}
}

// listFormat has go list write a line for each package: its import path, then
// each package it imports, each after a tab.
const listFormat = `{{.ImportPath}}{{range .Imports}}{{"\t"}}{{.}}{{end}}`

// listImports returns the imports of each package go list lists, by its
// import path: every package of the module, its tests included, and every
// package they depend on, built for goos with tags.
func listImports(t *testing.T, goos, tags string) map[string][]string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("find the module's root: %v", err)
	}
	list := exec.CommandContext(t.Context(), goTool(t), "list", "-deps", "-test", "-tags="+tags, "-f", listFormat, "./...") //nolint:gosec // G204: the go command on PATH, listing this module's packages.
	list.Dir = root
	list.Env = append(os.Environ(), "GOOS="+goos)
	var stderr strings.Builder
	list.Stderr = &stderr
	out, err := list.Output()
	if err != nil {
		t.Fatalf("list the module's packages for GOOS=%s with tags %q: %v\n%s", goos, tags, err, stderr.String())
	}
	imports := make(map[string][]string)
	for line := range strings.Lines(string(out)) {
		fields := strings.Split(strings.TrimSuffix(line, "\n"), "\t")
		imports[fields[0]] = fields[1:]
	}
	return imports
}

// gopsutilImports returns "<package> imports <gopsutil package>" for each
// import of a gopsutil package by a package outside gopsutil, sorted. Only
// such an import brings gopsutil into a listing of the module's packages, so
// these name every way in.
func gopsutilImports(imports map[string][]string) []string {
	var found []string
	for pkg, paths := range imports {
		if strings.HasPrefix(pkg, gopsutilPrefix) {
			continue
		}
		for _, path := range paths {
			if strings.HasPrefix(path, gopsutilPrefix) {
				found = append(found, pkg+" imports "+path)
			}
		}
	}
	slices.Sort(found)
	return found
}

// goTool returns the path of the go command on PATH.
func goTool(t *testing.T) string {
	t.Helper()
	path, err := exec.LookPath("go")
	if err != nil {
		t.Fatalf("find the go command: %v", err)
	}
	return path
}
