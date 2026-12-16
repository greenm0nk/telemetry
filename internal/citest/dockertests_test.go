package citest

import (
	"errors"
	"fmt"
	"go/ast"
	"go/build"
	"go/parser"
	"go/token"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// dockerTestsKey is the workflow-level variable that names, as one regular
// expression, the tests the macos and windows jobs skip.
const dockerTestsKey = "DOCKER_TESTS"

// dockerTestsValue matches DOCKER_TESTS' value as ci.yml writes it: test
// names, each whole, as one anchored alternation in double quotes.
var dockerTestsValue = regexp.MustCompile(`^"\^\(((?:\w+\|)*\w+)\)\$"$`)

// skipSteps are the steps that run the tests with DOCKER_TESTS skipped, each
// as skipCommand runs them.
var skipSteps = []string{"Test on macOS without Docker", "Test on Windows without Docker"}

// skipCommand is how each of skipSteps runs the tests.
const skipCommand = `go test -race -timeout 30m -skip "$DOCKER_TESTS" ./...`

// dockerTests returns the test names DOCKER_TESTS lists in workflow, set at
// the top-level env:'s indent.
func dockerTests(workflow string) ([]string, error) {
	for _, line := range strings.Split(workflow, "\n") {
		value, ok := strings.CutPrefix(line, "  "+dockerTestsKey+":")
		if !ok {
			continue
		}
		m := dockerTestsValue.FindStringSubmatch(strings.TrimSpace(value))
		if m == nil {
			return nil, fmt.Errorf(`ci.yml's %s is %s, want "^(TestA|TestB)$": test names, each whole`, dockerTestsKey, strings.TrimSpace(value))
		}
		return strings.Split(m[1], "|"), nil
	}
	return nil, fmt.Errorf("ci.yml's top-level env: sets no %s", dockerTestsKey)
}

// checkDockerTests returns an error naming each of names that isn't one of
// tests.
func checkDockerTests(names []string, tests map[string]bool) error {
	var errs []error
	for _, name := range names {
		if !tests[name] {
			errs = append(errs, fmt.Errorf("ci.yml's %s names %s, which is no test that go test ./... compiles", dockerTestsKey, name))
		}
	}
	return errors.Join(errs...)
}

// checkSkipStep returns an error unless the step called name runs
// skipCommand in its own run: script and has no if: or continue-on-error:
// key, as checkUngated decides.
func checkSkipStep(lines []string, name string) error {
	header := stepIndex(lines, name)
	if header < 0 {
		return fmt.Errorf("no step is called %q", name)
	}
	if !slices.Contains(runLines(strings.Join(lines[header:stepEnd(lines, header)], "\n")), skipCommand) {
		return fmt.Errorf("the step %q doesn't run %q", name, skipCommand)
	}
	return checkUngated(lines, []string{name})
}

// checkDockerTestsInCI returns an error for each name DOCKER_TESTS lists in
// workflow that isn't one of tests, and for each of skipSteps that
// checkSkipStep refuses.
func checkDockerTestsInCI(workflow string, tests map[string]bool) error {
	names, err := dockerTests(workflow)
	errs := []error{err, checkDockerTests(names, tests)}
	lines := strings.Split(workflow, "\n")
	for _, name := range skipSteps {
		errs = append(errs, checkSkipStep(lines, name))
	}
	return errors.Join(errs...)
}

// compiledTests returns the name of each test function, a TestXxx function
// with one parameter, in the test files that go test ./... compiles under
// root: in each folder below it but those ./... skips, as skippedByPattern
// decides, the files whose build constraints the default build context,
// with no tags, satisfies.
func compiledTests(root string) (map[string]bool, error) {
	tests := map[string]bool{}
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.IsDir() {
			return nil
		}
		if path != root && skippedByPattern(entry.Name()) {
			return filepath.SkipDir
		}
		return addTests(tests, path)
	})
	return tests, err
}

// skippedByPattern reports whether go's ./... pattern skips a folder called
// name: one that starts with . or _, or testdata.
func skippedByPattern(name string) bool {
	return strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") || name == "testdata"
}

// addTests adds to tests the name of each test function in the test files go
// test compiles in dir, as build.Default lists them.
func addTests(tests map[string]bool, dir string) error {
	pkg, err := build.Default.ImportDir(dir, 0)
	if _, ok := errors.AsType[*build.NoGoError](err); ok {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read the package in %s: %w", dir, err)
	}
	for _, name := range slices.Concat(pkg.TestGoFiles, pkg.XTestGoFiles) {
		if err := addFileTests(tests, filepath.Join(dir, name)); err != nil {
			return err
		}
	}
	return nil
}

// addFileTests adds to tests the name of each test function in the Go file at
// path: a function, not a method, whose name starts with Test and which has
// one parameter.
func addFileTests(tests map[string]bool, path string) error {
	file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
	if err != nil {
		return fmt.Errorf("parse %s: %w", path, err)
	}
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if ok && fn.Recv == nil && strings.HasPrefix(fn.Name.Name, "Test") && fn.Type.Params.NumFields() == 1 {
			tests[fn.Name.Name] = true
		}
	}
	return nil
}

// Each test DOCKER_TESTS lists is one go test ./... compiles, so a test that's
// gone, or moved behind a build tag, can't stay on the list unseen, and the
// macos and windows jobs each run the tests with that list skipped, in a step
// that can't be skipped or let fail.
func TestDockerTestsAreCompiledTests(t *testing.T) {
	tests, err := compiledTests(repoRoot)
	if err != nil {
		t.Fatalf("list the repository's tests: %v", err)
	}
	if err := checkDockerTestsInCI(readWorkflow(t, workflowFile), tests); err != nil {
		t.Fatalf("ci.yml: %v", err)
	}
}

// The check refuses a name that's no test, a value in another shape, and a
// skip step that no longer skips the list or could be skipped itself.
func TestDockerTestsCheckRefusesEachMistake(t *testing.T) {
	tests, err := compiledTests(repoRoot)
	if err != nil {
		t.Fatalf("list the repository's tests: %v", err)
	}
	workflow := readWorkflow(t, workflowFile)
	macOSRun := "      - name: Test on macOS without Docker\n        run: " + skipCommand + "\n"
	mutations := []struct {
		desc string
		edit workflowEdit
		want string
	}{
		{"a name that's no test", workflowEdit{dockerTestsKey + `: "^(`, dockerTestsKey + `: "^(TestNoSuchThing|`},
			"names TestNoSuchThing, which is no test that go test ./... compiles"},
		{"a pattern that isn't anchored", workflowEdit{dockerTestsKey + `: "^(`, dockerTestsKey + `: "(`},
			`want "^(TestA|TestB)$"`},
		{"the macOS job's skip dropped", workflowEdit{macOSRun, "      - name: Test on macOS without Docker\n        run: go test -race ./...\n"},
			`the step "Test on macOS without Docker" doesn't run`},
		{"the Windows job's tests skipped", workflowEdit{"      - name: Test on Windows without Docker\n", "      - name: Test on Windows without Docker\n        if: false\n"},
			`the step "Test on Windows without Docker" has "if: false"`},
	}
	for _, m := range mutations {
		t.Run(m.desc, func(t *testing.T) {
			err := checkDockerTestsInCI(edited(t, workflow, []workflowEdit{m.edit}), tests)
			t.Logf("checkDockerTestsInCI(changed ci.yml) = %v", err)
			if err == nil || !strings.Contains(err.Error(), m.want) {
				t.Errorf("checkDockerTestsInCI(changed ci.yml) = %v, want an error holding %q", err, m.want)
			}
		})
	}
}

// compiledTests finds the tests go test ./... runs and no others: not a
// method, a function with no parameter, a Test function in a file that isn't
// a test file, or a test behind a build tag, nor any test in a folder ./...
// skips.
func TestCompiledTestsListsWhatGoTestRuns(t *testing.T) {
	root := t.TempDir()
	for _, dir := range []string{"pkg", "pkg/testdata", ".hidden", "_draft"} {
		if err := os.MkdirAll(filepath.Join(root, dir), 0o700); err != nil {
			t.Fatalf("make %s: %v", dir, err)
		}
	}
	const imports = "import \"testing\"\n\n"
	writeFixture(t, filepath.Join(root, "pkg"), "plain_test.go", "package pkg\n\n"+imports+
		"type suite struct{}\n\nfunc TestPlain(t *testing.T) {}\n\nfunc TestShaped() {}\n\nfunc (suite) TestMethod(t *testing.T) {}\n")
	writeFixture(t, filepath.Join(root, "pkg"), "external_test.go", "package pkg_test\n\n"+imports+"func TestExternal(t *testing.T) {}\n")
	writeFixture(t, filepath.Join(root, "pkg"), "tagged_test.go", "//go:build postgresstack\n\npackage pkg\n\n"+imports+"func TestTagged(t *testing.T) {}\n")
	writeFixture(t, filepath.Join(root, "pkg"), "code.go", "package pkg\n\n"+imports+"func TestInCode(t *testing.T) {}\n")
	for _, dir := range []string{"pkg/testdata", ".hidden", "_draft"} {
		writeFixture(t, filepath.Join(root, dir), "skipped_test.go", "package skipped\n\n"+imports+"func TestSkippedFolder(t *testing.T) {}\n")
	}
	tests, err := compiledTests(root)
	if err != nil {
		t.Fatalf("compiledTests: %v", err)
	}
	if got, want := slices.Sorted(maps.Keys(tests)), []string{"TestExternal", "TestPlain"}; !slices.Equal(got, want) {
		t.Errorf("compiledTests = %q, want %q", got, want)
	}
}
