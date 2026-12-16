package citest

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// workflowExtensions are the extensions of the files GitHub runs as
// workflows.
var workflowExtensions = []string{".yml", ".yaml"}

// The shapes the safety check refuses, as its errors name them.
const (
	targetShape        = "names the pull_request_target trigger"
	workflowRunShape   = "names the workflow_run trigger"
	writeShape         = "grants a write permission"
	secretShape        = "reads a secret"
	noPermissionsShape = "sets no top-level permissions"
	persistedShape     = "checks out with persisted credentials"
)

// Why the safety check refuses each shape, as its errors say it.
const (
	triggerWhy = "the trigger runs with the repository's secrets and a write token even when a fork's pull request sets it off, " +
		"so a step that runs the pull request's code runs it with them; want pull_request, whose runs from a fork get neither"
	writeWhy = "want each permission read or none, so the token a pull request's code can reach can't change the repository; " +
		"reading lines, not YAML, the check refuses write as any key's value"
	secretWhy = "want no secret and no GITHUB_TOKEN read, so no step that runs a pull request's code can reach one; " +
		"the check reads comments too, since GitHub expands ${{ }} in a script's comments"
	noPermissionsWhy = "the token then takes the repository's default permissions, which the file doesn't show and which can include write; " +
		"want a top-level permissions: key granting read or less"
	persistedWhy = "want persist-credentials: false, so actions/checkout leaves no token in .git/config for the steps after it, " +
		"which run the pull request's code"
	unsetPersistWhy = "the step sets no persist-credentials, which actions/checkout defaults to true; " + persistedWhy
)

// lineRule is a shape the safety check refuses on each line its pattern
// matches, and why.
type lineRule struct {
	pattern    *regexp.Regexp
	shape, why string
}

// lineRules are the shapes the safety check refuses on any line, comments
// included. A trigger counts wherever its name is a whole word: as a key,
// as on's value or a sequence's item, or in an expression such as
// github.event.workflow_run, which only that trigger's runs have. A write
// permission is any key, quoted or not, whose value is write or write-all,
// quoted or not, in a block or a flow mapping, top-level or a job's. A secret
// read is the secrets context by name, by index or whole, as in
// toJSON(secrets), but not a key or a job called secrets, as in
// needs.secrets; secrets: inherit, which hands a reusable workflow every
// secret; or the GITHUB_TOKEN, which GitHub counts as a secret: github.token,
// github['token'], or the whole github context, which holds it, as in
// toJSON(github).
var lineRules = []lineRule{
	{wholeWord("pull_request_target"), targetShape, triggerWhy},
	{wholeWord("workflow_run"), workflowRunShape, triggerWhy},
	{regexp.MustCompile(`[\w-]+["']?\s*:\s*["']?write(?:-all)?["']?\s*(?:[,}#]|$)`), writeShape, writeWhy},
	{regexp.MustCompile(`(?:^|[^\w.-])(?:secrets\s*[.\[)]|secrets\s*:\s*["']?inherit(?:[^\w-]|$)|github\s*(?:\.\s*token(?:[^\w-]|$)|\[\s*["']token["']|\)))`), secretShape, secretWhy},
}

// wholeWord matches word where it's no part of a longer name of letters,
// digits, _ and -.
func wholeWord(word string) *regexp.Regexp {
	return regexp.MustCompile(`(?:^|[^\w-])` + regexp.QuoteMeta(word) + `(?:[^\w-]|$)`)
}

// topLevelPermissions matches a workflow's top-level permissions: key, which
// starts at column 0.
var topLevelPermissions = regexp.MustCompile(`^permissions\s*:`)

// checkoutUses matches a uses: key that names actions/checkout, in any case,
// quoted or not, as a step's first key or a later one, in a block or a flow
// mapping.
var checkoutUses = regexp.MustCompile(`(?i)(?:^|[\s{,])uses\s*:\s*["']?actions/checkout@`)

// persistCredentials matches a persist-credentials key, in a block or a flow
// mapping, and holds its value as far as a space, a comma, a } or a #.
var persistCredentials = regexp.MustCompile(`persist-credentials\s*:\s*([^\s,}#]*)`)

// yamlComment matches a line's YAML comment: from a # at the line's start, or
// after a space or a tab, to the line's end. A # inside a quoted value is cut
// too, which can only lose a key, never add one.
var yamlComment = regexp.MustCompile(`(?:^|[ \t])#.*`)

// checkWorkflowSafety returns an error for each shape in workflow, the text
// of the workflow file name, that could let a stranger's pull request run
// with a secret or a write token: a line one of lineRules matches; no
// top-level permissions: key, as permissionsRefusal decides; and a checkout
// that persists its credentials, as checkoutRefusals decides. Each error
// names the file, the shape and, but for a missing key, the line.
//
// It reads the workflow as lines, not as YAML, and refuses rather than
// guesses: a comment naming a refused shape fails, as does write as any
// key's value, but a comment never stands in for persist-credentials: false.
// Of the triggers, it refuses only pull_request_target and workflow_run:
// another that runs in the base repository's context, such as issue_comment,
// passes if no other line here refuses it. What it can't see is a shape YAML builds from parts: a
// trigger's name spelled with an escape, a write reached through an anchor
// and an alias, or a secrets expression split across lines. Nor does it read
// what a workflow calls from elsewhere: a composite action that reads
// github.token, or a reusable workflow in another repository, which can't
// widen the caller's permissions and gets no secret unless a line here hands
// it one. The repository's settings, such as who may run workflows on a
// fork's pull request, are the user's, not this check's.
func checkWorkflowSafety(name, workflow string) error {
	lines := strings.Split(workflow, "\n")
	errs := lineRefusals(name, lines)
	errs = append(errs, permissionsRefusal(name, lines))
	errs = append(errs, checkoutRefusals(name, lines)...)
	return errors.Join(errs...)
}

// lineRefusals returns an error for each line of lines, the workflow file
// name's, that each of lineRules matches.
func lineRefusals(name string, lines []string) []error {
	var errs []error
	for i, line := range lines {
		for _, rule := range lineRules {
			if rule.pattern.MatchString(line) {
				errs = append(errs, refusal(name, i, line, rule.shape, rule.why))
			}
		}
	}
	return errs
}

// permissionsRefusal returns an error unless lines, the workflow file
// name's, hold a top-level permissions: key, as topLevelPermissions finds it.
// Without one, the workflow's token has the repository's default
// permissions, which the file doesn't show.
func permissionsRefusal(name string, lines []string) error {
	if slices.ContainsFunc(lines, topLevelPermissions.MatchString) {
		return nil
	}
	return fmt.Errorf("%s: %s; %s", name, noPermissionsShape, noPermissionsWhy)
}

// checkoutRefusals returns persistRefusals' errors for each step of lines,
// the workflow file name's, whose uses: key names actions/checkout, as
// checkoutUses finds it.
func checkoutRefusals(name string, lines []string) []error {
	var errs []error
	for i, line := range lines {
		if checkoutUses.MatchString(line) {
			errs = append(errs, persistRefusals(name, lines, i)...)
		}
	}
	return errs
}

// persistRefusals returns an error for each persist-credentials key, as
// persistCredentials finds it outside a comment, of the step of lines, as
// stepBounds finds it, whose uses: key on line uses names actions/checkout,
// unless the key's value, unquoted, is false in any case; or one error at
// line uses if the step has no such key, since actions/checkout then
// persists the token.
func persistRefusals(name string, lines []string, uses int) []error {
	start, end := stepBounds(lines, uses)
	var errs []error
	found := false
	for i := start; i < end; i++ {
		m := persistCredentials.FindStringSubmatch(yamlComment.ReplaceAllString(lines[i], ""))
		if m == nil {
			continue
		}
		found = true
		if !strings.EqualFold(strings.Trim(m[1], `"'`), "false") {
			errs = append(errs, refusal(name, i, lines[i], persistedShape, persistedWhy))
		}
	}
	if !found {
		return []error{refusal(name, uses, lines[uses], persistedShape, unsetPersistWhy)}
	}
	return errs
}

// stepBounds returns where the step that lines[i] is in starts and ends:
// from its "- " line, as itemStart finds it, to its end, as stepEnd finds it;
// or lines[i] alone if no "- " line holds it, as in a flow sequence of steps.
func stepBounds(lines []string, i int) (start, end int) {
	start = itemStart(lines, i)
	if start < 0 {
		return i, i + 1
	}
	return start, stepEnd(lines, start)
}

// itemStart returns the index of the "- " line that starts the sequence item
// lines[i] is in: lines[i] itself if it starts one, or else the first line
// above it, blank lines aside, indented less than it, if that line starts
// one; or -1.
func itemStart(lines []string, i int) int {
	if isItem(lines[i]) {
		return i
	}
	for j, line := range slices.Backward(lines[:i]) {
		if strings.TrimSpace(line) == "" || indent(line) >= indent(lines[i]) {
			continue
		}
		if isItem(line) {
			return j
		}
		return -1
	}
	return -1
}

// isItem reports whether line starts a sequence item: "- " after its indent.
func isItem(line string) bool {
	return strings.HasPrefix(strings.TrimLeft(line, " "), "- ")
}

// refusal returns the error for shape, refused on line, lines[i] of the
// workflow file name, with why.
func refusal(name string, i int, line, shape, why string) error {
	return fmt.Errorf("%s line %d: %s, in %q; %s", name, i+1, shape, strings.TrimSpace(line), why)
}

// checkWorkflowsSafe runs checkWorkflowSafety on each workflow file in dir,
// as workflowFiles finds them, and returns their names, so a caller can tell
// a pass from a check that read nothing.
func checkWorkflowsSafe(dir string) ([]string, error) {
	fsys := os.DirFS(dir)
	names, err := workflowFiles(fsys)
	if err != nil {
		return nil, err
	}
	var errs []error
	for _, name := range names {
		workflow, err := fs.ReadFile(fsys, name)
		if err != nil {
			return nil, fmt.Errorf("read workflow %s: %w", name, err)
		}
		errs = append(errs, checkWorkflowSafety(name, string(workflow)))
	}
	return names, errors.Join(errs...)
}

// workflowFiles returns the name of each file at fsys's top, not in a
// folder, whose extension, in any case, is one of workflowExtensions: each
// file GitHub runs as a workflow, and any whose extension is upper case,
// which reading costs nothing.
func workflowFiles(fsys fs.FS) ([]string, error) {
	entries, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return nil, fmt.Errorf("list workflows: %w", err)
	}
	var names []string
	for _, entry := range entries {
		if !entry.IsDir() && slices.Contains(workflowExtensions, strings.ToLower(filepath.Ext(entry.Name()))) {
			names = append(names, entry.Name())
		}
	}
	return names, nil
}

// Every workflow GitHub runs from workflowDir, ci.yml among them, passes the
// safety check, so a stranger's pull request can never run with a secret or
// a write token.
func TestWorkflowsAreSafeForStrangersPullRequests(t *testing.T) {
	names, err := checkWorkflowsSafe(workflowDir)
	if err != nil {
		t.Fatalf("a workflow isn't safe for a stranger's pull request:\n%v", err)
	}
	if !slices.Contains(names, workflowFile) {
		t.Errorf("the safety check read %q, want %s among them", names, workflowFile)
	}
}

// fixtureFile is the name each of safetyFixtures is checked as.
const fixtureFile = "fixture.yml"

// safeWorkflow is a workflow the safety check passes, which each of
// safetyFixtures edits.
const safeWorkflow = `name: Fixture

on:
  pull_request:
  push:
    branches: [main]

permissions:
  contents: read

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v7
        with:
          persist-credentials: false
      - name: Test
        run: go test ./...
`

// Parts of safeWorkflow that safetyFixtures edit.
const (
	safeOn          = "on:\n  pull_request:\n  push:\n    branches: [main]\n"
	safePermissions = "permissions:\n  contents: read\n"
	safeCheckout    = "      - uses: actions/checkout@v7\n        with:\n          persist-credentials: false\n"
	safePersist     = "          persist-credentials: false\n"
	testRun         = "        run: go test ./...\n"
)

// workflowEdit replaces from, which must be in the text it edits once, with
// to.
type workflowEdit struct{ from, to string }

// refusedAt returns how the safety check's error for shape on line, 1-based,
// of fixtureFile starts.
func refusedAt(line int, shape string) string {
	return fmt.Sprintf("%s line %d: %s", fixtureFile, line, shape)
}

// safetyFixtures are edits of safeWorkflow, each with how each of the safety
// check's errors for it starts, in order: none for one it must pass. Each
// refused one makes one shape in one spelling; the rest are safe spellings
// beside them, which a check reading too much would refuse.
var safetyFixtures = []struct {
	desc  string
	edits []workflowEdit
	want  []string
}{
	{"the safe workflow", nil, nil},

	{"pull_request_target as a key", []workflowEdit{{"  pull_request:\n", "  pull_request_target:\n"}},
		[]string{refusedAt(4, targetShape)}},
	{"pull_request_target as on's value", []workflowEdit{{safeOn, "on: pull_request_target\n"}},
		[]string{refusedAt(3, targetShape)}},
	{"pull_request_target in a flow sequence", []workflowEdit{{safeOn, "on: [push, pull_request_target]\n"}},
		[]string{refusedAt(3, targetShape)}},
	{"pull_request_target as a block sequence's item", []workflowEdit{{safeOn, "on:\n  - push\n  - pull_request_target\n"}},
		[]string{refusedAt(5, targetShape)}},
	{"a workflow_run that checks out the pull request's code", []workflowEdit{
		{safeOn, "on:\n  workflow_run:\n    workflows: [CI]\n    types: [completed]\n"},
		{"        with:\n", "        with:\n          ref: ${{ github.event.workflow_run.head_sha }}\n"},
	}, []string{refusedAt(4, workflowRunShape), refusedAt(17, workflowRunShape)}},
	{"both triggers on one line", []workflowEdit{{safeOn, "on: [pull_request_target, workflow_run]\n"}},
		[]string{refusedAt(3, targetShape), refusedAt(3, workflowRunShape)}},

	{"contents: write", []workflowEdit{{"  contents: read\n", "  contents: write\n"}},
		[]string{refusedAt(9, writeShape)}},
	{"write-all", []workflowEdit{{safePermissions, "permissions: write-all\n"}},
		[]string{refusedAt(8, writeShape)}},
	{"a job's write permission", []workflowEdit{{"    runs-on: ubuntu-latest\n", "    runs-on: ubuntu-latest\n    permissions:\n      pull-requests: write\n"}},
		[]string{refusedAt(15, writeShape)}},
	{"a quoted write permission in a flow mapping", []workflowEdit{{safePermissions, "permissions: { contents: read, id-token: \"write\" }\n"}},
		[]string{refusedAt(8, writeShape)}},
	{"a write permission before another in a flow mapping", []workflowEdit{{safePermissions, "permissions: { contents: write, issues: read }\n"}},
		[]string{refusedAt(8, writeShape)}},
	{"a write permission with a comment after it", []workflowEdit{{"  contents: read\n", "  contents: write # to push tags\n"}},
		[]string{refusedAt(9, writeShape)}},
	{"a write permission under a quoted key", []workflowEdit{{safePermissions, "permissions: { \"contents\": \"write\" }\n"}},
		[]string{refusedAt(8, writeShape)}},
	{"no top-level permissions", []workflowEdit{{safePermissions + "\n", ""}},
		[]string{fixtureFile + ": " + noPermissionsShape}},
	{"no top-level permissions, but a job's", []workflowEdit{
		{safePermissions + "\n", ""},
		{"    runs-on: ubuntu-latest\n", "    runs-on: ubuntu-latest\n    permissions:\n      contents: read\n"},
	}, []string{fixtureFile + ": " + noPermissionsShape}},

	{"a secret by name", []workflowEdit{{testRun, "        env:\n          X: ${{ secrets.X }}\n" + testRun}},
		[]string{refusedAt(20, secretShape)}},
	{"a secret by index", []workflowEdit{{testRun, "        env:\n          X: ${{ secrets['X'] }}\n" + testRun}},
		[]string{refusedAt(20, secretShape)}},
	{"every secret", []workflowEdit{{testRun, "        env:\n          X: ${{ toJSON(secrets) }}\n" + testRun}},
		[]string{refusedAt(20, secretShape)}},
	{"the GITHUB_TOKEN", []workflowEdit{{testRun, "        env:\n          GH_TOKEN: ${{ github.token }}\n" + testRun}},
		[]string{refusedAt(20, secretShape)}},
	{"the GITHUB_TOKEN by index", []workflowEdit{{testRun, "        env:\n          GH_TOKEN: ${{ github['token'] }}\n" + testRun}},
		[]string{refusedAt(20, secretShape)}},
	{"the whole github context, which holds the GITHUB_TOKEN", []workflowEdit{{testRun, "        env:\n          GITHUB_CONTEXT: ${{ toJson(github) }}\n" + testRun}},
		[]string{refusedAt(20, secretShape)}},
	{"a secret in a script's comment", []workflowEdit{{testRun, "        run: |\n          # ${{ secrets.X }}\n          go test ./...\n"}},
		[]string{refusedAt(20, secretShape)}},
	{"every secret handed to a reusable workflow", []workflowEdit{{testRun, testRun + "  call:\n    uses: ./.github/workflows/called.yml\n    secrets: inherit\n"}},
		[]string{refusedAt(22, secretShape)}},

	{"persist-credentials: true", []workflowEdit{{safePersist, "          persist-credentials: true\n"}},
		[]string{refusedAt(17, persistedShape)}},
	{"persist-credentials from an expression", []workflowEdit{{safePersist, "          persist-credentials: ${{ inputs.persist }}\n"}},
		[]string{refusedAt(17, persistedShape)}},
	{"a checkout with no with: block", []workflowEdit{{safeCheckout, "      - uses: actions/checkout@v7\n"}},
		[]string{refusedAt(15, persistedShape)}},
	{"a checkout's with: block without persist-credentials", []workflowEdit{{safePersist, "          fetch-depth: 0\n"}},
		[]string{refusedAt(15, persistedShape)}},
	{"a named checkout without persist-credentials", []workflowEdit{{safeCheckout, "      - name: Check out\n        uses: actions/checkout@v7\n"}},
		[]string{refusedAt(16, persistedShape)}},
	{"a quoted checkout in another case without persist-credentials", []workflowEdit{{safeCheckout, "      - uses: 'Actions/Checkout@v7'\n"}},
		[]string{refusedAt(15, persistedShape)}},
	{"a second checkout without persist-credentials", []workflowEdit{{"      - name: Test\n", "      - uses: actions/checkout@v7\n      - name: Test\n"}},
		[]string{refusedAt(18, persistedShape)}},
	{"a checkout without persist-credentials before one with it", []workflowEdit{{safeCheckout, "      - uses: actions/checkout@v7\n" + safeCheckout}},
		[]string{refusedAt(15, persistedShape)}},
	{"a checkout in a flow sequence of steps, before a job with a safe one", []workflowEdit{
		{"  test:\n", "  lint:\n    runs-on: ubuntu-latest\n    steps: [ { uses: actions/checkout@v7 } ]\n  test:\n"},
	}, []string{refusedAt(14, persistedShape)}},
	{"a checkout in a flow mapping without persist-credentials", []workflowEdit{{safeCheckout, "      - {uses: actions/checkout@v7}\n"}},
		[]string{refusedAt(15, persistedShape)}},
	{"persist-credentials: false only in a comment where with: would be", []workflowEdit{
		{safeCheckout, "      - uses: actions/checkout@v7\n        # with:\n        #   persist-credentials: false\n"},
	}, []string{refusedAt(15, persistedShape)}},
	{"persist-credentials: false only in a comment in the with: block", []workflowEdit{
		{safePersist, "          fetch-depth: 0\n          # persist-credentials: false breaks the tag push below\n"},
	}, []string{refusedAt(15, persistedShape)}},

	{"a job called secrets, and needs.secrets", []workflowEdit{
		{"  test:\n", "  secrets:\n"},
		{testRun, testRun + "  report:\n    needs: secrets\n    if: needs.secrets.result == 'failure'\n    runs-on: ubuntu-latest\n    steps:\n      - run: go version\n"},
	}, nil},
	{"a named, quoted checkout with persist-credentials quoted in a flow mapping", []workflowEdit{
		{safeCheckout, "      - name: Check out\n        uses: \"actions/checkout@v7\"\n        with: { fetch-depth: 0, persist-credentials: \"false\" }\n"},
	}, nil},
	{"read-all, and a job's permissions: {}", []workflowEdit{
		{safePermissions, "permissions: read-all\n"},
		{"    runs-on: ubuntu-latest\n", "    runs-on: ubuntu-latest\n    permissions: {}\n"},
	}, nil},
	{"persist-credentials: False", []workflowEdit{{safePersist, "          persist-credentials: False\n"}}, nil},
	{"persist-credentials: 'false', with a comment after it", []workflowEdit{{safePersist, "          persist-credentials: 'false' # no token for the steps after\n"}}, nil},
	{"a named checkout with an id and a blank line before uses:", []workflowEdit{
		{safeCheckout, "      - name: Check out\n        id: checkout\n\n        uses: actions/checkout@v7\n        with:\n          persist-credentials: false\n"},
	}, nil},
	{"a checkout in a flow sequence of steps with persist-credentials: false", []workflowEdit{
		{"  test:\n", "  lint:\n    runs-on: ubuntu-latest\n    steps: [ { uses: actions/checkout@v7, with: { persist-credentials: false } } ]\n  test:\n"},
	}, nil},
	{"the github context's other fields", []workflowEdit{{testRun, "        env:\n          EVENT: ${{ toJSON(github.event) }}\n          SHA: ${{ github.sha }}\n" + testRun}}, nil},
}

// The safety check refuses each shape in each spelling safetyFixtures holds,
// naming the file, the shape and the line, and passes the safe spellings
// beside them.
func TestWorkflowSafetyRefusesEachShape(t *testing.T) {
	for _, fixture := range safetyFixtures {
		t.Run(fixture.desc, func(t *testing.T) {
			requireRefusals(t, checkWorkflowSafety(fixtureFile, editedWorkflow(t, fixture.edits)), fixture.want...)
		})
	}
}

// The safety check reads each file of the folder whose extension is .yml or
// .yaml, in any case, and no other: not a .md file, nor a folder named like a
// workflow, nor the files in it, which GitHub doesn't run; and its errors
// name each file it refuses.
func TestWorkflowSafetyReadsEachWorkflowFile(t *testing.T) {
	dir := t.TempDir()
	refused := editedWorkflow(t, []workflowEdit{{"  contents: read\n", "  contents: write\n"}})
	folder := filepath.Join(dir, "drafts.yml")
	if err := os.Mkdir(folder, 0o700); err != nil {
		t.Fatalf("make %s: %v", folder, err)
	}
	writeFixture(t, folder, "refused.yml", refused)
	writeFixture(t, dir, "notes.md", refused)
	writeFixture(t, dir, "safe.yml", safeWorkflow)
	writeFixture(t, dir, "refused.yaml", refused)
	writeFixture(t, dir, "REFUSED.YML", refused)
	names, err := checkWorkflowsSafe(dir)
	if want := []string{"REFUSED.YML", "refused.yaml", "safe.yml"}; !slices.Equal(names, want) {
		t.Errorf("the safety check read %q, want %q", names, want)
	}
	requireRefusals(t, err, "REFUSED.YML line 9: "+writeShape, "refused.yaml line 9: "+writeShape)
}

// editedWorkflow returns safeWorkflow with each of edits made in turn, as
// edited makes them.
func editedWorkflow(t *testing.T, edits []workflowEdit) string {
	t.Helper()
	return edited(t, safeWorkflow, edits)
}

// edited returns text with each of edits made in turn, failing the test
// unless each edit's from is in the text once when it's made.
func edited(t *testing.T, text string, edits []workflowEdit) string {
	t.Helper()
	for _, e := range edits {
		if n := strings.Count(text, e.from); n != 1 {
			t.Fatalf("fixture edit: %q is in the text %d times, want once", e.from, n)
		}
		text = strings.Replace(text, e.from, e.to, 1)
	}
	return text
}

// writeFixture writes text to the file name in dir.
func writeFixture(t *testing.T, dir, name, text string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
}

// requireRefusals fails the test unless err, the safety check's, has one
// line for each of want, in order, each starting with its want: no error at
// all for want empty.
func requireRefusals(t *testing.T, err error, want ...string) {
	t.Helper()
	var got []string
	if err != nil {
		t.Logf("the safety check refused:\n%v", err)
		got = strings.Split(err.Error(), "\n")
	}
	if len(got) != len(want) {
		t.Errorf("the safety check refused %d times, want %d:\n%s", len(got), len(want), strings.Join(got, "\n"))
		return
	}
	for i, prefix := range want {
		if !strings.HasPrefix(got[i], prefix) {
			t.Errorf("the safety check's refusal %d is %q, want it starting %q", i+1, got[i], prefix)
		}
	}
}
