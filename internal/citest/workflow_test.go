// Package citest tests the CI workflows: every tool CI downloads with curl
// must match its pinned SHA-256 before anything uses it, the production build
// is vetted, linted and tested as well as the plain one, no workflow lets a
// stranger's pull request run with a secret or a write token, CI runs the
// public quickstart's commands as the page gives them, and each test the
// macOS and Windows jobs skip is one go test ./... compiles.
package citest

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// workflowDir holds the workflows, relative to this package's directory. go
// test runs a package's tests in its source directory, wherever go test is
// started from.
const workflowDir = "../../.github/workflows"

// workflowFile is the CI workflow's name in workflowDir.
const workflowFile = "ci.yml"

// checksumCommand must run on a downloaded file before anything uses it.
const checksumCommand = "sha256sum --check --strict"

// runBlock is the shell script of one run: key, a line per element.
type runBlock struct {
	firstLine int // the workflow's 1-based line number of lines[0]
	lines     []string
}

// checkDownloads checks every curl command in the workflow's run: scripts.
// curl must write its download to a file named by -o or --output, and a later
// line must run sha256sum --check --strict on that file before any other line
// names it and before any line of the script mentions GITHUB_PATH. It returns
// how many curl commands it found, so a caller can tell a pass from a check
// that found nothing, and an error for each download that isn't checked first.
//
// It reads the workflow as text, a command per line. A curl command continued
// onto the next line fails the check, since its -o isn't on the curl line. A
// line that reaches the file without its path as written after -o, such as
// after a cd, isn't seen as a use.
func checkDownloads(workflow string) (int, error) {
	downloads := 0
	var errs []error
	for _, block := range runBlocks(strings.Split(workflow, "\n")) {
		for i, line := range block.lines {
			if !slices.Contains(strings.Fields(line), "curl") {
				continue
			}
			downloads++
			if err := checkDownload(block, i); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return downloads, errors.Join(errs...)
}

// checkDownload checks the curl command on line curl of block, as
// checkDownloads describes.
func checkDownload(block runBlock, curl int) error {
	lines := block.lines
	at := block.firstLine + curl
	file, ok := outputFile(strings.Fields(lines[curl]))
	if !ok {
		return fmt.Errorf("line %d: curl has no -o or --output file, so its download can't be checked before use", at)
	}
	check := indexAfter(lines, curl, func(line string) bool {
		return strings.Contains(line, checksumCommand) && strings.Contains(line, file)
	})
	if check < 0 {
		return fmt.Errorf("line %d: curl downloads %s, but no later line checks it with %s", at, file, checksumCommand)
	}
	// The check line names the file, so the first later line naming it is
	// either the check or a use that runs before it.
	if use := indexAfter(lines, curl, func(line string) bool { return strings.Contains(line, file) }); use < check {
		return fmt.Errorf("line %d: curl downloads %s, but line %d uses it before line %d checks it",
			at, file, block.firstLine+use, block.firstLine+check)
	}
	// GITHUB_PATH reaches later steps, some of which run after a failure, so no
	// line of the script may write it before the check, rather than relying on
	// how the runner treats a failed step's file commands.
	path := slices.IndexFunc(lines, func(line string) bool { return strings.Contains(line, "GITHUB_PATH") })
	if path >= 0 && path < check {
		return fmt.Errorf("line %d: curl downloads %s, but line %d writes GITHUB_PATH before line %d checks it",
			at, file, block.firstLine+path, block.firstLine+check)
	}
	return nil
}

// runBlocks returns the script of every run: key in a workflow's lines, in
// either form: run: cmd, or a block scalar (run: | and the lines indented
// under it).
func runBlocks(lines []string) []runBlock {
	var blocks []runBlock
	for i, line := range lines {
		column, value, ok := runKey(line)
		if !ok {
			continue
		}
		if strings.HasPrefix(value, "|") || strings.HasPrefix(value, ">") {
			blocks = append(blocks, runBlock{firstLine: i + 2, lines: lines[i+1 : blockEnd(lines, i+1, column)]})
			continue
		}
		blocks = append(blocks, runBlock{firstLine: i + 1, lines: []string{value}})
	}
	return blocks
}

// runKey reports whether line holds a run: key, with the key's column and its
// value.
func runKey(line string) (column int, value string, ok bool) {
	key := strings.TrimLeft(line, " ")
	if item, isItem := strings.CutPrefix(key, "- "); isItem {
		key = strings.TrimLeft(item, " ")
	}
	value, ok = strings.CutPrefix(key, "run:")
	return len(line) - len(key), strings.TrimSpace(value), ok
}

// blockEnd returns the index of the first line from start that isn't blank
// and is indented no deeper than column, the key's: where its block scalar
// ends.
func blockEnd(lines []string, start, column int) int {
	for i, line := range lines[start:] {
		if strings.TrimSpace(line) == "" {
			continue
		}
		if indent(line) <= column {
			return start + i
		}
	}
	return len(lines)
}

// indent returns how many spaces line starts with.
func indent(line string) int {
	return len(line) - len(strings.TrimLeft(line, " "))
}

// outputFile returns the file a curl command's -o or --output names, unquoted.
func outputFile(fields []string) (string, bool) {
	i := slices.IndexFunc(fields, func(field string) bool { return field == "-o" || field == "--output" })
	if i < 0 || i+1 == len(fields) {
		return "", false
	}
	return strings.Trim(fields[i+1], `"'`), true
}

// indexAfter returns the index of the first line after from that matches, or
// -1 when none does.
func indexAfter(lines []string, from int, match func(string) bool) int {
	i := slices.IndexFunc(lines[from+1:], match)
	if i < 0 {
		return -1
	}
	return from + 1 + i
}

// checkWorkflow runs checkDownloads on the workflow file name in dir.
func checkWorkflow(dir, name string) (int, error) {
	workflow, err := fs.ReadFile(os.DirFS(dir), name)
	if err != nil {
		return 0, fmt.Errorf("read workflow: %w", err)
	}
	return checkDownloads(string(workflow))
}

// requireCheckedDownloads fails unless checkDownloads passes the workflow
// file name, finding want curl downloads in it. Fewer would mean the parser
// missed a step, and the pass checked less than it claims; more, a new
// download the count should now include.
func requireCheckedDownloads(t *testing.T, name string, want int) {
	t.Helper()
	downloads, err := checkWorkflow(workflowDir, name)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	if downloads != want {
		t.Errorf("%s: found %d curl downloads, want %d", name, downloads, want)
	}
}

func TestCIChecksEveryDownloadBeforeUse(t *testing.T) {
	// golangci-lint, OSV-Scanner, gitleaks, and Go for Linux, macOS and Windows.
	requireCheckedDownloads(t, workflowFile, 6)
}

// Every workflow GitHub runs from workflowDir, ci.yml among them, checks each
// download before use, so a new workflow's are checked with no edit here.
func TestEveryWorkflowChecksEveryDownloadBeforeUse(t *testing.T) {
	names, err := workflowFiles(os.DirFS(workflowDir))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(names, workflowFile) {
		t.Errorf("the download check read %q, want %s among them", names, workflowFile)
	}
	for _, name := range names {
		if _, err := checkWorkflow(workflowDir, name); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// stepLines are the indexes of an install step's lines in a workflow.
type stepLines struct {
	curl, checksum, extract, path int
}

// downloadStep is a step that downloads a tool with curl: its name, and what
// the line that extracts or installs the download holds.
type downloadStep struct{ name, extract string }

// downloadMutations each break one download step; wantInMsg names the rule
// that should catch it, so a broken rule can't pass on another's error.
var downloadMutations = []struct {
	desc      string
	mutate    func(lines []string, at stepLines) []string
	wantInMsg string
}{
	{"checksum removed", func(lines []string, at stepLines) []string {
		return slices.Delete(slices.Clone(lines), at.checksum, at.checksum+1)
	}, "no later line checks it"},
	{"checksum moved after the GITHUB_PATH line", func(lines []string, at stepLines) []string {
		return moveLine(lines, at.checksum, at.path)
	}, "uses it before"},
	{"checksum moved after the extract line, still before GITHUB_PATH", func(lines []string, at stepLines) []string {
		return moveLine(lines, at.checksum, at.extract)
	}, "uses it before"},
	{"GITHUB_PATH line moved before the checksum", func(lines []string, at stepLines) []string {
		return moveLine(lines, at.path, at.checksum)
	}, "writes GITHUB_PATH before"},
	{"curl's -o removed", func(lines []string, at stepLines) []string {
		out := slices.Clone(lines)
		out[at.curl] = strings.Replace(out[at.curl], " -o ", " ", 1)
		return out
	}, "has no -o or --output file"},
}

func TestCheckDownloadsRejectsUncheckedDownloads(t *testing.T) {
	requireDownloadsGuarded(t, workflowFile, []downloadStep{
		{"Install golangci-lint", "tar -xzf"},
		{"Install OSV-Scanner", "install -m"},
		{"Install gitleaks", "tar -xzf"},
		{"Install Go on Linux", "tar -C /usr/local -xzf"},
		{"Install Go on macOS", "installer -pkg"},
		{"Install Go on Windows", "msiexec"},
	})
}

// requireDownloadsGuarded fails unless checkDownloads refuses each of steps,
// in the workflow file name, broken in each way downloadMutations breaks it.
func requireDownloadsGuarded(t *testing.T, name string, steps []downloadStep) {
	t.Helper()
	lines := strings.Split(readWorkflow(t, name), "\n")
	for _, step := range steps {
		t.Run(step.name, func(t *testing.T) {
			at := findStep(t, lines, step.name, step.extract)
			for _, m := range downloadMutations {
				t.Run(m.desc, func(t *testing.T) {
					requireRejected(t, name, m.mutate(lines, at), at.curl+1, m.wantInMsg)
				})
			}
		})
	}
}

// requireRejected writes lines to a scratch copy of the workflow file name,
// so a mutation never touches the real one, and fails unless checking it
// reports the curl on curlLine for the reason wantInMsg names.
func requireRejected(t *testing.T, name string, lines []string, curlLine int, wantInMsg string) {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(strings.Join(lines, "\n")), 0o600); err != nil {
		t.Fatalf("write scratch workflow: %v", err)
	}
	_, err := checkWorkflow(dir, name)
	if err == nil {
		t.Fatalf("checkWorkflow(mutated %s) = nil, want an error", name)
	}
	t.Logf("checkWorkflow(mutated %s) = %v", name, err)
	if want := fmt.Sprintf("line %d: ", curlLine); !strings.Contains(err.Error(), want) {
		t.Errorf("checkWorkflow(mutated %s) = %q, want it to report the curl on line %d", name, err, curlLine)
	}
	if !strings.Contains(err.Error(), wantInMsg) {
		t.Errorf("checkWorkflow(mutated %s) = %q, want it to contain %q", name, err, wantInMsg)
	}
}

// findStep returns where the install step called name has its lines.
func findStep(t *testing.T, lines []string, name, extract string) stepLines {
	t.Helper()
	curl := lineAfter(t, lines, stepHeader(t, lines, name), "curl ")
	checksum := lineAfter(t, lines, curl, checksumCommand)
	return stepLines{
		curl:     curl,
		checksum: checksum,
		extract:  lineAfter(t, lines, checksum, extract),
		path:     lineAfter(t, lines, checksum, "GITHUB_PATH"),
	}
}

// moveLine returns a copy of lines with the line at from moved to index to.
func moveLine(lines []string, from, to int) []string {
	moved := slices.Delete(slices.Clone(lines), from, from+1)
	return slices.Insert(moved, to, lines[from])
}

// readWorkflow returns the text of the workflow file name in workflowDir.
func readWorkflow(t *testing.T, name string) string {
	t.Helper()
	workflow, err := fs.ReadFile(os.DirFS(workflowDir), name)
	if err != nil {
		t.Fatalf("read workflow: %v", err)
	}
	return string(workflow)
}

// stepHeader returns the index of the "- name:" line of the step called name.
func stepHeader(t *testing.T, lines []string, name string) int {
	t.Helper()
	i := stepIndex(lines, name)
	if i < 0 {
		t.Fatalf("the workflow has no step named %q", name)
	}
	return i
}

// stepIndex returns the index of the "- name:" line of the step called name,
// or -1 when no step has that name.
func stepIndex(lines []string, name string) int {
	return slices.IndexFunc(lines, func(line string) bool { return strings.TrimSpace(line) == "- name: "+name })
}

// stepEnd returns the index where the step whose "- " line, such as its
// "- name:" line, is at header ends, as keysEnd finds it: the next line, not
// blank or a comment, indented no deeper than its "-", such as the next
// step's or the next job's.
func stepEnd(lines []string, header int) int {
	return keysEnd(lines, header+1, indent(lines[header]))
}

// keysEnd returns the index of the first line from start that isn't blank or
// a comment and is indented no deeper than column: where the keys of a
// mapping, a step's or a job's, end. YAML gives a comment line no indent of
// its own, so unlike blockEnd, which ends a block scalar, it skips them.
func keysEnd(lines []string, start, column int) int {
	for i, line := range lines[start:] {
		if withoutComment(line) != "" && indent(line) <= column {
			return start + i
		}
	}
	return len(lines)
}

// withoutComment returns line with its YAML comment, as yamlComment finds it,
// cut, and its spaces trimmed: "" for a blank line or a comment line.
func withoutComment(line string) string {
	return strings.TrimSpace(yamlComment.ReplaceAllString(line, ""))
}

// stepGate returns the index of the first of stepGates' keys, or -1 when the
// step has none.
func stepGate(lines []string, header int) int {
	gates := stepGates(lines, header)
	if len(gates) == 0 {
		return -1
	}
	return gates[0]
}

// stepGates returns the indexes of the if: and continue-on-error: keys of the
// step whose "- name:" line is at header. The step's keys are its lines
// indented as its name key is.
func stepGates(lines []string, header int) []int {
	keyColumn := indent(lines[header]) + len("- ")
	var gates []int
	for i := header + 1; i < stepEnd(lines, header); i++ {
		if indent(lines[i]) == keyColumn && gateKey(lines[i]) {
			gates = append(gates, i)
		}
	}
	return gates
}

// jobGate returns the index of the first if: or continue-on-error: key of
// the job that holds the step whose "- name:" line is at header, or -1 when
// it has neither, or when jobKeys finds no job. The job's keys are its lines
// indented as its steps: key is.
func jobGate(lines []string, header int) int {
	job, steps := jobKeys(lines, header)
	if job < 0 {
		return -1
	}
	keyColumn := indent(lines[steps])
	gate := slices.IndexFunc(lines[job+1:keysEnd(lines, job+1, indent(lines[job]))], func(line string) bool {
		return indent(line) == keyColumn && gateKey(line)
	})
	if gate < 0 {
		return -1
	}
	return job + 1 + gate
}

// jobKeys returns the index of the header line of the job that holds the
// step whose "- name:" line is at header, as jobHeader finds it, and of that
// job's steps: key, or -1, -1 when the step is in no job's block steps: list.
// It reads the job's keys with their comments cut, so a comment after
// steps: can't make it read another job's.
func jobKeys(lines []string, header int) (job, steps int) {
	job = jobHeader(lines, header)
	if job < 0 {
		return -1, -1
	}
	column := keyColumn(lines, job)
	if column <= indent(lines[job]) {
		return -1, -1
	}
	// The job's last key before the step, its sequence items aside, has to be
	// steps:, with no value on its line.
	steps = indexBefore(lines, header, func(line string) bool {
		key := withoutComment(line)
		return indent(line) == column && key != "" && !strings.HasPrefix(key, "-")
	})
	if steps <= job || withoutComment(lines[steps]) != "steps:" {
		return -1, -1
	}
	return job, steps
}

// jobHeader returns the index of the key line, under the top-level jobs:
// key, of the job whose block holds lines[i], or -1 when none does.
func jobHeader(lines []string, i int) int {
	isTop := func(line string) bool { return indent(line) == 0 && withoutComment(line) != "" }
	top := indexBefore(lines, i, isTop)
	if top < 0 || withoutComment(lines[top]) != "jobs:" {
		return -1
	}
	column := keyColumn(lines, top)
	if column <= 0 {
		return -1
	}
	job := indexBefore(lines, i, func(line string) bool {
		return indent(line) == column && withoutComment(line) != ""
	})
	if job <= top {
		return -1
	}
	return job
}

// keyColumn returns the indent of the first line after at that isn't blank
// or a comment, such as the column of the keys of the mapping whose key is on
// line at, or -1 when there's none.
func keyColumn(lines []string, at int) int {
	i := indexAfter(lines, at, func(line string) bool { return withoutComment(line) != "" })
	if i < 0 {
		return -1
	}
	return indent(lines[i])
}

// gateKey reports whether line is an if: or continue-on-error: key. Either
// can skip a step or a job, or let it fail, with CI still passing.
func gateKey(line string) bool {
	key := strings.TrimSpace(line)
	return strings.HasPrefix(key, "if:") || strings.HasPrefix(key, "continue-on-error:")
}

// indexBefore returns the index of the last line before from that matches,
// or -1 when none does.
func indexBefore(lines []string, from int, match func(string) bool) int {
	for i := from - 1; i >= 0; i-- {
		if match(lines[i]) {
			return i
		}
	}
	return -1
}

// lineAfter returns the index of the first line after from that contains
// marker.
func lineAfter(t *testing.T, lines []string, from int, marker string) int {
	t.Helper()
	i := indexAfter(lines, from, func(line string) bool { return strings.Contains(line, marker) })
	if i < 0 {
		t.Fatalf("the workflow has no line containing %q after line %d", marker, from+1)
	}
	return i
}

// runLines returns every line of the workflow's run: scripts, trimmed.
func runLines(workflow string) []string {
	var lines []string
	for _, block := range runBlocks(strings.Split(workflow, "\n")) {
		for _, line := range block.lines {
			lines = append(lines, strings.TrimSpace(line))
		}
	}
	return lines
}

// checkRuns returns an error naming each of commands that no line of the
// workflow's run: scripts is in full.
func checkRuns(workflow string, commands []string) error {
	lines := runLines(workflow)
	var errs []error
	for _, command := range commands {
		if !slices.Contains(lines, command) {
			errs = append(errs, fmt.Errorf("no step runs %q", command))
		}
	}
	return errors.Join(errs...)
}

// ciStep is a step CI must run: its name, and the command its run: key gives.
type ciStep struct{ name, command string }

// checkSteps returns an error for each of steps whose step, found by its
// name, doesn't itself run its command, as stepRuns decides, so a step of
// that name can't pass for the command run elsewhere; or that the workflow
// could skip or let fail, as checkUngated decides.
func checkSteps(workflow string, steps []ciStep) error {
	lines := strings.Split(workflow, "\n")
	var errs []error
	var names []string
	for _, step := range steps {
		names = append(names, step.name)
		if header := stepIndex(lines, step.name); header >= 0 && !stepRuns(lines, header, step.command) {
			errs = append(errs, fmt.Errorf("line %d: the step %q doesn't run %q", header+1, step.name, step.command))
		}
	}
	return errors.Join(append(errs, checkUngated(lines, names))...)
}

// stepRuns reports whether a line of a run: script of the step whose
// "- name:" line is at header is command in full.
func stepRuns(lines []string, header int, command string) bool {
	return slices.ContainsFunc(runBlocks(lines[header:stepEnd(lines, header)]), func(block runBlock) bool {
		return slices.ContainsFunc(block.lines, func(line string) bool { return strings.TrimSpace(line) == command })
	})
}

// checkUngated returns an error naming each of names that no step of lines,
// a workflow's, is called, or whose step, or the job holding it, has an if:
// or continue-on-error: key, as stepGate and jobRefusal find.
func checkUngated(lines, names []string) error {
	var errs []error
	for _, name := range names {
		header := stepIndex(lines, name)
		if header < 0 {
			errs = append(errs, fmt.Errorf("no step is called %q", name))
			continue
		}
		if gate := stepGate(lines, header); gate >= 0 {
			errs = append(errs, gateRefusal(lines, gate, name))
		}
		errs = append(errs, jobRefusal(lines, header, name))
	}
	return errors.Join(errs...)
}

// gateRefusal is the error for the step called name, whose if: or
// continue-on-error: key is lines[gate].
func gateRefusal(lines []string, gate int, name string) error {
	return fmt.Errorf("line %d: the step %q has %q, which can skip it or let it fail with CI passing",
		gate+1, name, strings.TrimSpace(lines[gate]))
}

// jobRefusal returns an error if the step called name, whose "- name:" line
// is at header, is in no job's steps: list, as jobKeys reads it, so its job's
// keys can't be checked; or if that job has an if: or continue-on-error: key,
// as jobGate finds; or else nil.
func jobRefusal(lines []string, header int, name string) error {
	if job, _ := jobKeys(lines, header); job < 0 {
		return fmt.Errorf("line %d: the step %q is in no job's steps: list that this check can read", header+1, name)
	}
	if gate := jobGate(lines, header); gate >= 0 {
		return fmt.Errorf("line %d: the job holding the step %q has %q, which can skip it or let it fail with CI passing",
			gate+1, name, strings.TrimSpace(lines[gate]))
	}
	return nil
}

// The production build swaps in files of its own, which the plain build's
// vet, lint and tests never compile, so CI vets, lints and tests it in steps
// of its own. Dropping one of those steps, or giving it or its job an if: or
// continue-on-error: key, which can skip it or let it fail, would leave those
// files unchecked with nothing failing, so the check must notice each.
func TestCIChecksTheProductionBuild(t *testing.T) {
	requireStepsGuarded(t, workflowFile, []ciStep{
		{"Vet the production build", "go vet -tags production ./..."},
		{"Lint the production build", "golangci-lint run --build-tags production"},
		{"Test the production build", "go test -race -tags production ./prototypes/ingest/"},
	})
}

// osvScan is the dependency audit's command.
const osvScan = "osv-scanner scan source --no-call-analysis=go -L go.mod"

// osvStep is the dependency audit's step, named as the workflows name it, and
// osvWhen its one deliberate gate in ci.yml: it runs even when govulncheck
// fails.
const (
	osvStep = "OSV-Scanner"
	osvWhen = "if: ${{ !cancelled() }}"
)

// The audit of go.mod lapses with CI passing if Go call analysis is turned
// back on, which passes a vulnerable version the code doesn't call, or if its
// step or job is given a key that skips it or lets it fail, so the check must
// notice each.
func TestCIAuditsGoMod(t *testing.T) {
	workflow := readWorkflow(t, workflowFile)
	if err := checkRuns(workflow, []string{osvScan}); err != nil {
		t.Fatalf("ci.yml: %v", err)
	}
	analysed := strings.Replace(workflow, " --no-call-analysis=go", "", 1)
	if analysed == workflow {
		t.Fatal("ci.yml's OSV-Scanner command has no --no-call-analysis=go to drop")
	}
	if err := checkRuns(analysed, []string{osvScan}); err == nil {
		t.Error("checkRuns(ci.yml with Go call analysis on) = nil, want an error")
	}
	lines := strings.Split(workflow, "\n")
	if err := checkAuditGates(lines); err != nil {
		t.Fatalf("ci.yml: %v", err)
	}
	for _, m := range gatedAudit(t, lines) {
		if err := checkAuditGates(m.lines); err == nil || !strings.Contains(err.Error(), m.want) {
			t.Errorf("checkAuditGates(ci.yml with the OSV-Scanner step %s) = %v, want an error holding %q", m.desc, err, m.want)
		}
	}
}

// checkAuditGates returns an error if lines, a workflow's, could skip the
// OSV-Scanner step or let it fail with CI passing: any if: or
// continue-on-error: key on the step but osvWhen, or any on its job, as
// jobRefusal finds.
func checkAuditGates(lines []string) error {
	header := stepIndex(lines, osvStep)
	if header < 0 {
		return fmt.Errorf("no step is called %q", osvStep)
	}
	var errs []error
	for _, gate := range stepGates(lines, header) {
		if withoutComment(lines[gate]) != osvWhen {
			errs = append(errs, gateRefusal(lines, gate, osvStep))
		}
	}
	return errors.Join(append(errs, jobRefusal(lines, header, osvStep))...)
}

// gatedAudit returns ci.yml's lines with the OSV-Scanner step, or its job,
// given a key that can skip it or let it fail, each with what
// checkAuditGates must say of it.
func gatedAudit(t *testing.T, lines []string) []stepMutation {
	t.Helper()
	header := stepHeader(t, lines, osvStep)
	_, steps := jobKeys(lines, header)
	gates := stepGates(lines, header)
	if steps < 0 || len(gates) != 1 {
		t.Fatalf("ci.yml's step %q isn't in a job's steps with its one gate", osvStep)
	}
	stepKey := strings.Repeat(" ", indent(lines[header])+len("- "))
	skipped := slices.Clone(lines)
	skipped[gates[0]] = stepKey + "if: false"
	return []stepMutation{
		{"given continue-on-error", slices.Insert(slices.Clone(lines), header+1, stepKey+"continue-on-error: true"), fmt.Sprintf("the step %q has", osvStep)},
		{"with its if: made false", skipped, fmt.Sprintf("the step %q has", osvStep)},
		{"in a job given if: false", slices.Insert(slices.Clone(lines), steps, strings.Repeat(" ", indent(lines[steps]))+"if: false"), "the job holding"},
	}
}

// requireStepsGuarded fails unless the workflow file name runs each of steps
// ungated, as checkSteps decides, and checkSteps notices each way
// disabledStep can disable one of them.
func requireStepsGuarded(t *testing.T, name string, steps []ciStep) {
	t.Helper()
	workflow := readWorkflow(t, name)
	if err := checkSteps(workflow, steps); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	lines := strings.Split(workflow, "\n")
	for _, step := range steps {
		for _, m := range disabledStep(t, lines, step) {
			if err := checkSteps(strings.Join(m.lines, "\n"), steps); err == nil || !strings.Contains(err.Error(), m.want) {
				t.Errorf("checkSteps(%s with the step %q %s) = %v, want an error holding %q", name, step.name, m.desc, err, m.want)
			}
		}
	}
}

// stepMutation is a workflow with one step disabled, and what checkSteps
// must say of it.
type stepMutation struct {
	desc  string
	lines []string
	want  string
}

// disabledStep returns the ways step, in lines, a workflow's, can be
// disabled, each with what checkSteps must say of it: the step dropped; its
// command moved to another step; or it or its job given a key that skips it
// or lets it fail, wherever the job's keys can sit, after a comment line at
// the left margin, or with a comment or an anchor on the job's steps: line.
func disabledStep(t *testing.T, lines []string, step ciStep) []stepMutation {
	t.Helper()
	header := stepHeader(t, lines, step.name)
	job, steps := jobKeys(lines, header)
	if job < 0 {
		t.Fatalf("the workflow's step %q is in no job's steps", step.name)
	}
	run := lineAfter(t, lines, header, "run:")
	dropped := slices.Delete(slices.Clone(lines), header, run+1)
	moved := slices.Clone(lines)
	moved[run] = strings.Repeat(" ", indent(lines[run])) + "run: echo moved"
	moved = slices.Insert(moved, stepEnd(lines, header), strings.Repeat(" ", indent(lines[header]))+"- run: "+step.command)
	commented := slices.Clone(lines)
	commented[steps] += " # the job's steps"
	// An anchor is YAML this check doesn't read, so it has to say so.
	anchored := slices.Clone(lines)
	anchored[steps] += " &steps"
	stepWant := func(key string) string { return fmt.Sprintf("the step %q has %q", step.name, key) }
	jobWant := func(key string) string { return fmt.Sprintf("the job holding the step %q has %q", step.name, key) }
	stepKey := strings.Repeat(" ", indent(lines[header])+len("- "))
	jobKey := strings.Repeat(" ", indent(lines[steps]))
	inserted := func(base []string, at int, added ...string) []string {
		return slices.Insert(slices.Clone(base), at, added...)
	}
	const margin = "# a comment at the left margin"
	jobEnd := keysEnd(lines, job+1, indent(lines[job]))
	return []stepMutation{
		{"dropped", dropped, fmt.Sprintf("no step is called %q", step.name)},
		{"with its command moved to another step", moved, fmt.Sprintf("the step %q doesn't run %q", step.name, step.command)},
		{"with continue-on-error: true after its name", inserted(lines, header+1, stepKey+"continue-on-error: true"), stepWant("continue-on-error: true")},
		{"with if: false at its end", inserted(lines, stepEnd(lines, header), stepKey+"if: false"), stepWant("if: false")},
		{"with if: false after a comment line", inserted(lines, header+1, margin, stepKey+"if: false"), stepWant("if: false")},
		{"in a job given continue-on-error: true after its name", inserted(lines, job+1, jobKey+"continue-on-error: true"), jobWant("continue-on-error: true")},
		{"in a job given if: false before its steps", inserted(lines, steps, jobKey+"if: false"), jobWant("if: false")},
		{"in a job given if: false after its steps", inserted(lines, jobEnd, jobKey+"if: false"), jobWant("if: false")},
		{"in a job given if: false after a comment line", inserted(lines, job+1, margin, jobKey+"if: false"), jobWant("if: false")},
		{"in a job given if: false, with a comment on its steps: line", inserted(commented, steps, jobKey+"if: false"), jobWant("if: false")},
		{"in a job given if: false, with an anchor on its steps: line", inserted(anchored, steps, jobKey+"if: false"), fmt.Sprintf("the step %q is in no job's steps: list", step.name)},
	}
}
