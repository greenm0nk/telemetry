package citest

import (
	"cmp"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"slices"
	"strings"
	"testing"
)

// repoRoot is the repository's root, relative to this package's directory.
const repoRoot = "../.."

// quickstartFile is the public quickstart, relative to repoRoot.
const quickstartFile = "QUICKSTART.md"

// quickstartJob is the ci.yml job that runs the quickstart's commands.
const quickstartJob = "linux-quickstart"

// quickstartJobs are the ci.yml jobs that run the quickstart's steps: its
// commands on Linux, and its Go install, the build and the tests on each
// system.
var quickstartJobs = []string{quickstartJob, "macos", "windows"}

// shellFences are the info strings of the quickstart's fenced blocks that
// hold commands, one a line.
var shellFences = []string{"sh", "bash", "shell"}

// background returns command in the one form in which the quickstart job may
// run it in the background, as a second terminal would hold it: with its
// output in the service's log.
func background(command string) string {
	return command + ` > "$RUNNER_TEMP/service.log" 2>&1 &`
}

// notRunCommand is a command in the quickstart's blocks that the quickstart
// job leaves out, and why.
type notRunCommand struct{ command, why string }

// The starts of the quickstart's Compose commands: with compose.yaml alone,
// and with Google sign-in's overlay too.
const (
	compose       = "docker compose --project-directory . -f prototypes/compose.yaml"
	composeGoogle = compose + " -f prototypes/compose.google.yaml"
)

// Commands a list below and quickstartMutations both name.
const (
	prometheusService = "go run ./prototypes/cmd/ingest -ops-config prototypes/prometheus/ops-metrics.json"
	prometheusCheck   = compose + ` --profile prometheus exec -T prometheus promtool query instant http://127.0.0.1:9090 'ingest_state{job="telemetry-ingest"}' | grep ingest_state`
	kafkaUp           = compose + " --profile kafka up -d"
	googleUp          = composeGoogle + " --profile postgres up --detach --wait"
)

// Why the job leaves out each option it doesn't run.
const (
	clickHouseLeftOut = "it's for the ClickHouse week, which takes 15 to 19 minutes"
	collectorLeftOut  = "it's for the Collector example, which would add ClickHouse and the Collector to the job, and whose stack tests are run by hand"
	kafkaLeftOut      = "it's for Kafka, which would add ClickHouse and a broker to the job, and whose stack tests are run by hand"
	googleLeftOut     = "it's for Google sign-in, which needs a Google client and a person to consent"
)

// notRun are the commands in the quickstart's blocks that the quickstart job
// leaves out.
var notRun = []notRunCommand{
	{"docker pull otel/opentelemetry-collector-contrib:0.166.0@sha256:3e18fe04181de50bdd72e23ad4a4d6214b54351e63d496f1c58127cc4541ad7f", collectorLeftOut},
	{compose + " --profile collector up --detach --wait", collectorLeftOut},
	{"go run ./prototypes/cmd/ingest -ops-config prototypes/collector/ops-metrics.json", collectorLeftOut},
	{compose + " --profile clickhouse up --detach --wait", clickHouseLeftOut},
	{"go run ./prototypes/cmd/clickhouse", clickHouseLeftOut},
	{"docker pull apache/kafka:4.4.0@sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f", kafkaLeftOut},
	{kafkaUp, kafkaLeftOut},
	{"go run ./prototypes/cmd/kafka", kafkaLeftOut},
	{`read -rs GOOGLE_ID; printf '%s' "$GOOGLE_ID" | ` + composeGoogle + " run --rm -T --no-deps secrets set google-client-id; unset GOOGLE_ID", googleLeftOut},
	{`read -rs GOOGLE_SECRET; printf '%s' "$GOOGLE_SECRET" | ` + composeGoogle + " run --rm -T --no-deps secrets set google-client-secret; unset GOOGLE_SECRET", googleLeftOut},
	{`read -r GOOGLE_EMAIL; printf '%s' "$GOOGLE_EMAIL" | ` + composeGoogle + " run --rm -T --no-deps secrets set google-email; unset GOOGLE_EMAIL", googleLeftOut},
	{googleUp, googleLeftOut},
	{"bash prototypes/secrets/set-password.sh viewer", "it asks for the viewer's password at a prompt, which CI can't answer, so the job pipes a random password to it, in the lines the job-only list gives"},
}

// inlineCommand is a command the quickstart names in its text, in backticks,
// not in a block, that the quickstart job runs: as the page writes it, and as
// the job runs it.
type inlineCommand struct{ page, run string }

// inlineCommands are the quickstart's inline commands the quickstart job
// runs.
var inlineCommands = []inlineCommand{
	{"docker version", "docker version"},
	{"docker compose version", "docker compose version"},
	// The page's stop, with the -v it says deletes the data.
	{"docker compose --project-directory . -f prototypes/compose.yaml --profile postgres down",
		"docker compose --project-directory . -f prototypes/compose.yaml --profile postgres down -v"},
}

// jobOnlyLines are run lines of the quickstart job that are none of the
// quickstart's commands, and why the job runs them.
type jobOnlyLines struct {
	why   string
	lines []string
}

// jobOnly are the quickstart job's run lines that are none of the
// quickstart's commands, by why the job runs them.
var jobOnly = []jobOnlyLines{
	{"they install Go as the page's Linux line says, from go.dev with its SHA-256 checked, as Go's install page shows", []string{
		`curl -fsSL -o "$RUNNER_TEMP/$FILE" "https://go.dev/dl/$FILE"`,
		`echo "$SHA256  $RUNNER_TEMP/$FILE" | sha256sum --check --strict`,
		"sudo rm -rf /usr/local/go",
		`sudo tar -C /usr/local -xzf "$RUNNER_TEMP/$FILE"`,
		`echo "/usr/local/go/bin" >> "$GITHUB_PATH"`,
	}},
	{"they check that go version prints the Go installed, not the runner's own", []string{
		`got="$(go version)"`,
		`echo "$got"`,
		`[ "$got" = "$WANT" ]`,
	}},
	{"they hold a service in the background, as a second terminal would: they show its log, wait for it to listen before the week is sent, and stop it as Ctrl+C would", []string{
		`trap 'cat "$RUNNER_TEMP/service.log"' EXIT`,
		"service=$!",
		`until grep -q "ingest listening on the loopback interface" "$RUNNER_TEMP/service.log"; do`,
		`kill -0 "$service"`,
		"sleep 1",
		"done",
		`pkill -INT -P "$service"`,
		`wait "$service"`,
	}},
	{"it checks for the hour files the page says the week lands in", []string{"ls -l prototypes/data/events-*.ndjson"}},
	{"they pipe a new random password, masked in the log, to the page's password step, which asks at a prompt CI can't answer", []string{
		`viewer_password="$(openssl rand -hex 24)"`,
		`echo "::add-mask::$viewer_password"`,
		`printf '%s\n%s\n' "$viewer_password" "$viewer_password" | bash prototypes/secrets/set-password.sh viewer`,
	}},
	{"the Postgres stack tests check what the week stored, as prototypes/README.md runs them", []string{
		"go test -tags postgresstack -count=1 -timeout 20m ./prototypes/postgres/",
	}},
	{"it checks that the service's ops metrics reached the local Prometheus, which the page's reader sees on the dashboard", []string{prometheusCheck}},
}

// versionMark stands for Go's version in goInstalls' formats.
const versionMark = "<version>"

// goInstall is how one system's CI job installs Go, and how the quickstart's
// line for that system says to, each a format holding versionMark.
type goInstall struct {
	system string   // as the quickstart's line and the job's step names name it
	file   string   // the file of go.dev/dl the install step's FILE names
	want   string   // what the check step's WANT says go version prints
	names  []string // what the quickstart's line for the system names
}

// goInstalls are the CI jobs' Go installs.
var goInstalls = []goInstall{
	{"Linux", "go<version>.linux-amd64.tar.gz", "go version go<version> linux/amd64", []string{"`.tar.gz`"}},
	{"macOS", "go<version>.darwin-arm64.pkg", "go version go<version> darwin/arm64", []string{"`.pkg`", "`darwin-arm64`"}},
	{"Windows", "go<version>.windows-amd64.msi", "go version go<version> windows/amd64", []string{"`go<version>.windows-amd64.msi`"}},
}

// withVersion returns format with version in place of versionMark.
func withVersion(format, version string) string {
	return strings.ReplaceAll(format, versionMark, version)
}

// jobStep is a step of a job in a workflow's lines: the index of its "- "
// line, its name, or that line for a step with none, and its run: script's
// lines, trimmed.
type jobStep struct {
	header int
	name   string
	runs   []string
}

// jobNamed returns the index of the line that names the job called name, a
// key of jobs:, or -1.
func jobNamed(lines []string, name string) int {
	return slices.IndexFunc(lines, func(line string) bool { return strings.TrimRight(line, " \r") == "  "+name+":" })
}

// jobSteps returns the steps of the job whose name is at header: the items of
// the first sequence among the job's keys, as keysEnd bounds them, each a
// "- " line indented as the first is.
func jobSteps(lines []string, header int) []jobStep {
	end := keysEnd(lines, header+1, indent(lines[header]))
	first := indexAfter(lines[:end], header, isItem)
	if first < 0 {
		return nil
	}
	var steps []jobStep
	for i := first; i < end; i++ {
		if !isItem(lines[i]) || indent(lines[i]) != indent(lines[first]) {
			continue
		}
		name, _ := strings.CutPrefix(strings.TrimSpace(lines[i]), "- name: ")
		steps = append(steps, jobStep{header: i, name: name, runs: runLines(strings.Join(lines[i:stepEnd(lines, i)], "\n"))})
	}
	return steps
}

// fencedCommands returns each line of page's fenced blocks whose info string
// is one of shellFences, trimmed, blank lines aside: a command each.
func fencedCommands(page string) []string {
	var commands []string
	inFence, inShell := false, false
	for _, line := range strings.Split(page, "\n") {
		text := strings.TrimSpace(line)
		if info, ok := strings.CutPrefix(text, "```"); ok {
			inShell = !inFence && slices.Contains(shellFences, info)
			inFence = !inFence
			continue
		}
		if inShell && text != "" {
			commands = append(commands, text)
		}
	}
	return commands
}

// checkQuickstart returns an error for each way page, the quickstart, and
// workflow's quickstart job differ, each naming the command or the line, in
// both directions: a command in the page's blocks, as fencedCommands finds
// them, that checkPageCommand refuses; one notRun lists that no block of the
// page holds; one of inlineCommands that checkInlineCommand refuses; and a
// run line of the job, or a line jobOnly lists, that checkJobLines refuses.
func checkQuickstart(page, workflow string) error {
	lines := strings.Split(workflow, "\n")
	header := jobNamed(lines, quickstartJob)
	if header < 0 {
		return fmt.Errorf("ci.yml has no job called %s", quickstartJob)
	}
	steps := jobSteps(lines, header)
	commands := fencedCommands(page)
	var errs []error
	for _, command := range commands {
		errs = append(errs, checkPageCommand(steps, command))
	}
	for _, n := range notRun {
		if !slices.Contains(commands, n.command) {
			errs = append(errs, fmt.Errorf("the not-run list names %q, left out because %s, but no block of the quickstart holds it", n.command, n.why))
		}
	}
	for _, c := range inlineCommands {
		errs = append(errs, checkInlineCommand(page, steps, c))
	}
	return errors.Join(append(errs, checkJobLines(steps, commands))...)
}

// checkPageCommand returns an error naming command, one in the quickstart's
// blocks, unless exactly one of these holds: a step of steps, the quickstart
// job's, runs it, as written or as background writes it; or notRun lists it.
func checkPageCommand(steps []jobStep, command string) error {
	i := slices.IndexFunc(steps, func(step jobStep) bool {
		return slices.Contains(step.runs, command) || slices.Contains(step.runs, background(command))
	})
	listed := slices.ContainsFunc(notRun, func(n notRunCommand) bool { return n.command == command })
	switch {
	case i < 0 && listed:
		return nil
	case i < 0:
		return fmt.Errorf("the quickstart's %q: no step of %s runs it, as written or as %q, and the not-run list doesn't name it",
			command, quickstartJob, background(command))
	case listed:
		return fmt.Errorf("the quickstart's %q: the not-run list names it, but %s's step %q runs it", command, quickstartJob, steps[i].name)
	}
	return nil
}

// checkInlineCommand returns an error unless page, the quickstart, names
// command's page form in backticks, and a step of steps, the quickstart
// job's, runs its run form.
func checkInlineCommand(page string, steps []jobStep, command inlineCommand) error {
	var errs []error
	if !strings.Contains(page, "`"+command.page+"`") {
		errs = append(errs, fmt.Errorf("the quickstart doesn't name `%s`, which %s runs as %q", command.page, quickstartJob, command.run))
	}
	if !slices.ContainsFunc(steps, func(step jobStep) bool { return slices.Contains(step.runs, command.run) }) {
		errs = append(errs, fmt.Errorf("the quickstart's `%s`: no step of %s runs it as %q", command.page, quickstartJob, command.run))
	}
	return errors.Join(errs...)
}

// checkJobLines returns an error naming, with its step, each run line of
// steps, the quickstart job's, blank lines and comments aside, that the job
// may not run, as allowedJobLines decides, and one for each line jobOnly
// lists that no step runs: so a command can't leave the page while the job
// still runs it, nor join the job alone.
func checkJobLines(steps []jobStep, commands []string) error {
	allowed := allowedJobLines(commands)
	var errs []error
	for _, step := range steps {
		for _, line := range step.runs {
			if line != "" && !strings.HasPrefix(line, "#") && !allowed[line] {
				errs = append(errs, fmt.Errorf("the step %q runs %q, which is none of the quickstart's commands and isn't on the job-only list", step.name, line))
			}
		}
	}
	return errors.Join(append(errs, staleJobOnly(steps)...)...)
}

// allowedJobLines returns the run lines the quickstart job may run: each of
// commands, the quickstart's, as written and as background writes it, each of
// inlineCommands' run form, and each line jobOnly lists.
func allowedJobLines(commands []string) map[string]bool {
	allowed := map[string]bool{}
	for _, command := range commands {
		allowed[command] = true
		allowed[background(command)] = true
	}
	for _, c := range inlineCommands {
		allowed[c.run] = true
	}
	for _, group := range jobOnly {
		for _, line := range group.lines {
			allowed[line] = true
		}
	}
	return allowed
}

// staleJobOnly returns an error for each line jobOnly lists that no step of
// steps, the quickstart job's, runs.
func staleJobOnly(steps []jobStep) []error {
	var errs []error
	for _, group := range jobOnly {
		for _, line := range group.lines {
			if !slices.ContainsFunc(steps, func(step jobStep) bool { return slices.Contains(step.runs, line) }) {
				errs = append(errs, fmt.Errorf("the job-only list names %q (%s), but no step of %s runs it", line, group.why, quickstartJob))
			}
		}
	}
	return errs
}

// checkJobsUngated returns an error for each of jobs, ci.yml's, that is
// missing or has no steps jobSteps can read, and for the others, the errors
// checkUngated gives, from each step's own header rather than its name, so
// an unnamed step, or one named like another job's, is checked where it is:
// gateRefusal's for an if: or continue-on-error: key of a step's, as stepGate
// finds it, and jobRefusal's for one of the job's. Either key can skip the
// job or the step, or let it fail, with CI passing.
func checkJobsUngated(workflow string, jobs []string) error {
	lines := strings.Split(workflow, "\n")
	var errs []error
	for _, job := range jobs {
		header := jobNamed(lines, job)
		if header < 0 {
			errs = append(errs, fmt.Errorf("ci.yml has no job called %s", job))
			continue
		}
		steps := jobSteps(lines, header)
		if len(steps) == 0 {
			errs = append(errs, fmt.Errorf("line %d: ci.yml's job %s has no steps this check can read", header+1, job))
			continue
		}
		for _, step := range steps {
			if gate := stepGate(lines, step.header); gate >= 0 {
				errs = append(errs, gateRefusal(lines, gate, step.name))
			}
		}
		// Once a job, through its last step: the job's keys are the same for
		// each of its steps.
		last := steps[len(steps)-1]
		errs = append(errs, jobRefusal(lines, last.header, last.name))
	}
	return errors.Join(errs...)
}

// checkGoInstalls returns an error for each way the Go install that page, the
// quickstart, and workflow's jobs give differs from version, go.mod's Go: the
// page's "You need Go" line, and for each of goInstalls, its install step's
// FILE, its check step's WANT, and the names the page's line for its system
// gives, as checkInstallLine reads them.
func checkGoInstalls(page, workflow, version string) error {
	lines := strings.Split(workflow, "\n")
	pageLines := strings.Split(page, "\n")
	var errs []error
	if want := "You need Go " + version + ","; !strings.Contains(page, want) {
		errs = append(errs, fmt.Errorf("the quickstart doesn't say %q, go.mod's Go", want))
	}
	for _, install := range goInstalls {
		errs = append(errs,
			checkStepValue(lines, "Install Go on "+install.system, "FILE", withVersion(install.file, version)),
			checkStepValue(lines, "Check Go on "+install.system, "WANT", withVersion(install.want, version)),
			checkInstallLine(pageLines, install, version))
	}
	return errors.Join(errs...)
}

// checkStepValue returns an error unless the step called step sets key, in
// its own lines, to want.
func checkStepValue(lines []string, step, key, want string) error {
	header := stepIndex(lines, step)
	if header < 0 {
		return fmt.Errorf("ci.yml has no step called %q", step)
	}
	i := slices.IndexFunc(lines[header+1:stepEnd(lines, header)], func(line string) bool {
		return strings.HasPrefix(strings.TrimSpace(line), key+":")
	})
	if i < 0 {
		return fmt.Errorf("ci.yml's step %q sets no %s, want %q", step, key, want)
	}
	if got := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(lines[header+1+i]), key+":")); got != want {
		return fmt.Errorf("ci.yml's step %q sets %s to %q, want %q", step, key, got, want)
	}
	return nil
}

// checkInstallLine returns an error for each of install's names that the
// quickstart's line for its system, of pageLines, doesn't hold.
func checkInstallLine(pageLines []string, install goInstall, version string) error {
	prefix := "- **" + install.system + ":**"
	i := slices.IndexFunc(pageLines, func(line string) bool { return strings.HasPrefix(line, prefix) })
	if i < 0 {
		return fmt.Errorf("the quickstart has no line starting %q, for the Go that ci.yml's step %q installs", prefix, "Install Go on "+install.system)
	}
	var errs []error
	for _, format := range install.names {
		if name := withVersion(format, version); !strings.Contains(pageLines[i], name) {
			errs = append(errs, fmt.Errorf("the quickstart's %s line doesn't name %s, as ci.yml's step %q installs it",
				install.system, name, "Install Go on "+install.system))
		}
	}
	return errors.Join(errs...)
}

// checkQuickstartInCI returns checkQuickstart's errors, checkGoInstalls' and
// checkJobsUngated's for quickstartJobs.
func checkQuickstartInCI(page, workflow, version string) error {
	return errors.Join(checkQuickstart(page, workflow), checkGoInstalls(page, workflow, version), checkJobsUngated(workflow, quickstartJobs))
}

// readRepoFile returns the text of the file name, relative to repoRoot.
func readRepoFile(t *testing.T, name string) string {
	t.Helper()
	text, err := fs.ReadFile(os.DirFS(repoRoot), name)
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	return string(text)
}

// goModVersion returns the Go version go.mod's go line names.
func goModVersion(t *testing.T) string {
	t.Helper()
	for _, line := range strings.Split(readRepoFile(t, "go.mod"), "\n") {
		if version, ok := strings.CutPrefix(strings.TrimSpace(line), "go "); ok {
			return strings.TrimSpace(version)
		}
	}
	t.Fatal("go.mod has no go line")
	return ""
}

// Each command in the quickstart's blocks is one linux-quickstart runs, or
// one the not-run list leaves out; each line the job runs is the page's, or
// one the job-only list gives a reason for; the Go the page says to install
// is the one the jobs install, at go.mod's version; and no job that runs the
// quickstart's steps, nor any of its steps, can be skipped or let fail. So
// neither the page nor the jobs can change alone.
func TestCIRunsTheQuickstart(t *testing.T) {
	if err := checkQuickstartInCI(readRepoFile(t, quickstartFile), readWorkflow(t, workflowFile), goModVersion(t)); err != nil {
		t.Fatalf("%s and ci.yml differ:\n%v", quickstartFile, err)
	}
}

// quickstartMutation is the quickstart, ci.yml or go.mod's version changed one
// way, and what checkQuickstartInCI's error must hold.
type quickstartMutation struct {
	desc           string
	page, workflow []workflowEdit
	version        string // in place of go.mod's, when set
	want           string
}

// upCommand is the quickstart's start of the Postgres profile.
const upCommand = compose + " --profile postgres up --detach --wait"

// lineWith returns the first line of text that holds marker, as written, or
// "" when none does.
func lineWith(text, marker string) string {
	lines := strings.Split(text, "\n")
	if i := slices.IndexFunc(lines, func(line string) bool { return strings.Contains(line, marker) }); i >= 0 {
		return lines[i]
	}
	return ""
}

// quickstartMutations returns the changes checkQuickstartInCI must refuse,
// for page, the quickstart, and ci.yml at go.mod's version, version.
func quickstartMutations(page, version string) []quickstartMutation {
	const other = "0.0.1"
	return []quickstartMutation{
		{desc: "a command dropped from the page", page: []workflowEdit{{lineWith(page, "docker pull postgres:") + "\n", ""}},
			want: `the step "Create the secrets volume and pull the images" runs "docker pull postgres:`},
		{desc: "a line added only to the job", workflow: []workflowEdit{{"          docker pull grafana/", "          docker pull busybox\n          docker pull grafana/"}},
			want: `the step "Create the secrets volume and pull the images" runs "docker pull busybox", which is none of the quickstart's commands`},
		{desc: "a job-only line dropped from the job", workflow: []workflowEdit{{"          ls -l prototypes/data/events-*.ndjson\n", ""}},
			want: `the job-only list names "ls -l prototypes/data/events-*.ndjson" (it checks for the hour files the page says the week lands in), but no step of linux-quickstart runs it`},
		{desc: "the piped password dropped from the job", workflow: []workflowEdit{{"          " + `printf '%s\n%s\n' "$viewer_password" "$viewer_password" | bash prototypes/secrets/set-password.sh viewer` + "\n", ""}},
			want: `the job-only list names "printf '%s\\n%s\\n' \"$viewer_password\" \"$viewer_password\" | bash prototypes/secrets/set-password.sh viewer" (they pipe a new random password, masked in the log, to the page's password step, which asks at a prompt CI can't answer), but no step of linux-quickstart runs it`},
		{desc: "the windows job let fail", workflow: []workflowEdit{{"  windows:\n", "  windows:\n    continue-on-error: true\n"}},
			want: `the job holding the step "Test on Windows without Docker" has "continue-on-error: true"`},
		{desc: "the stack tests skipped", workflow: []workflowEdit{{"      - name: Postgres stack tests\n", "      - name: Postgres stack tests\n        if: false\n"}},
			want: `the step "Postgres stack tests" has "if: false"`},
		{desc: "a command changed on the page", page: []workflowEdit{{upCommand + "\n", compose + " --profile postgres up --wait\n"}},
			want: `the quickstart's "` + compose + ` --profile postgres up --wait": no step of linux-quickstart runs it`},
		{desc: "a command changed in the job", workflow: []workflowEdit{{"--profile postgres up --detach --wait\n", "--profile postgres up --wait --detach\n"}},
			want: `the quickstart's "` + upCommand + `": no step of linux-quickstart runs it`},
		{desc: "a command added to the page", page: []workflowEdit{{"   docker volume create telemetry-secrets\n", "   docker volume create telemetry-secrets\n   docker volume ls\n"}},
			want: `the quickstart's "docker volume ls": no step of linux-quickstart runs it`},
		{desc: "a pull dropped from the job", workflow: []workflowEdit{{"docker pull clickhouse/", "docker pull --quiet clickhouse/"}},
			want: `the quickstart's "docker pull clickhouse/clickhouse-server:`},
		{desc: "a service started in another form", workflow: []workflowEdit{{"go run ./prototypes/cmd/postgres >", "nohup go run ./prototypes/cmd/postgres >"}},
			want: `the quickstart's "go run ./prototypes/cmd/postgres": no step of linux-quickstart runs it, as written or as`},
		{desc: "a step that runs a command skipped", workflow: []workflowEdit{{"      - name: Start the Postgres profile\n", "      - name: Start the Postgres profile\n        if: false\n"}},
			want: `the step "Start the Postgres profile" has "if: false"`},
		{desc: "a step that runs a service let fail", workflow: []workflowEdit{{"      - name: Send the week to Postgres\n", "      - name: Send the week to Postgres\n        continue-on-error: true\n"}},
			want: `the step "Send the week to Postgres" has "continue-on-error: true"`},
		{desc: "the job let fail", workflow: []workflowEdit{{"  linux-quickstart:\n", "  linux-quickstart:\n    continue-on-error: true\n"}},
			want: `the job holding the step "Send the week's ops metrics to Prometheus" has "continue-on-error: true"`},
		{desc: "the local Prometheus's service started without its config", workflow: []workflowEdit{{prometheusService + " >", "go run ./prototypes/cmd/ingest >"}},
			want: fmt.Sprintf("the quickstart's %q: no step of linux-quickstart runs it", prometheusService)},
		{desc: "the check of Prometheus dropped from the job", workflow: []workflowEdit{{"          " + prometheusCheck + "\n", ""}},
			want: fmt.Sprintf("the job-only list names %q", prometheusCheck)},
		{desc: "Kafka's start made to wait on the page", page: []workflowEdit{{kafkaUp + "\n", compose + " --profile kafka up --detach --wait\n"}},
			want: fmt.Sprintf("the not-run list names %q", kafkaUp)},
		{desc: "Google sign-in's overlay dropped from its start on the page", page: []workflowEdit{{googleUp + "\n", upCommand + "\n"}},
			want: fmt.Sprintf("the not-run list names %q", googleUp)},
		{desc: "a left-out command changed on the page", page: []workflowEdit{{"read -rs GOOGLE_ID;", "read -r GOOGLE_ID;"}},
			want: `the not-run list names "read -rs GOOGLE_ID; printf '%s' `},
		{desc: "a left-out command run by the job", workflow: []workflowEdit{{"          docker volume create telemetry-secrets\n", "          docker volume create telemetry-secrets\n          " + notRun[0].command + "\n"}},
			want: `the not-run list names it, but linux-quickstart's step "Create the secrets volume and pull the images" runs it`},
		{desc: "an inline command changed on the page", page: []workflowEdit{{"`docker compose version` show", "`docker compose ls` show"}},
			want: "the quickstart doesn't name `docker compose version`, which linux-quickstart runs"},
		{desc: "the stop's -v dropped from the job", workflow: []workflowEdit{{"--profile postgres down -v\n", "--profile postgres down\n"}},
			want: "the quickstart's `docker compose --project-directory . -f prototypes/compose.yaml --profile postgres down`: no step of linux-quickstart runs it as"},
		{desc: "the page's Go version changed", page: []workflowEdit{{"You need Go " + version + ",", "You need Go " + other + ","}},
			want: `the quickstart doesn't say "You need Go ` + version + `,"`},
		{desc: "go.mod's Go changed alone", version: other,
			want: `ci.yml's step "Install Go on Linux" sets FILE to "go` + version + `.linux-amd64.tar.gz", want "go` + other + `.linux-amd64.tar.gz"`},
		{desc: "a job's Go file changed", workflow: []workflowEdit{{"FILE: go" + version + ".darwin-arm64.pkg", "FILE: go" + version + ".darwin-amd64.pkg"}},
			want: `ci.yml's step "Install Go on macOS" sets FILE to "go` + version + `.darwin-amd64.pkg", want "go` + version + `.darwin-arm64.pkg"`},
		{desc: "a job's Go check changed", workflow: []workflowEdit{{"WANT: go version go" + version + " windows/amd64", "WANT: go version go" + other + " windows/amd64"}},
			want: `ci.yml's step "Check Go on Windows" sets WANT to "go version go` + other + ` windows/amd64"`},
		{desc: "the page's Windows file changed", page: []workflowEdit{{"`go" + version + ".windows-amd64.msi`", "`go" + other + ".windows-amd64.msi`"}},
			want: "the quickstart's Windows line doesn't name `go" + version + ".windows-amd64.msi`"},
		{desc: "the page's macOS chip dropped", page: []workflowEdit{{"`darwin-arm64` or ", ""}},
			want: "the quickstart's macOS line doesn't name `darwin-arm64`"},
		{desc: "the page's Linux archive dropped", page: []workflowEdit{{"Go's `.tar.gz` for your chip", "Go's archive for your chip"}},
			want: "the quickstart's Linux line doesn't name `.tar.gz`"},
	}
}

// The check refuses each change quickstartMutations makes to the page, the
// jobs or go.mod's Go alone, naming the command or the file that differs.
func TestQuickstartCheckRefusesEachDifference(t *testing.T) {
	page, workflow, version := readRepoFile(t, quickstartFile), readWorkflow(t, workflowFile), goModVersion(t)
	for _, m := range quickstartMutations(page, version) {
		t.Run(m.desc, func(t *testing.T) {
			err := checkQuickstartInCI(edited(t, page, m.page), edited(t, workflow, m.workflow), cmp.Or(m.version, version))
			t.Logf("checkQuickstartInCI(changed) = %v", err)
			if err == nil || !strings.Contains(err.Error(), m.want) {
				t.Errorf("checkQuickstartInCI(changed) = %v, want an error holding %q", err, m.want)
			}
		})
	}
}
