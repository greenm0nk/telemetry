package postgres_test

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"testing/fstest"
)

// fingerprintFile is the init SQL that records the hash of every init SQL
// file as it runs, so it must run last.
const fingerprintFile = "99-fingerprint.sql"

var (
	// initdbName is the form every other init SQL file's name must take: a
	// two-digit number under 90, so it sorts before fingerprintFile, a hyphen,
	// then lower-case letters a-z, digits and hyphens only, and .sql. Lower
	// case, since the image's shell sorts its glob by its locale, which puts
	// upper case among lower case, where Go's byte order puts it first: the
	// stack tests would hash the files in another order than the image ran
	// them.
	initdbName = regexp.MustCompile(`^[0-8][0-9]-[a-z0-9-]+\.sql$`)
	// initdbNumber is how initdbName starts, so a name that doesn't match it
	// can be told why: its number, or what follows.
	initdbNumber = regexp.MustCompile(`^[0-8][0-9]-`)
)

// initdbRule states initdbName's form, and why it's needed, for the errors.
const initdbRule = "name a new init SQL file NN-words.sql, where NN is a two-digit number under 90 that no other file uses, " +
	"and the words are lower-case letters a-z, digits and hyphens only, such as 04-retention-policy.sql, " +
	"so it runs before " + fingerprintFile

// initdbSQLFiles returns the names of the SQL files in initdb, the init SQL
// folder, in name order: those 99-fingerprint.sql hashes in the container
// with the shell glob *.sql. It leaves out a name starting with ".", as that
// glob does, such as an editor's lock file, .#03-scorecard.sql, or macOS's
// ._01-roles.sql; counted here, one would fail every stack test.
func initdbSQLFiles(initdb fs.FS) ([]string, error) {
	names, err := fs.Glob(initdb, "*.sql")
	if err != nil {
		return nil, fmt.Errorf("list the init SQL: %w", err)
	}
	names = slices.DeleteFunc(names, func(name string) bool { return strings.HasPrefix(name, ".") })
	if len(names) == 0 {
		return nil, errors.New("no init SQL in initdb/")
	}
	slices.Sort(names)
	return names, nil
}

func TestInitdbSQLFilesLeavesOutDotFiles(t *testing.T) {
	initdb := fstest.MapFS{
		"02-staging.sql":     {},
		"01-roles.sql":       {},
		"99-fingerprint.sql": {},
		".#03-scorecard.sql": {},
		"._01-roles.sql":     {},
		"notes.txt":          {},
	}
	got, err := initdbSQLFiles(initdb)
	if err != nil {
		t.Fatalf("initdbSQLFiles: %v", err)
	}
	want := []string{"01-roles.sql", "02-staging.sql", "99-fingerprint.sql"}
	if !slices.Equal(got, want) {
		t.Errorf("initdbSQLFiles = %v, want %v", got, want)
	}
}

// checkInitdbNames returns an error unless every entry of initdb, the init SQL
// folder, is a .sql file, dot files aside, fingerprintFile sorts last of them,
// every other name has initdbName's form, and no two names share a number.
func checkInitdbNames(initdb fs.FS) error {
	errs := []error{checkOnlySQL(initdb)}
	names, err := initdbSQLFiles(initdb)
	if err != nil {
		return errors.Join(append(errs, err)...)
	}
	if names[len(names)-1] != fingerprintFile {
		errs = append(errs, fmt.Errorf("%s doesn't sort last of %v, and it must run last, "+
			"since it records the hash of every init SQL file as it runs", fingerprintFile, names))
	}
	for _, name := range names {
		if problem := initdbNameProblem(name); problem != "" {
			errs = append(errs, fmt.Errorf("%s: %s; %s", name, problem, initdbRule))
		}
	}
	return errors.Join(append(errs, sharedNumbers(names)...)...)
}

// checkOnlySQL returns an error for each entry of initdb, the init SQL folder,
// that's neither a dot file nor a .sql file. The image runs a .sh, .sql.gz,
// .sql.xz or .sql.zst file there too, which fingerprintFile doesn't hash, so
// the stack tests' check would pass a database such a file had changed.
func checkOnlySQL(initdb fs.FS) error {
	entries, err := fs.ReadDir(initdb, ".")
	if err != nil {
		return fmt.Errorf("list initdb/: %w", err)
	}
	var errs []error
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, ".") && !strings.HasSuffix(name, ".sql") {
			errs = append(errs, fmt.Errorf("%s isn't a .sql file: keep only init SQL in initdb/, since the image runs "+
				"its .sh, .sql.gz, .sql.xz and .sql.zst files too, and %s doesn't hash them", name, fingerprintFile))
		}
	}
	return errors.Join(errs...)
}

// initdbNameProblem returns what's wrong with name, an init SQL file's name,
// or "" for fingerprintFile or a name of initdbName's form.
func initdbNameProblem(name string) string {
	switch {
	case name == fingerprintFile || initdbName.MatchString(name):
		return ""
	case !initdbNumber.MatchString(name):
		return "it doesn't start with a two-digit number under 90 and a hyphen"
	default:
		return "what follows its number isn't one or more lower-case letters a-z, digits and hyphens, then .sql"
	}
}

// sharedNumbers returns an error for each number, the part of a name before
// its first "-", that more than one of names starts with. The image's locale
// ignores "." and "-" where its glob sort first compares names, so two files
// with one number, such as 04-a.sql and 04-ab.sql, can run in another order
// than Go's byte order sorts them, and the stack tests would hash the files
// in an order other than the one they ran in.
func sharedNumbers(names []string) []error {
	byNumber := make(map[string][]string)
	for _, name := range names {
		if number, _, ok := strings.Cut(name, "-"); ok {
			byNumber[number] = append(byNumber[number], name)
		}
	}
	var errs []error
	for _, number := range slices.Sorted(maps.Keys(byNumber)) {
		if same := byNumber[number]; len(same) > 1 {
			errs = append(errs, fmt.Errorf("%s share the number %s: give each init SQL file a number no other file uses",
				strings.Join(same, ", "), number))
		}
	}
	return errs
}

// The image runs the init SQL in name order, and fingerprintFile records the
// hash of every file as it runs, so it must sort last. A file that ran after
// it and failed would leave a partly built database, whose fingerprint the
// stack tests' check would still pass, and which the next start wouldn't
// rebuild, since the image runs this SQL only on an empty volume. Nor may the
// folder hold another file the image runs, which the fingerprint wouldn't
// cover.
func TestFingerprintSQLSortsLast(t *testing.T) {
	if err := checkInitdbNames(os.DirFS("initdb")); err != nil {
		t.Errorf("initdb/: %v", err)
	}
}

func TestCheckInitdbNamesRejectsEachBadName(t *testing.T) {
	tests := []struct{ added, wantInMsg string }{
		{"99-grants.sql", fingerprintFile + " doesn't sort last"},
		{"retention.sql", fingerprintFile + " doesn't sort last"},
		{"04-Grants.sql", "04-Grants.sql: what follows its number isn't"},
		{"90-grants.sql", "90-grants.sql: it doesn't start with a two-digit number under 90"},
		{"03-more.sql", "03-more.sql, 03-scorecard.sql share the number 03"},
		{"seed.sh", "seed.sh isn't a .sql file"},
		{"04-seed.sql.gz", "04-seed.sql.gz isn't a .sql file"},
	}
	for _, tt := range tests {
		t.Run(tt.added, func(t *testing.T) {
			initdb := fstest.MapFS{"01-roles.sql": {}, "02-staging.sql": {}, "03-scorecard.sql": {}, fingerprintFile: {}, tt.added: {}}
			if err := checkInitdbNames(initdb); err == nil || !strings.Contains(err.Error(), tt.wantInMsg) {
				t.Errorf("checkInitdbNames with %s added = %v, want an error containing %q", tt.added, err, tt.wantInMsg)
			}
		})
	}
}
