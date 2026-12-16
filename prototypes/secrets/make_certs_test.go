package secrets

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"maps"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/greenm0nk/telemetry/internal/shelltest"
)

// certsScriptFile is the certificates' maker, in this package's folder.
const certsScriptFile = "make-certs.sh"

// The files make-certs.sh makes for ClickHouse, by path in the volume.
const (
	caKeyFile  = "ca/clickhouse/ca.key"
	caCertFile = "ca/clickhouse/ca.crt"
	serverFile = "clickhouse/tls.pem"
)

// caCopies returns the files that hold a copy of the CA's certificate, in the
// order make-certs.sh makes them.
func caCopies() []string {
	return []string{"clickhouse/ca.crt", emptyCAFile, "collector/clickhouse-ca.crt", "kafka-setup/clickhouse-ca.crt"}
}

// certFiles returns every file make-certs.sh makes or fills, sorted.
func certFiles() []string {
	return slices.Sorted(slices.Values(append(caCopies(), caKeyFile, caCertFile, serverFile)))
}

// day is a day, as the certificates' lives are counted.
const day = 24 * time.Hour

// makeCerts runs make-certs.sh on dir, as the volume, with nothing of the
// test's environment but PATH, and with fakes, the folder of a fake command,
// if it isn't "", and returns what it did.
func makeCerts(t *testing.T, dir, fakes string) shelltest.Result {
	t.Helper()
	return shelltest.Run(t, shelltest.Script{Path: certsScriptFile, Dir: t.TempDir(), Fakes: fakes,
		Env: []string{"PATH=" + os.Getenv("PATH"), "TELEMETRY_SECRETS_DIR=" + filepath.ToSlash(dir)}})
}

// requireCertsMade runs make-certs.sh on dir, failing the test unless it exits
// 0 and prints no private key, and returns what it printed and the files the
// volume then holds.
func requireCertsMade(t *testing.T, dir string) (string, map[string]string) {
	t.Helper()
	run := makeCerts(t, dir, "")
	if run.ExitCode != 0 || run.Stderr != "" {
		t.Fatalf("make-certs.sh exited with status %d, stderr %q; want 0 and nothing", run.ExitCode, run.Stderr)
	}
	if strings.Contains(run.Stdout, "PRIVATE KEY") {
		t.Error("make-certs.sh printed a private key")
	}
	return run.Stdout, volume(t, dir)
}

// newCertsVolume returns a volume that make-secrets.sh, then make-certs.sh,
// have filled, as a first up does, and its files.
func newCertsVolume(t *testing.T) (string, map[string]string) {
	t.Helper()
	dir, _ := newVolume(t)
	_, files := requireCertsMade(t, dir)
	return dir, files
}

// parseCerts returns the certificates in text, a file's PEM, in order.
func parseCerts(t *testing.T, name, text string) []*x509.Certificate {
	t.Helper()
	var certs []*x509.Certificate
	for rest := []byte(text); ; {
		var block *pem.Block
		if block, rest = pem.Decode(rest); block == nil {
			return certs
		}
		if block.Type != "CERTIFICATE" {
			continue
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		certs = append(certs, cert)
	}
}

// parseKey returns the private key text, a file's PEM, starts with.
func parseKey(t *testing.T, name, text string) *ecdsa.PrivateKey {
	t.Helper()
	block, _ := pem.Decode([]byte(text))
	if block == nil || block.Type != "PRIVATE KEY" {
		t.Fatalf("%s doesn't start with a PEM private key", name)
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		t.Fatalf("parse the key in %s: %v", name, err)
	}
	key, ok := parsed.(*ecdsa.PrivateKey)
	if !ok || key.Curve != elliptic.P256() {
		t.Fatalf("the key in %s is a %T, want one on P-256", name, parsed)
	}
	return key
}

// requireLife fails the test unless cert, what name holds, is good now, and
// for days from when it was made, a moment ago.
func requireLife(t *testing.T, name string, cert *x509.Certificate, days int) {
	t.Helper()
	if life := cert.NotAfter.Sub(cert.NotBefore); life != time.Duration(days)*day || time.Since(cert.NotBefore) > time.Hour || time.Now().Before(cert.NotBefore) {
		t.Errorf("%s is good from %v to %v, want %d days from now", name, cert.NotBefore, cert.NotAfter, days)
	}
}

// requireServes fails the test unless files hold a CA and a server's
// certificate that a client trusting the CA alone accepts for each name
// ClickHouse is dialed by, and for no other, with the server's key beside it.
func requireServes(t *testing.T, files map[string]string) {
	t.Helper()
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM([]byte(files[caCertFile]))
	chain := parseCerts(t, serverFile, files[serverFile])
	if len(chain) != 2 || !strings.HasSuffix(files[serverFile], files[caCertFile]) {
		t.Fatalf("%s holds %d certificates, want the server's, then %s's", serverFile, len(chain), caCertFile)
	}
	for name, accepted := range map[string]bool{"clickhouse": true, "localhost": true, "127.0.0.1": true, "grafana": false, "127.0.0.2": false} {
		_, err := chain[0].Verify(x509.VerifyOptions{DNSName: name, Roots: roots})
		if (err == nil) != accepted {
			t.Errorf("the certificate in %s for %s: %v, want it accepted: %t", serverFile, name, err, accepted)
		}
	}
	if key := parseKey(t, serverFile, files[serverFile]); !key.PublicKey.Equal(chain[0].PublicKey) {
		t.Errorf("the key in %s isn't its certificate's", serverFile)
	}
}

// On a volume make-secrets.sh filled, as on a first up and on a volume from
// before there were certificates, make-certs.sh makes a CA for 10 years, and
// a certificate for ClickHouse from it for a year, gives each client the CA's
// certificate, and changes no password. The CA's key is in ca/ alone, and the
// server's in clickhouse/ alone. It prints names and dates.
func TestMakeCertsFillsAVolume(t *testing.T) {
	dir, before := newVolume(t)
	printed, files := requireCertsMade(t, dir)

	want := slices.Sorted(slices.Values(slices.Concat(layout(), []string{caKeyFile, caCertFile, serverFile, "clickhouse/ca.crt", "collector/clickhouse-ca.crt", "kafka-setup/clickhouse-ca.crt"})))
	if got := slices.Sorted(maps.Keys(files)); !slices.Equal(got, want) {
		t.Errorf("the volume holds %q, want %q", got, want)
	}
	requireUnchanged(t, before, files, emptyCAFile)

	cas := parseCerts(t, caCertFile, files[caCertFile])
	if len(cas) != 1 || !cas[0].IsCA || !cas[0].MaxPathLenZero || cas[0].KeyUsage != x509.KeyUsageCertSign {
		t.Fatalf("%s holds %d certificates, want one, a CA's that signs servers' certificates alone", caCertFile, len(cas))
	}
	requireLife(t, caCertFile, cas[0], 3650)
	if !parseKey(t, caKeyFile, files[caKeyFile]).PublicKey.Equal(cas[0].PublicKey) {
		t.Errorf("%s isn't %s's key", caKeyFile, caCertFile)
	}
	requireServes(t, files)
	server := parseCerts(t, serverFile, files[serverFile])[0]
	requireLife(t, serverFile, server, 365)
	if !slices.Equal(server.ExtKeyUsage, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}) || server.IsCA {
		t.Errorf("the certificate in %s is a CA's: %t, for the uses %v; want a server's alone", serverFile, server.IsCA, server.ExtKeyUsage)
	}
	for _, name := range caCopies() {
		if files[name] != files[caCertFile] {
			t.Errorf("%s isn't a copy of %s", name, caCertFile)
		}
	}
	for name, text := range files {
		if strings.Contains(text, "PRIVATE KEY") != (name == caKeyFile || name == serverFile) {
			t.Errorf("%s holds a private key: %t, want one in %s and %s alone", name, strings.Contains(text, "PRIVATE KEY"), caKeyFile, serverFile)
		}
	}

	const date = "Jan _2 15:04:05 2006 GMT"
	lines := []string{"made " + caKeyFile, "made " + caCertFile + ", good until " + cas[0].NotAfter.Format(date), "made " + serverFile + ", for clickhouse localhost 127.0.0.1"}
	for _, name := range caCopies() {
		lines = append(lines, "copied "+caCertFile+" to "+name)
	}
	lines = append(lines, "clickhouse's certificate is good until "+server.NotAfter.Format(date))
	if want := "make-certs: " + strings.Join(lines, "\nmake-certs: ") + "\n"; printed != want {
		t.Errorf("make-certs.sh printed\n%swant\n%s", printed, want)
	}
}

// Run again, as on every later up, make-certs.sh changes nothing and prints
// only how long the certificate is good for. make-secrets.sh, which runs
// before it, keeps the certificates too.
func TestMakeCertsKeepsWhatsFit(t *testing.T) {
	dir, before := newCertsVolume(t)
	requireSucceeded(t, makeSecrets(t, dir, ""))
	printed, after := requireCertsMade(t, dir)
	if !maps.Equal(after, before) {
		t.Errorf("a second run changed %q, want nothing", changedFiles(before, after))
	}
	if strings.Count(printed, "\n") != 1 || !strings.HasPrefix(printed, "make-certs: clickhouse's certificate is good until ") {
		t.Errorf("a second run printed %q, want only how long the certificate is good for", printed)
	}
}

// changedFiles returns the files of before or after that the two don't hold
// alike, sorted.
func changedFiles(before, after map[string]string) []string {
	var changed []string
	for name := range after {
		if was, ok := before[name]; !ok || was != after[name] {
			changed = append(changed, name)
		}
	}
	for name := range before {
		if _, ok := after[name]; !ok {
			changed = append(changed, name)
		}
	}
	slices.Sort(changed)
	return changed
}

// newTestKey returns a new P-256 key and its PEM, as openssl writes one.
func newTestKey(t *testing.T) (*ecdsa.PrivateKey, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("make a key: %v", err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatalf("encode a key: %v", err)
	}
	return key, string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
}

// signed returns the PEM of template's certificate for key, signed by the CA
// whose certificate is parent and whose key is parentKey.
func signed(t *testing.T, template, parent *x509.Certificate, key, parentKey *ecdsa.PrivateKey) string {
	t.Helper()
	der, err := x509.CreateCertificate(rand.Reader, template, parent, key.Public(), parentKey)
	if err != nil {
		t.Fatalf("sign a certificate: %v", err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}

// serverPEM returns a tls.pem that the CA in files signs, good for life from
// now, for the DNS names given and 127.0.0.1.
func serverPEM(t *testing.T, files map[string]string, life time.Duration, names ...string) string {
	t.Helper()
	ca := parseCerts(t, caCertFile, files[caCertFile])[0]
	key, keyPEM := newTestKey(t)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "clickhouse"},
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(life),
		DNSNames: names, IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, BasicConstraintsValid: true,
	}
	return keyPEM + signed(t, template, ca, key, parseKey(t, caKeyFile, files[caKeyFile])) + files[caCertFile]
}

// agedCA returns the certificate of files' CA as if it had only life left:
// its own name and key, signed again.
func agedCA(t *testing.T, files map[string]string, life time.Duration) string {
	t.Helper()
	template := *parseCerts(t, caCertFile, files[caCertFile])[0]
	template.NotAfter = time.Now().Add(life)
	key := parseKey(t, caKeyFile, files[caKeyFile])
	return signed(t, &template, &template, key, key)
}

// make-certs.sh replaces what's missing or unfit, and what depends on it, and
// nothing else: a server's certificate with 30 days or less left, under the
// same CA, since its clients trust that one; one that isn't for the names
// listed, is another CA's or another key's, or can't be read; a CA's
// certificate that wouldn't outlast a new server's, under the same key; the
// CA's key, when it's gone; and a client's copy that's missing or differs.
// What it then leaves works, and the files it left alone are as they were.
func TestMakeCertsReplacesOnlyWhatsUnfit(t *testing.T) {
	dir, fit := newCertsVolume(t)
	_, other := newCertsVolume(t)
	names := []string{"clickhouse", "localhost"}
	_, otherKey := newTestKey(t)
	// Every tls.pem and copy holds the CA's certificate, so a new one is in
	// all of them.
	withCA := append([]string{serverFile}, caCopies()...)
	for _, tt := range []struct {
		desc string
		// spoilt is what each file it names holds before the run, "" for none.
		spoilt map[string]string
		want   []string
	}{
		{"29 days left", map[string]string{serverFile: serverPEM(t, fit, 29*day, names...)}, []string{serverFile}},
		{"31 days left", map[string]string{serverFile: serverPEM(t, fit, 31*day, names...)}, nil},
		{"a name missing", map[string]string{serverFile: serverPEM(t, fit, 365*day, "clickhouse")}, []string{serverFile}},
		{"a name too many", map[string]string{serverFile: serverPEM(t, fit, 365*day, "clickhouse", "localhost", "grafana")}, []string{serverFile}},
		{"a name too many, in front", map[string]string{serverFile: serverPEM(t, fit, 365*day, "grafana", "clickhouse", "localhost")}, []string{serverFile}},
		{"another CA's certificate", map[string]string{serverFile: other[serverFile]}, []string{serverFile}},
		{"another CA's certificate, with this one's after it", map[string]string{serverFile: strings.TrimSuffix(other[serverFile], other[caCertFile]) + fit[caCertFile]}, []string{serverFile}},
		{"another key", map[string]string{serverFile: otherKey + fit[serverFile][strings.Index(fit[serverFile], "-----BEGIN CERTIFICATE"):]}, []string{serverFile}},
		{"a server's file cut short", map[string]string{serverFile: fit[serverFile][:len(fit[serverFile])/2]}, []string{serverFile}},
		{"no server's file", map[string]string{serverFile: ""}, []string{serverFile}},
		{"a CA with 364 days left", map[string]string{caCertFile: agedCA(t, fit, 364*day)}, append([]string{caCertFile}, withCA...)},
		{"a CA with 366 days left", map[string]string{caCertFile: agedCA(t, fit, 366*day)}, withCA},
		{"another CA's certificate in place of the CA's", map[string]string{caCertFile: other[caCertFile]}, append([]string{caCertFile}, withCA...)},
		{"a CA's certificate cut short", map[string]string{caCertFile: fit[caCertFile][:100]}, append([]string{caCertFile}, withCA...)},
		{"no CA's key", map[string]string{caKeyFile: ""}, append([]string{caKeyFile, caCertFile}, withCA...)},
		{"a CA's key cut short", map[string]string{caKeyFile: fit[caKeyFile][:60]}, append([]string{caKeyFile, caCertFile}, withCA...)},
		{"one client's copy missing and one another CA's", map[string]string{"collector/clickhouse-ca.crt": "", "kafka-setup/clickhouse-ca.crt": other[caCertFile]},
			[]string{"collector/clickhouse-ca.crt", "kafka-setup/clickhouse-ca.crt"}},
	} {
		t.Run(tt.desc, func(t *testing.T) {
			before := maps.Clone(fit)
			maps.Copy(before, tt.spoilt)
			writeCerts(t, dir, before)
			_, after := requireCertsMade(t, dir)
			if got, want := changedFiles(before, after), slices.Sorted(slices.Values(tt.want)); !slices.Equal(got, want) {
				t.Errorf("make-certs.sh changed %q, want %q", got, want)
			}
			requireServes(t, after)
			for _, name := range caCopies() {
				if after[name] != after[caCertFile] {
					t.Errorf("%s isn't a copy of %s", name, caCertFile)
				}
			}
		})
	}
}

// writeCerts writes each of certFiles as files holds it into dir, a volume,
// or removes it where files holds "".
func writeCerts(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for _, name := range certFiles() {
		path := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.RemoveAll(path); err != nil {
			t.Fatalf("remove %s: %v", name, err)
		}
		if files[name] == "" {
			continue
		}
		if err := os.WriteFile(path, []byte(files[name]), 0o600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
}

// fakeOpenSSL returns a fake openssl that runs the real one, but prints a
// message and fails when its first argument is command.
func fakeOpenSSL(command string) string {
	return "#!/bin/sh\nif [ \"$1\" = " + command + " ]; then printf 'no luck\\n' >&2; exit 1; fi\n" +
		"PATH=${PATH#*:} exec openssl \"$@\"\n"
}

// When a step fails, make-certs.sh exits non-zero, naming the step, with what
// openssl said, so ClickHouse and its clients, which wait for it, don't
// start; and it leaves no half-made file behind.
func TestMakeCertsNamesTheStepThatFailed(t *testing.T) {
	for _, tt := range []struct{ command, want string }{
		{"genpkey", "couldn't make the key of " + caKeyFile + ": no luck"},
		{"req", "couldn't make " + caCertFile + ": no luck"},
		{"verify", "the new " + serverFile + " fails its own check"},
	} {
		t.Run(tt.command, func(t *testing.T) {
			dir, _ := newVolume(t)
			run := makeCerts(t, dir, fakeFolder(t, "openssl", fakeOpenSSL(tt.command)))
			if run.ExitCode != 1 || run.Stderr != "make-certs: "+tt.want+"\n" {
				t.Errorf("exit status %d, stderr %q; want 1 and %q", run.ExitCode, run.Stderr, tt.want)
			}
			for name := range volume(t, dir) {
				if strings.Contains(name, "/.") || name == serverFile {
					t.Errorf("the failed run left %s, want no file it didn't finish", name)
				}
			}
		})
	}
}

// A renewal that fails, as it makes the new key or as it checks the new
// certificate, changes nothing: the old certificate, still good for 29 days,
// stays in place whole, so ClickHouse goes on serving it.
func TestAFailedRenewalKeepsTheOldCertificate(t *testing.T) {
	dir, before := newCertsVolume(t)
	before[serverFile] = serverPEM(t, before, 29*day, "clickhouse", "localhost")
	for _, command := range []string{"genpkey", "verify"} {
		t.Run(command, func(t *testing.T) {
			writeCerts(t, dir, before)
			run := makeCerts(t, dir, fakeFolder(t, "openssl", fakeOpenSSL(command)))
			if run.ExitCode != 1 {
				t.Errorf("exit status %d, stderr %q; want 1", run.ExitCode, run.Stderr)
			}
			if changed := changedFiles(before, volume(t, dir)); len(changed) != 0 {
				t.Errorf("the failed renewal changed %q, want nothing", changed)
			}
		})
	}
}

// make-secrets.sh's reset deletes the CA, its key and every copy with the
// passwords, so the next up makes a new CA and a new certificate.
func TestResetDeletesTheCA(t *testing.T) {
	dir, before := newCertsVolume(t)
	requireSucceeded(t, makeSecrets(t, dir, "", "reset"))
	requireOnlySettings(t, dir)
	requireSucceeded(t, makeSecrets(t, dir, ""))
	_, after := requireCertsMade(t, dir)
	requireServes(t, after)
	for _, name := range certFiles() {
		if after[name] == before[name] {
			t.Errorf("%s is the same after a reset and a new run, want it made again", name)
		}
	}
}
