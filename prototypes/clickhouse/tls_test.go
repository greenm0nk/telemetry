package clickhouse

import (
	"crypto/tls"
	"fmt"
	"net"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/greenm0nk/telemetry/prototypes/secrets/secretstest"
)

// takeFirst listens on the loopback address, hands the first connection to
// take, as a ClickHouse would get it, then hangs up. It returns its address,
// and a function that waits for that and returns what take did, "" if no
// connection came. The test's end waits for it too.
func takeFirst(t *testing.T, take func(net.Conn) string) (addr string, taken func() string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	got := make(chan string, 1)
	go func() {
		defer close(got)
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		read := take(conn)
		if err := conn.Close(); err != nil {
			t.Errorf("close the connection: %v", err)
		}
		got <- read
	}()
	taken = sync.OnceValue(func() string {
		// So Accept can't wait on for a client that never dialed.
		if err := ln.Close(); err != nil {
			t.Errorf("close the listener: %v", err)
		}
		return <-got
	})
	t.Cleanup(func() { taken() })
	return ln.Addr().String(), taken
}

// readOnce returns what one read of conn gives, "" if it fails, as it does
// once a client has refused the certificate.
func readOnce(t *testing.T, conn net.Conn) string {
	t.Helper()
	buf := make([]byte, 4096)
	n, err := conn.Read(buf)
	if err != nil {
		t.Logf("the server's read: %v", err)
	}
	return string(buf[:n])
}

// The sink sends a ClickHouse nothing, its password above all, until the
// certificate has passed its check: one from the CA it trusts, for the host it
// dialed, and not expired. Any other gets an error that says what's wrong and
// what to do, and names no address. clickhouse-go sends the password in its
// first bytes, so a server that gets any has got it.
func TestSinkSendsItsPasswordOnlyToTheClickHouseItTrusts(t *testing.T) {
	const password = "pw-0000000000"
	ours, other := secretstest.NewCA(t), secretstest.NewCA(t)
	later := time.Now().Add(time.Hour)
	for _, tt := range []struct {
		desc string
		cert tls.Certificate
		// want is the start of what Open says after its ping failed, or "" for
		// a certificate it takes.
		want string
	}{
		{"its own CA's", ours.ServerCertificate(t, later, "127.0.0.1"), ""},
		{"another CA's", other.ServerCertificate(t, later, "127.0.0.1"), "ClickHouse's certificate isn't from the CA this command trusts: start it again"},
		{"for another host", ours.ServerCertificate(t, later, "localhost", "127.0.0.2"), "ClickHouse's certificate isn't for the host " + envAddr + " names"},
		{"expired", ours.ServerCertificate(t, time.Now().Add(-time.Minute), "127.0.0.1"), "ClickHouse's certificate has expired, or isn't good yet: run the profile's up again"},
	} {
		t.Run(tt.desc, func(t *testing.T) {
			addr, taken := takeFirst(t, func(conn net.Conn) string {
				return readOnce(t, tls.Server(conn, &tls.Config{Certificates: []tls.Certificate{tt.cert}, MinVersion: tls.VersionTLS12}))
			})
			err := openRefused(t, addr, ours.PEM, password)
			got := taken()
			if tt.want == "" {
				if !strings.Contains(got, password) {
					t.Errorf("the server got %d bytes without the password, Open = %v; want the driver's sign-in", len(got), err)
				}
				return
			}
			if got != "" {
				t.Errorf("the server got %d bytes, the password among them: %t; want none", len(got), strings.Contains(got, password))
			}
			if !strings.HasPrefix(err.Error(), "check ClickHouse: ping: "+tt.want) {
				t.Errorf("Open = %v, want an error starting %q", err, tt.want)
			}
		})
	}
}

// A server that answers in plain text, as ClickHouse's port without TLS does,
// gets no password, and an error of its own.
func TestSinkSendsNoPasswordWithoutTLS(t *testing.T) {
	const password = "pw-0000000000"
	addr, taken := takeFirst(t, func(conn net.Conn) string {
		got := readOnce(t, conn)
		// 2 starts a server exception in ClickHouse's native protocol.
		if _, err := conn.Write([]byte("\x02 not a TLS record")); err != nil {
			t.Errorf("answer in plain text: %v", err)
		}
		return got
	})
	err := openRefused(t, addr, secretstest.NewCA(t).PEM, password)
	if got := taken(); got == "" || strings.Contains(got, password) {
		t.Errorf("the server got %d bytes, the password among them: %t; want the start of a TLS handshake alone", len(got), strings.Contains(got, password))
	}
	if want := "check ClickHouse: ping: the server doesn't speak TLS: " + envAddr; !strings.HasPrefix(err.Error(), want) {
		t.Errorf("Open = %v, want an error starting %q", err, want)
	}
}

// openPorts returns the TCP ports that table, Linux's /proc/net/tcp,
// /proc/net/tcp6 or one after the other, shows a socket listening on at any
// address but the loopback, sorted: those another container can reach.
func openPorts(t *testing.T, table string) []int {
	t.Helper()
	const listening = "0A"
	var ports []int
	for line := range strings.Lines(table) {
		fields := strings.Fields(line)
		if len(fields) < 4 || fields[3] != listening {
			continue
		}
		address, port, _ := strings.Cut(fields[1], ":")
		if onLoopback(address) {
			continue
		}
		n, err := strconv.ParseInt(port, 16, 32)
		if err != nil {
			t.Fatalf("read the port of %q: %v", line, err)
		}
		ports = append(ports, int(n))
	}
	slices.Sort(ports)
	return slices.Compact(ports)
}

// onLoopback reports whether address, as openPorts' tables write one, is a
// loopback address: hex in groups of 4 bytes, each group's bytes reversed, so
// an IPv4 one, alone or mapped into IPv6, ends with its first byte, 7F.
func onLoopback(address string) bool {
	const v6Loopback, v4Mapped = "00000000000000000000000001000000", "0000000000000000FFFF0000"
	v4 := strings.TrimPrefix(address, v4Mapped)
	return address == v6Loopback || len(v4) == 8 && strings.HasSuffix(v4, "7F")
}

// A socket table's open ports are those listened on at every address or at
// the container's own, over IPv4 or IPv6, each once; not those on a loopback
// address, Docker's DNS's among them, nor a connection's.
func TestOpenPortsLeavesOutTheLoopback(t *testing.T) {
	const table = `  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode
   0: 0100007F:1FBB 00000000:0000 0A 00000000:00000000 00:00000000 00000000   101        0 1 1
   1: 0B00007F:A0D1 00000000:0000 0A 00000000:00000000 00:00000000 00000000     0        0 2 1
   2: 00000000:24E0 00000000:0000 0A 00000000:00000000 00:00000000 00000000   101        0 3 1
   3: 020012AC:2328 00000000:0000 0A 00000000:00000000 00:00000000 00000000   101        0 4 1
   4: 020012AC:24E0 030012AC:C350 01 00000000:00000000 00:00000000 00000000   101        0 5 1
  sl  local_address                         remote_address                        st tx_queue rx_queue
   0: 00000000000000000000000001000000:1FBB 00000000000000000000000000000000:0000 0A 00000000:00000000
   1: 0000000000000000FFFF00000100007F:1FBC 00000000000000000000000000000000:0000 0A 00000000:00000000
   2: 00000000000000000000000000000000:24E0 00000000000000000000000000000000:0000 0A 00000000:00000000
   3: 00000000000000000000000000000000:0CEA 00000000000000000000000000000000:0000 0A 00000000:00000000
`
	if got, want := openPorts(t, table), []int{3306, 9000, 9440}; !slices.Equal(got, want) {
		t.Errorf("the open ports are %v, want %v", got, want)
	}
}

// refusalLogged reports whether log, what Grafana logged since one ClickHouse
// datasource's query began, names a certificate on a line that doesn't say
// it's of the other, whose uid is other and whose own query may log late. It
// matches the whole uid, since one uid is part of the other, and of the
// plugin's name, which every line may hold.
func refusalLogged(log, other string) bool {
	ofOther := regexp.MustCompile(`(?i)uid="?` + regexp.QuoteMeta(other) + `"?(?:\s|$)`)
	for line := range strings.Lines(log) {
		if strings.Contains(strings.ToLower(line), "certificate") && !ofOther.MatchString(line) {
			return true
		}
	}
	return false
}

// A datasource's refusal is a line of its own, or one that names neither
// datasource, never the other's, whichever of the two uids holds the other.
func TestRefusalLoggedTellsTheDatasourcesApart(t *testing.T) {
	const scorecard, collector = "clickhouse", "collector-clickhouse"
	const refused = "logger=plugin.grafana-clickhouse-datasource level=error dsUID=%s error=\"x509: certificate signed by unknown authority\"\n"
	for _, tt := range []struct {
		desc, log, other string
		want             bool
	}{
		{"the Collector's own", fmt.Sprintf(refused, collector), scorecard, true},
		{"the scorecard's own", fmt.Sprintf(refused, scorecard), collector, true},
		{"the scorecard's alone", fmt.Sprintf(refused, scorecard), scorecard, false},
		{"the Collector's alone", fmt.Sprintf(refused, collector), collector, false},
		{"the other's, quoted", fmt.Sprintf(refused, `"`+collector+`"`), collector, false},
		{"the other's, then its own", fmt.Sprintf(refused+refused, scorecard, collector), scorecard, true},
		{"no datasource named", "level=error error=\"Certificate refused\"\n", scorecard, true},
		{"no certificate named", "level=error dsUID=" + collector + " error=\"connection refused\"\n", scorecard, false},
		{"nothing logged", "", scorecard, false},
	} {
		if got := refusalLogged(tt.log, tt.other); got != tt.want {
			t.Errorf("%s: refusalLogged = %t, want %t", tt.desc, got, tt.want)
		}
	}
}

// openRefused opens the sink on addr, trusting the CA whose certificate is ca,
// and returns its error, failing the test if it opens, or if the error holds
// the address or password.
func openRefused(t *testing.T, addr, ca, password string) error {
	t.Helper()
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("split %s: %v", addr, err)
	}
	sink, err := Open(t.Context(), fakeEnv(map[string]string{envAddr: addr, envPassword: password, envCACert: ca}))
	if err == nil {
		t.Fatalf("Open succeeded on a server that isn't ClickHouse, closed with %v", sink.Close())
	}
	// The certificate's error names the two hosts the local one is for.
	named := strings.ReplaceAll(err.Error(), "the local one is for 127.0.0.1 and localhost", "")
	if strings.Contains(named, host) || strings.Contains(named, port) || strings.Contains(named, password) {
		t.Error("Open's error holds the address or the password")
	}
	return err
}
