//go:build chtest

package clickhouse

import (
	"cmp"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"

	"github.com/greenm0nk/telemetry/prototypes/grafana/grafanatest"
	"github.com/greenm0nk/telemetry/prototypes/paneltime"
	"github.com/greenm0nk/telemetry/prototypes/secrets"
	"github.com/greenm0nk/telemetry/prototypes/secrets/secretstest"
)

const (
	// tlsPort is the one port ClickHouse listens on beyond its loopback, and
	// grafanaPort Grafana's, each in its container.
	tlsPort     = 9440
	grafanaPort = 3000
	// handshakeWithin bounds one connection's dial and TLS handshake.
	handshakeWithin = 10 * time.Second
	// servesWithin bounds the wait for a throwaway ClickHouse to start, or to
	// serve a new certificate; healthyWithin, for a throwaway Grafana to be
	// healthy; takenWithin, for Grafana to take a CA that came late; and
	// loggedWithin, for a container to log what a query caused, or to stop.
	servesWithin  = 2 * time.Minute
	healthyWithin = 3 * time.Minute
	takenWithin   = 2 * time.Minute
	loggedWithin  = 30 * time.Second
	// pollEvery is how long each of those waits between looks.
	pollEvery = time.Second
)

// await calls missing every pollEvery until it returns "", or fails the test
// after within with what it last returned.
func await(t *testing.T, within time.Duration, missing func() string) {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		problem := missing()
		if problem == "" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s after %v", problem, within)
		}
		time.Sleep(pollEvery)
	}
}

// pingAs returns what the environment's ClickHouse answers a ping by a user
// it doesn't have, over a connection with config's TLS, or without TLS if
// config is nil. Neither the name nor the password is real, since one of them
// may go out in clear.
func pingAs(t *testing.T, config *tls.Config) error {
	t.Helper()
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{cmp.Or(os.Getenv(envAddr), defaultAddr)},
		Auth: clickhouse.Auth{Username: "chtest_nobody", Password: "not-a-password"},
		TLS:  config,
	})
	if err != nil {
		t.Fatalf("make a connection: %v", err)
	}
	defer func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close the connection: %v", err)
		}
	}()
	return conn.Ping(t.Context())
}

// The port ClickHouse publishes reads nothing sent without TLS: a client of
// the native protocol in clear gets no answer of the server's, where the same
// client in TLS gets one, the refusal of its sign-in.
func TestThePublishedPortRefusesAClientWithoutTLS(t *testing.T) {
	err := pingAs(t, secretstest.ClickHouseTLS(t, newFetcher()))
	if _, answered := errors.AsType[*clickhouse.Exception](err); !answered {
		t.Fatalf("a ping in TLS by a user ClickHouse doesn't have: %v, want the server's refusal", err)
	}
	err = pingAs(t, nil)
	if _, answered := errors.AsType[*clickhouse.Exception](err); err == nil || answered {
		t.Errorf("a ping without TLS: %v, want no answer of the server's", err)
	}
}

// handshake returns the certificate that the server at addr serves, once a
// TLS handshake with config's settings has checked it, or why that failed.
func handshake(t *testing.T, addr string, config *tls.Config) (*x509.Certificate, error) {
	t.Helper()
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: handshakeWithin}, "tcp", addr, config)
	if err != nil {
		return nil, err
	}
	served := conn.ConnectionState().PeerCertificates[0]
	if err := conn.Close(); err != nil {
		t.Errorf("close the connection: %v", err)
	}
	return served, nil
}

// handshakeUpTo returns how a TLS handshake with the environment's ClickHouse
// ends, for a client that trusts the stack's CA and offers TLS 1.0 up to
// version.
func handshakeUpTo(t *testing.T, version uint16) error {
	t.Helper()
	config := secretstest.ClickHouseTLS(t, newFetcher())
	config.MinVersion, config.MaxVersion = tls.VersionTLS10, version
	_, err := handshake(t, cmp.Or(os.Getenv(envAddr), defaultAddr), config)
	return err
}

// ClickHouse takes TLS 1.2, and refuses a client that offers no later version
// than 1.1 itself, with an alert, which Go names a remote error: an error of
// the client's own, or of the network, would say nothing of ClickHouse.
func TestThePublishedPortRefusesTLSBefore12(t *testing.T) {
	if err := handshakeUpTo(t, tls.VersionTLS12); err != nil {
		t.Fatalf("a handshake in TLS 1.2: %v, want one that succeeds", err)
	}
	err := handshakeUpTo(t, tls.VersionTLS11)
	if refusal, ok := errors.AsType[*net.OpError](err); !ok || refusal.Op != "remote error" {
		t.Errorf("a handshake in TLS 1.1 at most: %v, want the server's alert", err)
	}
}

// 9440, the port in TLS, is the only one ClickHouse listens on at an address
// another container can reach, as the kernel's table of its sockets shows.
func TestClickHouseListensInTLSAlone(t *testing.T) {
	const sockets = "cat /proc/net/tcp; if [ -e /proc/net/tcp6 ]; then cat /proc/net/tcp6; fi"
	table := secretstest.RunDocker(t, secretstest.ComposeArgs(t, newFetcher(), "--profile", "clickhouse", "exec", "-T", "clickhouse", "sh", "-c", sockets)...)
	if got, want := openPorts(t, string(table)), []int{tlsPort}; !slices.Equal(got, want) {
		t.Errorf("ClickHouse listens on the ports %v beyond its loopback, want %v", got, want)
	}
}

// inspect returns what docker inspect prints of the container name in format.
func inspect(t *testing.T, name, format string) string {
	t.Helper()
	return strings.TrimSpace(string(secretstest.RunDocker(t, "inspect", "--format", format, name)))
}

// startedAt is inspect's format for when a container last started.
const startedAt = "{{.State.StartedAt}}"

// requireNotRestarted fails the test unless the container name last started
// at started, an earlier startedAt of it.
func requireNotRestarted(t *testing.T, name, started string) {
	t.Helper()
	if now := inspect(t, name, startedAt); now != started {
		t.Errorf("the container %s started at %s, then again at %s, want it never restarted", name, started, now)
	}
}

// throwawayClickHouse starts a ClickHouse of the test's own, on the image
// compose.yaml pins, with the repository's configs of its ports and its TLS,
// and volume's folder for ClickHouse, a throwaway one, as its secrets. Its
// data is in a volume of its own, never the stack's, as docker compose run
// would have it: two servers on one data folder would damage it.
func throwawayClickHouse(t *testing.T, volume string) secretstest.Container {
	t.Helper()
	own := filepath.Join(volume, "clickhouse")
	if err := os.Chmod(own, 0o755); err != nil { //nolint:gosec // G302: the container's clickhouse user reads the throwaway folder, as it does its folder of the volume.
		t.Fatalf("open ClickHouse's folder to the container: %v", err)
	}
	configs, err := filepath.Abs("config.d")
	if err != nil {
		t.Fatalf("find config.d: %v", err)
	}
	const target = "/etc/clickhouse-server/config.d/"
	return secretstest.StartContainer(t, "clickhouse", tlsPort,
		"--env", "CLICKHOUSE_USER=admin", "--env", "CLICKHOUSE_PASSWORD_FILE=/run/secrets/admin",
		"--volume", own+":/run/secrets:ro",
		"--volume", filepath.Join(configs, "listen.xml")+":"+target+"docker_related_config.xml:ro",
		"--volume", filepath.Join(configs, "tls.xml")+":"+target+"tls.xml:ro",
		firstMatch(t, `image:\s*(clickhouse/clickhouse-server:\S+)`, prototypesFile(t, "compose.yaml"), "ClickHouse image in compose.yaml"))
}

// ClickHouse serves a renewed certificate without a restart: once
// make-certs.sh has made its missing certificate again, as it renews one
// that's near its end, a client that trusts the same CA as before soon gets
// the new one, from the same run of the server.
func TestClickHouseServesARenewedCertificateWithoutARestart(t *testing.T) {
	const maker = "../secrets/make-certs.sh"
	volume := secretstest.MakeVolume(t, "../secrets/make-secrets.sh", maker)
	ca, err := os.ReadFile(filepath.Join(volume, "clickhouse", "ca.crt")) //nolint:gosec // G304: a file in the test's own temporary folder.
	if err != nil {
		t.Fatalf("read the throwaway CA's certificate: %v", err)
	}
	config := secretstest.TrustTLS(t, string(ca))
	server := throwawayClickHouse(t, volume)
	addr := net.JoinHostPort("127.0.0.1", server.Port)
	var first *x509.Certificate
	await(t, servesWithin, func() string {
		if first, err = handshake(t, addr, config); err != nil {
			return fmt.Sprintf("the throwaway ClickHouse doesn't serve: %v", err)
		}
		return ""
	})
	started := inspect(t, server.Name, startedAt)

	if err := os.Remove(filepath.Join(volume, "clickhouse", "tls.pem")); err != nil {
		t.Fatalf("remove the certificate: %v", err)
	}
	secretstest.FillVolume(t, volume, maker)
	await(t, servesWithin, func() string {
		served, err := handshake(t, addr, config)
		if err != nil {
			return fmt.Sprintf("the throwaway ClickHouse doesn't serve with a new certificate in its folder: %v", err)
		}
		if served.SerialNumber.Cmp(first.SerialNumber) == 0 {
			return "the throwaway ClickHouse serves the old certificate"
		}
		return ""
	})
	requireNotRestarted(t, server.Name, started)
}

// throwawayGrafana returns a client, signed in as viewer, of a throwaway
// Grafana that trusts the CA whose certificate is ca, or, if that's "", whose
// file for it is empty, and its container. Its database is its own, in the
// container, and it loads the plugins the stack's Grafana installed, from the
// volume they share, and installs none.
func throwawayGrafana(t *testing.T, ca string) (*paneltime.Grafana, secretstest.Container) {
	t.Helper()
	container := secretstest.StartClient(t, newFetcher(), secretstest.Client{Service: "grafana", CA: ca, Port: grafanaPort,
		Env: []string{"GF_PATHS_DATA=/tmp", "GF_PLUGINS_PREINSTALL_DISABLED=true"}})
	await(t, healthyWithin, func() string {
		if health := inspect(t, container.Name, "{{.State.Health.Status}}"); health != "healthy" {
			return "the throwaway Grafana is " + health
		}
		return ""
	})
	return grafanatest.SignIn(t, "http://localhost:"+container.Port, grafanatest.Viewer, fetchSecret(t, secrets.GrafanaViewer)), container
}

// datasourceQuery is a query through the provisioned datasource uid: panel,
// the first of a dashboard that reads it, over timeRange.
type datasourceQuery struct {
	uid       string
	panel     paneltime.Panel
	timeRange paneltime.TimeRange
}

// run sends q through grafana, and returns its error.
func (q datasourceQuery) run(t *testing.T, grafana *paneltime.Grafana) error {
	t.Helper()
	_, _, err := grafana.Query(t.Context(), q.panel, q.timeRange)
	return err
}

// scorecardQuery returns a query through the ClickHouse prototype's
// datasource.
func scorecardQuery(t *testing.T) datasourceQuery {
	t.Helper()
	return datasourceQuery{provisionedUID(t, datasourceFile), firstPanel(t, dashboardFile), grafanatest.LinkedRange(t, readDashboard(t).Links)}
}

// collectorQuery returns a query through the Collector example's datasource.
func collectorQuery(t *testing.T) datasourceQuery {
	t.Helper()
	now := time.Now()
	span := grafanatest.OpeningSpan(t, []byte(prototypesFile(t, collectorDashboardFile)))
	return datasourceQuery{provisionedUID(t, collectorDatasourceFile), firstPanel(t, collectorDashboardFile), paneltime.TimeRange{From: now.Add(-span), To: now}}
}

// firstPanel returns the first panel with a query of file, a dashboard under
// prototypes/.
func firstPanel(t *testing.T, file string) paneltime.Panel {
	t.Helper()
	panels, err := paneltime.ParseDashboard([]byte(prototypesFile(t, file)))
	if err != nil || len(panels) == 0 {
		t.Fatalf("read %s: %d panels, %v", file, len(panels), err)
	}
	return panels[0]
}

// Grafana queries only a ClickHouse whose certificate its CA signed, through
// each of its two datasources: a throwaway Grafana with the stack's own CA
// answers a panel of each, and one with another CA's certificate in its place
// refuses both, for the certificate.
func TestGrafanaRefusesAClickHouseOfAnotherCA(t *testing.T) {
	scorecard, collector := scorecardQuery(t), collectorQuery(t)
	t.Run("the stack's CA", func(t *testing.T) {
		grafana, _ := throwawayGrafana(t, fetchSecret(t, secrets.ClickHouseCA))
		for _, q := range []datasourceQuery{scorecard, collector} {
			if err := q.run(t, grafana); err != nil {
				t.Errorf("datasource %s through a Grafana that trusts the stack's CA: %v", q.uid, err)
			}
		}
	})
	t.Run("another CA", func(t *testing.T) {
		grafana, container := throwawayGrafana(t, secretstest.NewCA(t).PEM)
		requireCertificateRefused(t, grafana, container.Name, scorecard, collector.uid)
		requireCertificateRefused(t, grafana, container.Name, collector, scorecard.uid)
	})
}

// requireCertificateRefused fails the test unless q fails through grafana,
// whose container is name, with an error that names a certificate, or a line
// in the container's log since that does, and isn't of the datasource other.
// It never prints the log, which may hold a secret.
func requireCertificateRefused(t *testing.T, grafana *paneltime.Grafana, name string, q datasourceQuery, other string) {
	t.Helper()
	logged := settledLog(t, name)
	err := q.run(t, grafana)
	if err == nil {
		t.Errorf("datasource %s answered through a Grafana that trusts another CA, want its query refused", q.uid)
		return
	}
	if strings.Contains(strings.ToLower(err.Error()), "certificate") {
		return
	}
	await(t, loggedWithin, func() string {
		if refusalLogged(containerLog(t, name)[logged:], other) {
			return ""
		}
		return fmt.Sprintf("datasource %s: neither its query's error, %v, nor Grafana's log since names a certificate", q.uid, err)
	})
}

// containerLog returns what the container name has logged.
func containerLog(t *testing.T, name string) string {
	t.Helper()
	return string(secretstest.RunDocker(t, "logs", name))
}

// settledLog waits until the container name has logged nothing for pollEvery,
// so what an earlier query logs late isn't taken for a later one's, and
// returns how long its log is.
func settledLog(t *testing.T, name string) int {
	t.Helper()
	length := -1
	await(t, loggedWithin, func() string {
		before := length
		length = len(containerLog(t, name))
		if length != before {
			return "the container " + name + " still logs"
		}
		return ""
	})
	return length
}

// A Grafana that started with an empty file for the CA, as under a profile
// with no ClickHouse, answers no panel of ClickHouse's, and once the file is
// filled, answers, without a restart.
func TestGrafanaTakesACAThatComesAfterItStarts(t *testing.T) {
	ca, q := fetchSecret(t, secrets.ClickHouseCA), scorecardQuery(t)
	grafana, container := throwawayGrafana(t, "")
	started := inspect(t, container.Name, startedAt)
	if err := q.run(t, grafana); err == nil {
		t.Fatalf("datasource %s answered through a Grafana with no CA, want its query refused", q.uid)
	}
	// Written in place: a file renamed over this one wouldn't reach the
	// container.
	if err := os.WriteFile(container.CAFile, []byte(ca), 0o600); err != nil {
		t.Fatalf("fill the CA's file: %v", err)
	}
	await(t, takenWithin, func() string {
		if err := q.run(t, grafana); err != nil {
			return fmt.Sprintf("Grafana doesn't answer with the CA's file filled: %v", err)
		}
		return ""
	})
	requireNotRestarted(t, container.Name, started)
}
