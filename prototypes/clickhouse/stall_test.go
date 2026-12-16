package clickhouse

import (
	"net"
	"strings"
	"testing"
	"time"

	"github.com/greenm0nk/telemetry/prototypes/secrets/secretstest"
)

// silentServer listens on the loopback address and accepts connections, but
// never answers on them, as a ClickHouse that hangs would. It returns the
// address, and stops when the test ends.
func silentServer(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		var held []net.Conn
		defer func() {
			for _, c := range held {
				if err := c.Close(); err != nil {
					t.Errorf("close a held connection: %v", err)
				}
			}
		}()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			held = append(held, c)
		}
	}()
	t.Cleanup(func() {
		if err := ln.Close(); err != nil {
			t.Errorf("close the listener: %v", err)
		}
		<-done
	})
	return ln.Addr().String()
}

// Against a server that accepts the connection and never answers, the real
// driver gives up within the write timeout's bound: the connect succeeds, and
// the TLS handshake waits only the dial timeout, half the write timeout. The
// error is a timeout by the service's rule, and names no address.
func TestOpenGivesUpOnAServerThatNeverAnswers(t *testing.T) {
	addr := silentServer(t)
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("split %s: %v", addr, err)
	}
	env := map[string]string{envAddr: addr, envPassword: "p", envCACert: secretstest.NewCA(t).PEM, envTimeout: "400ms"}
	start := time.Now()
	sink, err := Open(t.Context(), fakeEnv(env))
	elapsed := time.Since(start)
	if sink != nil {
		if err := sink.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}
	if err == nil || !strings.HasPrefix(err.Error(), "check ClickHouse:") {
		t.Errorf("Open against a silent server = %v, want an error starting %q", err, "check ClickHouse:")
	}
	// The handshake's deadline, the dial timeout, passes before check's
	// context ends, so this is the real driver's own timeout as describeFailure
	// keeps it. Were check's context to end first, its cause is a timeout too.
	if !isTimeout(err) {
		t.Errorf("Open against a silent server = %v, want a timeout", err)
	}
	if elapsed >= 2*time.Second {
		t.Errorf("Open took %v, want under 2s with a 400ms write timeout", elapsed)
	}
	requireNoSecrets(t, err, host, port)
}
