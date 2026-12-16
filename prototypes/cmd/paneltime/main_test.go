package main

import (
	"errors"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"testing"

	"github.com/greenm0nk/telemetry/prototypes/paneltime"
)

// composeFile is the prototypes' Compose file, from this package's directory.
const composeFile = "../../compose.yaml"

// The default Grafana passes NewGrafana's loopback check, and names the host
// compose.yaml's Grafana enforces as its domain, so the command reaches it
// without the redirect it refuses to follow.
func TestDefaultGrafanaIsTheEnforcedDomain(t *testing.T) {
	if _, err := paneltime.NewGrafana(newClient(), defaultGrafana, viewerUser, "x"); err != nil {
		t.Errorf("NewGrafana(%q) = %v, want it accepted", defaultGrafana, err)
	}
	compose, err := os.ReadFile(composeFile)
	if err != nil {
		t.Fatalf("read %s: %v", composeFile, err)
	}
	domain := regexp.MustCompile(`(?m)^\s+GF_SERVER_DOMAIN:\s*(\S+)\s*$`).FindSubmatch(compose)
	if domain == nil {
		t.Fatalf("%s sets no GF_SERVER_DOMAIN", composeFile)
	}
	u, err := url.Parse(defaultGrafana)
	if err != nil {
		t.Fatalf("parse %q: %v", defaultGrafana, err)
	}
	if got, want := u.Hostname(), string(domain[1]); got != want {
		t.Errorf("the default Grafana's host is %q, want %q, the domain compose.yaml's Grafana enforces", got, want)
	}
}

// The command's requests carry Grafana's password, so no proxy from the
// environment may receive them.
func TestNewClientUsesNoProxy(t *testing.T) {
	client := newClient()
	transport, ok := client.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("client's transport is a %T, want an *http.Transport", client.Transport)
	}
	if transport.Proxy != nil {
		t.Error("client's transport has a proxy function, want none")
	}
	if client.Timeout != requestTimeout {
		t.Errorf("client's timeout %v, want %v", client.Timeout, requestTimeout)
	}
}

// The command's requests carry Grafana's password, or the session's cookie,
// so no redirect may take them to another host: the client hands a redirect
// back as the answer.
func TestNewClientFollowsNoRedirect(t *testing.T) {
	client := newClient()
	if client.CheckRedirect == nil {
		t.Fatal("client follows redirects, want it to hand them back")
	}
	if err := client.CheckRedirect(nil, nil); !errors.Is(err, http.ErrUseLastResponse) {
		t.Errorf("client's CheckRedirect = %v, want http.ErrUseLastResponse", err)
	}
}

// A panel that answers with no rows fails the run, since every panel must
// show data.
func TestRequireRowsNamesEmptyPanels(t *testing.T) {
	results := []paneltime.Result{{Title: "Tasks", Rows: 7}, {Title: "Hang rate"}, {Title: "Alert rate"}}
	err := requireRows(results)
	if err == nil || err.Error() != "panels with no rows: Hang rate, Alert rate" {
		t.Errorf("requireRows = %v, want the empty panels named", err)
	}
	if err := requireRows(results[:1]); err != nil {
		t.Errorf("requireRows with rows in every panel = %v, want nil", err)
	}
}
