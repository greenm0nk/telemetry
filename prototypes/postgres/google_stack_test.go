//go:build googlestack

// Tests of compose.google.yaml, the Google sign-in overlay, on a throwaway
// stack of their own, with Dex standing in for Google. The googlestack tag is
// the request to run them, so without Docker or the pinned images they fail
// rather than skip.
package postgres_test

import (
	"bytes"
	"html"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// dexImage is Dex's image, which stands in for Google in these tests alone,
// never in compose.google.yaml.
const dexImage = "ghcr.io/dexidp/dex:v2.46.1@sha256:65b72ca0f4b0bf6d4ada84ec21da8851782563404ac7b8f926923d27ceced9ab"

// googleSessionCookie is the session cookie's name under compose.google.yaml,
// its own, so Grafana without the overlay never reads it.
const googleSessionCookie = "grafana_session_google"

// Dex's client and accounts, as the tests set them: plain, so they can't be
// taken for real ones, the accounts on a domain reserved for tests. Both
// accounts' password is dexPassword, whose bcrypt hash dexPasswordHash is, as
// Dex's examples/config-dev.yaml at v2.46.1 gives it.
const (
	dexClientID     = "grafana-google-test"
	dexClientSecret = "test-only-client-secret" //nolint:gosec // G101: a throwaway Dex's client, for these tests alone.
	allowedEmail    = "allowed@example.test"
	otherEmail      = "other@example.test"
	dexPassword     = "password"                                                     //nolint:gosec // G101: the password of Dex's example accounts, for a throwaway Dex.
	dexPasswordHash = "$2a$10$2b2cU8CPhOTaGrs1HRQuAueS7JTT5ZHsHSzYiFPm1leZck7Mc8T4W" //nolint:gosec // G101: the hash of dexPassword, Dex's own example.
)

// dexConfig is Dex's config: the issuer Grafana sends the browser to, storage
// in memory, the authorization code grant alone, the two accounts, each with
// its email verified, and one client, Grafana's, whose return address is the
// one Grafana gives Google. Grafana asks with prompt=consent, which makes Dex
// show its approval page whatever skipApprovalScreen says
// (server/authflow/request.go, server/consent/consent.go at v2.46.1).
const dexConfig = `issuer: http://localhost:5556/dex
storage:
  type: memory
web:
  http: 0.0.0.0:5556
oauth2:
  grantTypes: [authorization_code]
  skipApprovalScreen: true
enablePasswordDB: true
staticPasswords:
  - email: ` + allowedEmail + `
    hash: "` + dexPasswordHash + `"
    username: allowed
    userID: 4f9b3a2e-0d7c-4c1e-9a55-2b8f6e3d1a01
    emailVerified: true
  - email: ` + otherEmail + `
    hash: "` + dexPasswordHash + `"
    username: other
    userID: 7c1d5e8a-3b2f-4e6d-8c90-5a4b3f2e1d02
    emailVerified: true
staticClients:
  - id: ` + dexClientID + `
    secret: ` + dexClientSecret + `
    name: Grafana
    redirectURIs: ["http://localhost:3000/login/google"]
`

// googleTestCompose returns a Compose file, after compose.yaml and
// compose.google.yaml, for the throwaway stack: Dex, with its config bound
// read-only from dexConfigFile, standing in for Google at the addresses
// Grafana's Google settings name, which only this file sets, no plugin
// installed, and no port of Postgres's published, so only Grafana's 3000 and
// Dex's 5556 are.
func googleTestCompose(dexConfigFile string) string {
	return `services:
  dex:
    profiles: [postgres]
    image: ` + dexImage + `
    pull_policy: never
    command: ["dex", "serve", "/etc/dex/config.yaml"]
    ports:
      - "127.0.0.1:5556:5556"
    volumes:
      - type: bind
        source: '` + filepath.ToSlash(dexConfigFile) + `'
        target: /etc/dex/config.yaml
        read_only: true
  grafana:
    environment:
      GF_AUTH_GOOGLE_AUTH_URL: http://localhost:5556/dex/auth
      GF_AUTH_GOOGLE_TOKEN_URL: http://dex:5556/dex/token
      GF_AUTH_GOOGLE_API_URL: http://dex:5556/dex/userinfo
      # The test uses only the bundled Postgres datasource, so, as
      # isolatedGrafana's, this Grafana fetches no plugin from grafana.com.
      GF_PLUGINS_PREINSTALL_DISABLED: "true"
  postgres:
    ports: !reset []
`
}

// startGoogleStack starts a throwaway project, google-signin-test-<suffix>,
// of compose.yaml, compose.google.yaml and googleTestCompose's file, under
// the postgres profile, with --pull never, and with a secrets volume of its
// own, which it makes, and in which it sets Dex's client through the secrets
// service's set before Grafana first starts, leaving google-email empty, as
// make-secrets.sh makes it. It points newFetcher at the project, and takes
// the project down, its volumes with it, as the test ends. It returns the
// project, and the same project without compose.google.yaml, which recreates
// Grafana as compose.yaml alone has it.
func startGoogleStack(t *testing.T) (overlaid, plain composeProject) {
	t.Helper()
	dexConfigFile := filepath.Join(t.TempDir(), "dex.yaml")
	if err := os.WriteFile(dexConfigFile, []byte(dexConfig), 0o644); err != nil { //nolint:gosec // G306: Dex's own user reads it in its container.
		t.Fatalf("write Dex's config: %v", err)
	}
	overlay, err := filepath.Abs(filepath.Join("..", "compose.google.yaml"))
	if err != nil {
		t.Fatalf("find compose.google.yaml: %v", err)
	}
	base := newComposeProject(t, "google-signin-test-"+randomSuffix(t))
	project := composeProject{name: base.name, flags: base.args("-f", overlay)}.withFile(t, googleTestCompose(dexConfigFile))
	plain = base.withFile(t, googleTestCompose(dexConfigFile))
	volume := project.name + "-secrets"
	requireDocker(t, "make the throwaway secrets volume", "volume", "create", volume)
	t.Cleanup(func() { removeProject(t, project, volume) })

	upSecrets(t, project)
	setSetting(t, project, "google-client-id", dexClientID)
	setSetting(t, project, "google-client-secret", dexClientSecret)
	requireDocker(t, "start the throwaway stack", project.args("--profile", "postgres", "up", "--pull", "never", "--detach", "--wait")...)
	// newFetcher's fetcher finds the throwaway project's containers by its name.
	t.Setenv("COMPOSE_PROJECT_NAME", project.name)
	return project, plain
}

// With compose.google.yaml, Grafana's Google sign-in lets in the one account
// its google-email file names, as a Viewer, and no other, through the sign-in
// a browser runs, with Dex standing in for Google at the addresses only the
// test's own Compose file sets. While google-email is empty, no account gets
// in. Grafana's start asks with prompt=consent, PKCE and its own return
// address, and keeps the state in a SameSite=Lax cookie; the allowed account
// gets a SameSite=Lax session that lasts a week, and can't save a dashboard;
// another account gets no session, Grafana's strict role error, and no user;
// a callback with no state cookie, or the wrong state, is refused; Grafana's
// guards hold as without the overlay; and Grafana recreated without the
// overlay finds no session in the overlay's cookie. It prints statuses and
// names, never a cookie's value or a password.
func TestGoogleSignInLetsInOneAccount(t *testing.T) {
	project, plain := startGoogleStack(t)
	t.Run("an empty google-email lets no account in", func(t *testing.T) { requireAccountRefused(t, project, allowedEmail) })
	setSetting(t, project, "google-email", allowedEmail)
	// Grafana reads its settings' files only as it starts.
	requireDocker(t, "recreate Grafana", project.args("--profile", "postgres", "up", "--pull", "never", "--detach", "--wait", "--force-recreate", "grafana")...)
	t.Run("the allowed account signs in as a Viewer", requireAllowedAccountSignsIn)
	t.Run("another account is refused and never made", func(t *testing.T) { requireAccountRefused(t, project, otherEmail) })
	t.Run("a callback without its state is refused", requireStateChecked)
	t.Run("Grafana's guards still hold", requireGuardsHold)
	// Last: it takes the overlay off.
	t.Run("Grafana without the overlay ignores its cookie", func(t *testing.T) { requireCookieIgnoredWithout(t, plain) })
}

// requireCookieIgnoredWithout fails the test unless a session allowedEmail
// gets under the overlay, which answers it signed in, gets none from
// Grafana recreated from plain, without the overlay: a browser keeps the
// overlay's Lax cookie after a switch back, and Grafana must not read it.
func requireCookieIgnoredWithout(t *testing.T, plain composeProject) {
	client := browserClient(t)
	if sessionCookie(signInWithGoogle(t, client, allowedEmail)) == nil {
		t.Fatalf("%s's sign-in: no %s cookie, want one holding the session", allowedEmail, googleSessionCookie)
	}
	requireUserStatus(t, client, "under the overlay", http.StatusOK)
	requireDocker(t, "recreate Grafana without the overlay", plain.args("--profile", "postgres", "up", "--pull", "never", "--detach", "--wait", "--force-recreate", "grafana")...)
	requireUserStatus(t, client, "without the overlay", http.StatusUnauthorized)
}

// requireUserStatus fails the test unless GET /api/user, sent through
// client, gets want.
func requireUserStatus(t *testing.T, client *http.Client, when string, want int) {
	t.Helper()
	if status, _ := send(t, client, newRequest(t, http.MethodGet, grafanaURL+"/api/user", nil)); status != want {
		t.Errorf("GET /api/user %s: %d %s, want %d %s", when, status, http.StatusText(status), want, http.StatusText(want))
	}
}

// requireAllowedAccountSignsIn fails the test unless allowedEmail, signed in
// with Google, gets a SameSite=Lax session cookie with a Max-Age of a week,
// is that user to Grafana, and is a Viewer alone.
func requireAllowedAccountSignsIn(t *testing.T) {
	client := browserClient(t)
	session := sessionCookie(signInWithGoogle(t, client, allowedEmail))
	if session == nil {
		t.Fatalf("%s's sign-in: no %s cookie, want one holding the session", allowedEmail, googleSessionCookie)
	}
	if session.SameSite != http.SameSiteLaxMode || session.MaxAge != sessionLifetime {
		// Its attributes only: its value is a live session's token.
		_, attributes, _ := strings.Cut(session.Raw, ";")
		t.Errorf("Grafana sets its %s cookie, as %s signs in, with the attributes %q, want SameSite=Lax and Max-Age=%d among them",
			googleSessionCookie, allowedEmail, attributes, sessionLifetime)
	}
	var user struct {
		Email string `json:"email"`
	}
	getJSON(t, client, grafanaURL+"/api/user", &user)
	if user.Email != allowedEmail {
		t.Errorf("the signed-in user's email is %q, want %q", user.Email, allowedEmail)
	}
	requireOnlyViewer(t, client, allowedEmail)
}

// requireAccountRefused fails the test unless email's sign-in with Google
// ends on Grafana's sign-in page with the strict role error, with no session,
// and Grafana, asked by admin, has no user of that email, though it has
// viewer.
func requireAccountRefused(t *testing.T, project composeProject, email string) {
	client := browserClient(t)
	requireLoginError(t, signInWithGoogle(t, client, email), "IdP did not return a role attribute, please contact your administrator")
	requireUserStatus(t, client, "after "+email+"'s sign-in", http.StatusUnauthorized)
	requireStatus(t, "admin's lookup of "+viewerUser, userLookupStatus(t, project, viewerUser), "200")
	requireStatus(t, "admin's lookup of "+email, userLookupStatus(t, project, email), "404")
}

// requireStateChecked fails the test unless Grafana refuses a Google callback
// with no oauth_state cookie, as "Missing saved oauth state", and one whose
// state isn't the one a real start saved in that cookie, as "Provided state
// does not match stored state", and the start sets that cookie SameSite=Lax,
// which Google's return to Grafana, a navigation from another site, needs.
func requireStateChecked(t *testing.T) {
	requireLoginError(t, browse(t, browserClient(t), newRequest(t, http.MethodGet, grafanaURL+"/login/google?code=x&state=y", nil)),
		"Missing saved oauth state")
	client := browserClient(t)
	start, _ := roundTrip(t, client, newRequest(t, http.MethodGet, grafanaURL+"/login/google", nil))
	requireDexAuthorization(t, start)
	requireStateCookieLax(t, start)
	requireLoginError(t, browse(t, client, newRequest(t, http.MethodGet, grafanaURL+"/login/google?code=x&state=wrong", nil)),
		"Provided state does not match stored state")
}

// requireStateCookieLax fails the test unless resp, Grafana's answer to the
// start of a Google sign-in, sets the oauth_state cookie SameSite=Lax. It
// prints the cookie's attributes alone.
func requireStateCookieLax(t *testing.T, resp *http.Response) {
	t.Helper()
	cookies := resp.Cookies()
	i := slices.IndexFunc(cookies, func(c *http.Cookie) bool { return c.Name == "oauth_state" })
	if i < 0 {
		t.Fatalf("GET /login/google sets no oauth_state cookie, want one holding the sign-in's state")
	}
	if cookies[i].SameSite != http.SameSiteLaxMode {
		_, attributes, _ := strings.Cut(cookies[i].Raw, ";")
		t.Errorf("Grafana sets its oauth_state cookie with the attributes %q, want SameSite=Lax among them", attributes)
	}
}

// requireGuardsHold fails the test unless each guard the postgresstack tests
// check on Grafana holds with the overlay too: requests with no session are
// refused, as are foreign hosts and cross-origin queries, Explore and
// alerting are off, viewer can't save, and framing is denied.
func requireGuardsHold(t *testing.T) {
	requireNoSessionRequestsRefused(t)
	requireForeignHostRefused(t)
	client := viewerClient(t)
	requireCrossOriginSimpleQueriesRefused(t, client)
	requireExploreAndAlertingOff(t, client)
	requireAlertPreviewOff(t, client)
	requireOnlyViewer(t, client, viewerUser)
	requireFramingDenied(t, client)
}

// browserClient returns a client with a cookie jar of its own, as
// sessionClient's, that follows no redirect itself, so browse keeps each
// answer.
func browserClient(t *testing.T) *http.Client {
	t.Helper()
	client := sessionClient(t)
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return client
}

// hop is one answer browse got: the response, whose body is read and
// closed, and that body.
type hop struct {
	resp *http.Response
	body []byte
}

// maxHops bounds the answers browse takes from one request.
const maxHops = 10

// browse sends req through client, which follows no redirect itself, then
// GETs each Location an answer names, in turn, as a browser follows them,
// and returns each answer, the last one naming none.
func browse(t *testing.T, client *http.Client, req *http.Request) []hop {
	t.Helper()
	var hops []hop
	for range maxHops {
		resp, body := roundTrip(t, client, req)
		hops = append(hops, hop{resp, body})
		to, err := resp.Location()
		if err != nil {
			return hops
		}
		req = newRequest(t, http.MethodGet, to.String(), nil)
	}
	t.Fatalf("still redirected after %d answers, at %s", maxHops, req.URL.Path)
	return nil
}

// postForm returns a POST of values, as a form, to target.
func postForm(t *testing.T, target string, values url.Values) *http.Request {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, target, strings.NewReader(values.Encode()))
	if err != nil {
		t.Fatalf("build the form's request: %v", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	return req
}

var (
	// passwordForm matches the form of Dex's password page,
	// web/templates/password.html at v2.46.1, and holds its action.
	passwordForm = regexp.MustCompile(`<form method="post" action="([^"]*)"`)
	// approvalRequest matches the auth request's id in Dex's approval page,
	// web/templates/approval.html at v2.46.1, and holds it.
	approvalRequest = regexp.MustCompile(`name="req" value="([^"]*)"`)
)

// pageMatch returns what pattern holds in page, a page of Dex's, failing the
// test, as a page without what, if it holds nothing.
func pageMatch(t *testing.T, page hop, pattern *regexp.Regexp, what string) string {
	t.Helper()
	m := pattern.FindSubmatch(page.body)
	if m == nil {
		t.Fatalf("Dex's page at %s, %d %s, holds no %s", page.resp.Request.URL.Path, page.resp.StatusCode, http.StatusText(page.resp.StatusCode), what)
	}
	return html.UnescapeString(string(m[1]))
}

// signInWithGoogle runs, through client, the sign-in a browser runs from
// Grafana's "Sign in with Google", with Dex standing in for Google: Grafana's
// start, which must send it to Dex as requireDexAuthorization says, Dex's
// password form, signed in as email, and Dex's approval page, approved. It
// returns each answer from the approval on, Grafana's callback's among them,
// to the page Grafana ends on.
func signInWithGoogle(t *testing.T, client *http.Client, email string) []hop {
	t.Helper()
	start, _ := roundTrip(t, client, newRequest(t, http.MethodGet, grafanaURL+"/login/google", nil))
	authorization := requireDexAuthorization(t, start)
	form := lastHop(browse(t, client, newRequest(t, http.MethodGet, authorization.String(), nil)))
	action, err := form.resp.Request.URL.Parse(pageMatch(t, form, passwordForm, "password form"))
	if err != nil {
		t.Fatalf("read the password form's action: %v", err)
	}
	approval := lastHop(browse(t, client, postForm(t, action.String(), url.Values{"login": {email}, "password": {dexPassword}})))
	id := pageMatch(t, approval, approvalRequest, "approval form")
	return browse(t, client, postForm(t, approval.resp.Request.URL.String(), url.Values{"req": {id}, "approval": {"approve"}}))
}

// lastHop returns the last of hops, which browse never returns empty.
func lastHop(hops []hop) hop {
	return hops[len(hops)-1]
}

// requireDexAuthorization returns where resp, Grafana's answer to the start
// of a Google sign-in, sends the browser, failing the test unless it's Dex's
// authorization endpoint, the auth URL the test's Compose file sets, asked
// with prompt=consent, as compose.google.yaml's login_prompt says, PKCE's
// S256, and Grafana's own return address.
func requireDexAuthorization(t *testing.T, resp *http.Response) *url.URL {
	t.Helper()
	to, err := resp.Location()
	if err != nil || to.Host != "localhost:5556" || to.Path != "/dex/auth" {
		t.Fatalf("GET /login/google: %d %s, not a redirect to Dex's http://localhost:5556/dex/auth", resp.StatusCode, http.StatusText(resp.StatusCode))
	}
	query := to.Query()
	for _, param := range []struct{ name, want string }{
		{"prompt", "consent"},
		{"code_challenge_method", "S256"},
		{"redirect_uri", grafanaURL + "/login/google"},
	} {
		if got := query.Get(param.name); got != param.want {
			t.Errorf("Grafana sends the browser to Dex with %s %q, want %q", param.name, got, param.want)
		}
	}
	return to
}

// sessionCookie returns the first googleSessionCookie with a value that one of
// hops sets, or nil if none does.
func sessionCookie(hops []hop) *http.Cookie {
	for _, h := range hops {
		cookies := h.resp.Cookies()
		if i := slices.IndexFunc(cookies, func(c *http.Cookie) bool { return c.Name == googleSessionCookie && c.Value != "" }); i >= 0 {
			return cookies[i]
		}
	}
	return nil
}

// requireLoginError fails the test unless hops end on Grafana's sign-in page
// with message in its boot data as loginError, as Grafana shows a refused
// callback's error: it sends the browser to /login with the error in a
// cookie, which the page reads (pkg/api/login_oauth.go, pkg/api/login.go).
func requireLoginError(t *testing.T, hops []hop, message string) {
	t.Helper()
	last := lastHop(hops)
	shown := bytes.Contains(last.body, []byte(`"loginError":"`+message+`"`))
	if last.resp.Request.URL.Path != "/login" || last.resp.StatusCode != http.StatusOK || !shown {
		t.Errorf("the sign-in ends at %s, %d %s, its boot data holding loginError %q: %t; want Grafana's sign-in page, holding it",
			last.resp.Request.URL.Path, last.resp.StatusCode, http.StatusText(last.resp.StatusCode), message, shown)
	}
}

// lookupScript asks Grafana, from inside its container, for the user its one
// argument names, signed in as admin, and prints the answer's status alone.
// admin's password goes from Grafana's folder of the secrets volume to curl
// in a config on its stdin, escaped, as grafana/sync-viewer.sh's request
// sends it, so it never leaves the container.
const lookupScript = `printf 'user = "admin:%s"\n' "$(sed 's/[\\"]/\\&/g' /run/secrets/admin)" | ` +
	`curl -q -s --noproxy '*' --max-time 10 -K - -o /dev/null -w '%{http_code}' "http://localhost:3000/api/users/lookup?loginOrEmail=$1"`

// userLookupStatus returns the status project's Grafana answers admin's
// lookup of login with, sent by lookupScript.
func userLookupStatus(t *testing.T, project composeProject, login string) string {
	t.Helper()
	return requireDocker(t, "look up "+login+" as admin", project.args("--profile", "postgres", "exec", "-T", "grafana", "sh", "-c", lookupScript, "sh", login)...).stdout
}
