# Google sign-in

An option, not a prototype: it adds Grafana's own **Sign in with Google** to the local Grafana, beside the `viewer` password. One Google account gets in, as a Viewer: it sees every dashboard and can change none. [Turn it on](../QUICKSTART.md#google-sign-in).

```mermaid
sequenceDiagram
  actor Y as You
  participant G as Local Grafana
  participant O as Google
  Y->>G: Sign in with Google
  G-->>Y: Go to Google, with a one-time state
  Y->>O: Sign in, and consent
  O-->>Y: Back to Grafana, with a code and the state
  Y->>G: The code and the state
  G->>O: The code and the client secret
  O-->>G: Your email, verified
  alt It's the allowed email
    G-->>Y: Signed in, as a Viewer
  else Any other account
    G-->>Y: Refused, and no user made
  end
```

Two locks keep other accounts out:

- **Google's:** the client is of the Personal type, which only the Google account that created it can sign in to.
- **Grafana's:** it accepts only the one email you set, and refuses any other before it makes a user.

The client's ID, its secret and the email are kept with the local passwords, in their Docker volume, never in a Compose file.

## Consider

- **Cookies become Lax.** Google sends you back from its own site, and Grafana's usual Strict cookies would break that. While you're signed in, a link on another site can then sign you out, open a dashboard, or make Grafana send a GET to the local Prometheus. It still can't POST with your session.
- **Your Google account becomes a key** to the dashboards. Google asks for consent on every sign-in, so a link alone can't sign you in.
- **Grafana's log names you:** it can hold your account's email, so check before you share it.
- **Settings saved in Grafana win.** Google sign-in settings saved in its admin pages override these.
- **Check the first lock yourself.** The tests use a stand-in for Google, so try a second account once: Google should refuse it.
