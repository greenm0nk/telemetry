# Security

## What this covers

The code in this repository. The prototypes run on one machine, open their ports only on 127.0.0.1 by default, and aren't hardened for production.

## Known limits

- **Grafana:** anyone signed in to the local Grafana can run any query its datasources' accounts allow. While you're signed in, a web page on another port of localhost can send Grafana requests as you.
- **No sign-in:** the ingest service, the local Prometheus and the Collector's receiver take data from anything on this machine that can reach them, containers included, and Prometheus shows its data to the same. A web page that points its own name at 127.0.0.1 can reach Prometheus and the Collector too. Stop both when you aren't using them.
- **Little encryption on this machine:** only the connections to ClickHouse use TLS, with a certificate from a local CA that each client checks. Those to Postgres, Kafka, Prometheus and the Collector aren't encrypted. Keep them all on 127.0.0.1.
- **Docker:** any program that can run `docker` on this machine can read every local password.
- **Google sign-in,** if you turn it on, makes Grafana's cookies Lax, so while you're signed in a link on any site can open Grafana as you. [Its page](docs/google-sign-in.md) says what such a link can do.

## Reporting a vulnerability

Report it privately, not in a public issue: on this repository's **Security and quality** tab, click **Report a vulnerability** ([GitHub's guide](https://docs.github.com/en/code-security/security-advisories/guidance-on-reporting-and-writing-information-about-vulnerabilities/privately-reporting-a-security-vulnerability)). Say what's affected, how to reproduce it, and what it lets someone do. Leave out real passwords and tokens.

## Third-party software

A problem in Postgres, ClickHouse, Kafka, Grafana, Prometheus, the OpenTelemetry Collector, Docker, Go or another tool the prototypes use belongs to that project: report it there. If it's in how this repository pins or configures one, report it here.
