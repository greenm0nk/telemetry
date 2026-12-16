# Telemetry prototypes

Local prototypes of two things: collecting product events from apps, storing them and charting them; and having the service that collects them report its own health. One ingest service and one event generator, both in Go, feed every option the same events, so you can compare them.

They're prototypes, not production code: they run on one machine, by default with every port open only on 127.0.0.1.

**Runs on Windows, macOS and Linux.** The [quickstart](QUICKSTART.md#install) lists the supported chips and each system's setup.

```mermaid
flowchart LR
  gen["Event generator"] -->|"events"| svc["Ingest service"]
  svc --> hf[/"Hour files"/]
  svc --> pg[("Postgres")]
  svc --> ch[("ClickHouse")]
  svc --> topic[["Kafka topic"]]
  topic --> ch
  pg --> graf["Grafana"]
  ch --> graf
  svc -.->|"the service's own metrics"| ops[("Prometheus, or ClickHouse through a Collector")]
  ops -.-> graf
```

## The options

| Option | What it is |
|---|---|
| [Hour files](docs/hour-files.md) | Each event as a line of JSON, in one file for each hour. Needs only Go. |
| [Postgres](docs/postgres.md) | Each event as a row, SQL views over the rows, and a Grafana dashboard. |
| [ClickHouse](docs/clickhouse.md) | The same in a columnar store, for comparison with Postgres. |
| [Kafka](docs/kafka.md) | Kafka in front of ClickHouse, to show what it adds, what it costs, and when not to use it. |
| [Ops metrics](docs/ops-metrics.md) | The service's own requests, errors, latency and state, sent with OpenTelemetry to a local Prometheus. |
| [The Collector example](docs/collector.md) | The same metrics through an OpenTelemetry Collector, into ClickHouse. |
| [Google sign-in](docs/google-sign-in.md) | An add-on: sign in to the local Grafana with your Google account. |

Run one with the [quickstart](QUICKSTART.md). The [design overview](docs/overview.md) explains the ideas they share, and which one fits when.

## Layout

| Path | What it holds |
|---|---|
| `docs/` | The design overview and a page for each option. |
| `prototypes/` | The code, `compose.yaml` for the Docker services, and Grafana's dashboards. `prototypes/README.md` has every setting. |
| `internal/` | The rule for event names, and tests of the CI workflow. |

## Build and test

From the repository root, with Go installed as the quickstart says:

```sh
go build ./...
go test -timeout 20m ./...
```

`go test ./...` needs `openssl` and the Docker CLI with the Compose the quickstart names on `PATH`, though not a running engine, and on Windows Git for Windows' bash. `go test -race -timeout 20m ./...` also needs a C compiler on Linux and Windows.

## Licence, security and contributing

- [LICENSE](LICENSE): the MIT licence.
- [SECURITY.md](SECURITY.md): the known limits, and how to report a vulnerability privately.
- [CONTRIBUTING.md](CONTRIBUTING.md): issues are welcome; code pull requests aren't accepted, and why.
