# Ops metrics

The ingest service can measure its own health with OpenTelemetry and push it to a metrics store, apart from the events it handles. It's off until you start any ingest command with `-ops-config` and a config file. Each run sends to the one target its config names: the [local Prometheus](../QUICKSTART.md#ops-metrics-on-the-local-prometheus) (the default), or ClickHouse through [the Collector example](collector.md).

```mermaid
flowchart LR
  svc["Ingest service"]
  subgraph docker["Docker"]
    prom[("Prometheus")]
    col["OpenTelemetry Collector"]
    ch[("ClickHouse")]
    graf["Grafana"]
  end
  svc -.->|"OTLP, every 10 s"| prom
  svc -.->|"OTLP, every 10 s"| col
  col -.-> ch
  prom -.-> graf
  ch -.-> graf
  graf -.-> you(["You"])
```

## What it sends

Every 10 s by default, and once more as it stops. That's mainly for illustration, so a local run's charts move: OpenTelemetry's own default is 60 s, and a real deployment would usually send less often than every 10 s. Set `interval` in the ops config to change it.

The last two columns are the most series each metric can make in the local Prometheus, with exponential histograms, the default, and with explicit ones. Prometheus keeps an exponential histogram as one series for each set of labels, and an explicit one as a series for each bucket, plus its sum and count.

| Metric | What it measures | Sent from | Exponential | Explicit |
|---|---|---|---|---|
| `http.server.request.duration` | Each request's time, by method, route and status: rate, latency and errors all come from it | The first request | 49 | 833 |
| `db.client.operation.duration` | Each write to Postgres or ClickHouse: its time, and its kind of error if it failed | The first write | 5 | 60 |
| `ingest.state` | The service's state: `starting`, `ready`, `degraded` (a write has just failed), `stopping`, `failed`, or `aborted` (you stopped it) | The first export | 6 | 6 |
| `ingest.shutdown.errors` | Errors a run ended with, by kind | The first export, as 0; the count comes with the last | 3 | 3 |
| `process.memory.usage` | Physical memory in use | The first export | 1 | 1 |
| `process.cpu.time` | CPU seconds used, in user and system mode | The first export | 2 | 2 |
| `ingest.export.interval` | Seconds between exports, which the dashboard reads | The first export | 1 | 1 |
| **Total** | | | **67** | **906** |

Prometheus adds one more, `target_info`. A normal run makes at most 16 series exponential or 64 explicit, plus 1 or 12 for a database's writes.

## Which target

| | Local Prometheus, the default | ClickHouse, through the Collector |
|---|---|---|
| Needs | Docker | Docker, with the memory ClickHouse needs, plus up to 512 MiB |
| Kept for | 30 days, or up to about 1 GiB | About 30 days |
| Who can read them | Anything that can reach 127.0.0.1:9090: it has no sign-in | Anyone signed in to the local Grafana |

## Consider

- **Loss is expected.** A failed export is logged and dropped, and never stops events being stored. Request and write counts are running totals, so the next export catches up.
- **Nothing alerts you when the service stops.** The dashboard keeps showing its last state for four exports, about 40 s by default, then shows it as not reporting.
- **Rates need two exports.** The first one after a start only sets the starting counts.
- **Stop the local Prometheus when you aren't using it.** Anything that can reach it can also write to it. Open its page only as http://127.0.0.1:9090: as `localhost`, it would share a site with Grafana.
- **Name each service** with `OTEL_SERVICE_NAME` if two run at once, or their counts mix.

## Design constraints

- **The metrics go only to the config's endpoint:** no proxy, no redirect, and no `OTEL_EXPORTER_OTLP_*` variable changes that. Plain http works only to a loopback address.
- **Neither target needs a token.** For an https endpoint that does, the config names a file that holds it. Keep that file outside the repository, and use a production build (`-tags production`): it refuses to start with Go's debug output on, which could print the token.
- **No series names a client, a user or an event.** The labels are fixed in code, and none comes from a request's host, path, query, headers or body, or from a client's address.
