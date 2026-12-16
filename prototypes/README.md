# Telemetry prototypes

Local prototypes of a metrics and events engine. They share one ingest service and one synthetic event generator, both Go programs that run on the host, so every prototype is fed the same events. A prototype adds only its store, a sink that writes to it, and its dashboards.

Every command here runs from the repository root, in Git Bash on Windows and in any POSIX shell elsewhere, unless a step names PowerShell.

```mermaid
flowchart LR
  gen["Generator"] -->|"batches of events"| svc["Ingest service"]
  svc -->|"cmd/ingest"| hf[/"Hour files"/]
  subgraph docker["Docker, a Compose profile each"]
    pg[("Postgres<br/>profile postgres")]
    topic[["Kafka topic<br/>profile kafka"]]
    ch[("ClickHouse<br/>profile clickhouse")]
    prom[("Prometheus<br/>profile prometheus")]
    col["Collector<br/>profile collector"]
    graf["Grafana<br/>every profile"]
  end
  svc -->|"cmd/postgres"| pg
  svc -->|"cmd/clickhouse"| ch
  svc -->|"cmd/kafka"| topic
  topic --> ch
  svc -.->|"ops metrics"| prom
  svc -.->|"ops metrics"| col
  col -.-> ch
  pg --> graf
  ch --> graf
  prom -.-> graf
```

Each run of the service has one sink, and sends its own ops metrics, the dotted arrows, to one store or none. By default everything listens on 127.0.0.1 only: the service on port 8080, Grafana 3000, Postgres 5432, ClickHouse 9440, Prometheus 9090, the Collector 4318 and Kafka 9092.

| Path | What it holds |
|---|---|
| `cmd/` | The programs: the service with each sink, the generator, and `cmd/paneltime`, which times a dashboard's panels |
| `envelope/`, `ingest/`, `generator/`, `paneltime/` | The code they share |
| `compose.yaml` | The Docker services, a profile per option. `compose.google.yaml` adds [Google sign-in](#google-sign-in) |
| `postgres/` | The Postgres sink, and in `initdb/` its roles, table and views |
| `clickhouse/` | The ClickHouse sink, and in `initdb/` every profile's ClickHouse users, tables and views |
| `kafka/` | The Kafka sink, the broker's config, and the scripts that start it, `start-kafka.sh`, and make ClickHouse's consumer, `kafka-setup.sh` |
| `collector/`, `prometheus/` | Each one's config, and `ops-metrics.json`, the ops config that exports to it |
| `grafana/` | Every prototype's datasources and dashboards, and `sync-viewer.sh`, which makes the `viewer` account |
| `secrets/` | The scripts that make and set the [local passwords](#local-passwords) and make [ClickHouse's certificate](#clickhouses-certificate), and the Go package the host's programs fetch them with |
| `ops-metrics.example.json` | An [ops config](#the-ops-config) with placeholders, for an endpoint that needs a token. Git ignores a copy named `ops-metrics.json` |
| `data/` | The hour files the service writes, which git ignores |

## Run it, from a fresh shell

1. **Install Go 1.27.5**, the version `go.mod` pins, from https://go.dev/dl/, and check the download's SHA-256 against the one that page lists. `go version` should print `go1.27.5`.
2. **Keep Go on that version** in each terminal you use below:
   ```sh
   export GOTOOLCHAIN=local
   ```
   An older Go then stops with an error instead of downloading another toolchain.
3. **Start the ingest service** in one terminal:
   ```sh
   go run ./prototypes/cmd/ingest
   ```
   It logs `ingest listening on the loopback interface` with `port=8080`.
4. **Send one simulated day of events at 1x** from a second terminal:
   ```sh
   go run ./prototypes/cmd/generator -days 1
   ```
   It ends with `generator finished batches=9481 events=15013 accepted=15013 duplicates=0`, the same on every machine.
5. **Find the events** in `prototypes/data/`, a line each, in one file per hour of arrival in UTC and per run of the service, such as `events-2026-11-12T06Z-20261112T064057Z-3f9a1c2b.ndjson`:
   ```sh
   ls prototypes/data
   wc -l prototypes/data/*.ndjson
   ```
6. **Re-send them** by running step 4 again. The service drops every event as already stored, `accepted=0 duplicates=15013`, and the line count stays the same.
7. **Stop the service** with Ctrl+C, which logs the run's totals; a second Ctrl+C quits at once. If Git Bash seems to end it without the totals, run it from PowerShell, setting step 2's variable with `$env:GOTOOLCHAIN = "local"`.

To start over, stop the service and delete `prototypes/data/`.

**If port 8080 is taken:**
- Find what holds it: `lsof -iTCP:8080 -sTCP:LISTEN` on macOS or Linux, `Get-NetTCPConnection -LocalPort 8080 -State Listen` in PowerShell.
- On macOS and Linux, stop a background service with `kill %N`, its job number. Killing the PID of `go run` leaves it running.
- On Windows, stop it with Ctrl+C in its PowerShell window. In Git Bash, `kill %N` loses its totals and last export, and `kill -INT %N` doesn't stop it.
- Or start the service with `-port 18080`, and the generator with `-url http://127.0.0.1:18080/v1/events`.

## The generator

It has two modes:

- **In real time,** with no `-days`: events dated now, about 104 a minute by default, until Ctrl+C. It skips what a sleep or a stall held up.
- **Simulated days,** with `-days N`: N whole days of events from `-start`, as fast as the service answers, or at `-pace`.

Watch a real-time run on [the pipeline dashboard](#the-pipeline-dashboard) for ClickHouse or Kafka, and on [the ops dashboard](#the-local-prometheus) for Postgres or the hour files: the scorecards draw one point a day. A real client uploads once a day.

**Left on for days, a run into ClickHouse fills the disk:** its volume grows by about 0.9 GB a day with a scorecard open, scaled from a 10-minute run. Nearly all of that is ClickHouse's own logs, and most of those never expire. `down -v` deletes the logs, and the events with them.

| Flag | Default | Meaning |
|---|---|---|
| `-load` | `10`, or `1` with `-days` | Load multiplier: 1 is 15,000 monthly active installs, 10 is ten times that. |
| `-rate` | `lean` | Events per install a month: `lean` is 30, `typical` is 300. |
| `-days` | none: real time | Simulated days. Each install sends at most one batch a day. |
| `-start` | `2026-11-01` | The first simulated day. Needs `-days`. |
| `-event-time` | `exact` | Each event's time: `exact` is its own instant; `day` is its day's midnight in UTC, as the demo app's clients send it. To switch for the same simulated days, start the store over with empty data: the ids are the same. |
| `-seed` | `1` | Fixes every random choice: with `-days`, the same flags send the same events. |
| `-keep-going` | off | Carries on past an answer other than 200, and sends a batch answered 500 again, up to 3 times in all. The run then exits 0 whatever its answers, so read its `failed` counts. `-keep-going=false` turns it off. |
| `-pace` | `0` | Batches a second across all the clients, from 0.001 to 1,000; `0` sends them as fast as the clients go. Needs `-days`. |
| `-clients` | `1` | Batches posted at once, from 1 to 64. They overlap only when they come faster than the service answers, so use `-days`, without `-pace`. |
| `-bad-share` | `0` | The share of batches, from 0 to 1, made invalid, for a 400 or a 415. Needs `-keep-going`. |
| `-url` | `http://127.0.0.1:8080/v1/events` | The ingest service. |

A 1x lean day is about 15,000 events. A 10x typical one is about 1.5 million, in 150,000 batches, and 840 MB of hour files.

- **What ends a run early,** with exit status 1: without `-keep-going`, the first answer other than 200; with or without it, a service that stops, restarts, or takes over 30 s to answer.
- **Ctrl+C** ends simulated days with exit status 1, and a real-time run with 0.
- **The last line,** `generator finished`, counts the batches answered 200 and their events, then the other answers by status, such as `failed.400=48 failed.415=47 failed.500=3`. It leaves out requests an early end cut off, whose batches may have been stored.

It sends events of one app, `demo`, in four versions, 1.0.0 to 1.3.0, on Android and iOS:
- `task_completed`, `task_missed`, `alert_raised` and `alert_dismissed`;
- `crash_reported`, with the props `kind` (`crash` or `hang`) and `source` (`platform` or `watchdog`).

Every share in the mix is an assumption.

## The ingest service

It takes gzip JSON batches at `POST /v1/events`. `-port` sets the port, and 0 picks a free one; `-data` sets the hour files' directory, `prototypes/data` by default.

- **`-listen`** sets the IP address it listens on, 127.0.0.1 by default. It warns of a non-loopback one: with no sign-in, anything that can reach it can send events, with `localhost` or `127.0.0.1` as the request's `Host`.
- **`-probe`** starts nothing. It exits 0 if the service at `-listen` and `-port` accepts a connection, and 1 if not, for a container's health check.

| Answer | Meaning | What the client should do |
|---|---|---|
| 200 | Stored: `{"accepted":N,"duplicates":M}` | Nothing |
| 400 | The batch breaks a rule below and is rejected whole. The message names the rule and the event, such as `events[1]: name: invalid event name: segment 1: starts with 'T', want a lowercase letter a-z`. | Fix the batch |
| 408 | `body not received`: the body didn't arrive whole | Send it again |
| 413 | Over a limit: 1 MiB of gzip, 4 MiB decompressed, 1,000 events, or 4 KiB of header members | Send smaller batches |
| 415 | No `Content-Encoding: gzip` | Send gzip, with that header |
| 421 | The request's `Host` isn't `127.0.0.1` or `localhost` | Use one of them |
| 500 | `batch not stored, retry later` | Send it again, or the events may be lost |

The 415 and the 421 keep a page on another site from sending events through your browser. The rules behind a 400:
- `envelope_version` is 1, there's exactly one `events` member, and the header's values are valid UTF-8.
- Each event name follows the rule in `internal/contract`, and each id is a UUID version 7, 36 characters in lowercase.
- `event_time` and `sent_at` are RFC 3339 times, such as `2026-11-12T10:00:00Z`, with a zone offset within -23:59 to +23:59.
- `sample_rate` is there, and from 1e-200 to 1.
- Props are those `ingest/registry.go` lists, at most 1 KiB: `crash_reported` may carry `kind` and `source`, and every other event none.

Per-event consent isn't checked yet. How the events are stored:

- **De-duplication** is on the event id within its tenant and app, in memory, over at least 48 hours, or 2 million events if that comes first. A batch sent again after that, or after a restart, is stored again: delivery is at least once.
- **Memory:** at that cap the ids take about 225 MB, and the service pauses for up to about 1 s each time it forgets an hour. The process peaked at about 400 to 530 MB in a 10x run.
- **Reading the hour files:** de-duplicate on `tenant`, `app` and `id`, and skip a final line with no newline, which a killed service can leave. A file can still grow briefly after its hour ends.
- **No client's IP address** is ever read, stored or logged. Only the envelope's own fields and the listed props are stored.

## Ops metrics

The ingest service measures its own health with OpenTelemetry, and sends the metrics over OTLP only when it's started with `-ops-config`, naming a config file. It never sends traces or logs. It reads no export setting from the `OTEL_EXPORTER_OTLP_*` variables, so one left in a shell can't send the metrics, or a token, elsewhere.

| Metric | What it measures | Attributes |
|---|---|---|
| `http.server.request.duration` | Each request, in seconds, a histogram: rate, latency and errors all come from it | `http.request.method`, `http.route`, `http.response.status_code`, `url.scheme`, and `error.type` for a 5xx |
| `db.client.operation.duration` | Each write to Postgres or ClickHouse, in seconds, a histogram. The hour files and Kafka send none | `db.system.name`, and for a failure `error.type`: `timeout`, `cancelled`, `panic` or `_OTHER` |
| `ingest.state` | 1 for the state the service is in, and 0 for each other | `state` |
| `ingest.shutdown.errors` | The errors a run ended with, at most 1 of each kind a run | `kind` |
| `process.memory.usage` | The physical memory the process uses, in bytes | None |
| `process.cpu.time` | The CPU seconds it has used | `cpu.mode`, `user` or `system` |
| `ingest.export.interval` | The seconds between exports, which the ops dashboard reads | None |

No attribute comes from a request's host, path, query, headers or body, so no series names a client, an event or an ID.

- **`state` while it runs:** `starting` while the sink opens, `ready` while it serves, `degraded` for 60 s after a failed sink write and in at least one export after it, and `stopping` while it shuts down.
- **`state` at the end:** a run's last export says `aborted` if Ctrl+C or SIGTERM stopped it, and `failed` if it ended any other way.
- **`kind`,** in the last export only: `lost_requests` when requests outlast the shutdown's 10 s wait, `sink_close` when the sink fails to close, and `other` for any other error after a signal.
- **A run that can't send its last export,** after a kill, a second Ctrl+C or a failed export, leaves the state it last sent, and no shutdown errors.
- **The service's name** is `telemetry-ingest`, unless `OTEL_SERVICE_NAME` or `OTEL_RESOURCE_ATTRIBUTES` says otherwise.

**Series** in the local Prometheus, at most, beside the one it adds, `target_info`:

| | `exponential` histograms, the default | `explicit` histograms |
|---|---|---|
| A normal run with the hour files | 14 to 16 | 30 to 64 |
| A Postgres or ClickHouse sink adds | 1 | 12 |
| The worst case: 49 sets of request attributes and 5 of writes | 67 | 906 |

For each set of attributes, an exponential histogram is one series, a native histogram, and an explicit one is a series for each bucket, plus its sum and count. Each service name counts again.

### Choosing a store, one per run

Each run sends to one store: the local Prometheus (the default), or ClickHouse through [the Collector example](#the-collector-example). To switch, restart the service with the other config.

| | [The local Prometheus](#the-local-prometheus) | [ClickHouse, through the Collector](#the-collector-example) |
|---|---|---|
| **Config** | `prototypes/prometheus/ops-metrics.json` | `prototypes/collector/ops-metrics.json` |
| **What it needs** | Docker. Prometheus 3.13 LTS is [supported](https://prometheus.io/docs/introduction/release-cycle/) to 2027-07-31 | Docker, with room for ClickHouse and the Collector |
| **Where the metrics live** | In a Docker volume, `telemetry_prometheus-data` | In ClickHouse's Docker volume |
| **How long** | 30 days, or until the store reaches 1 GiB, oldest blocks [deleted first](https://prometheus.io/docs/prometheus/latest/storage/) | About 30 days |
| **Disk** | About 18 to 36 MB for a normal run's 30 days with explicit histograms, before the write-ahead log and index: scaled from 3 to 6 MB at `60s`, not measured | Not measured |
| **Who can read them** | Anyone who can reach 127.0.0.1:9090, which has no sign-in | Anyone signed in to the local Grafana |

### The ops config

Neither store's config holds a token. The service refuses to start on any key but these, or on a value it can't use safely, and names the key:

| Key | Value |
|---|---|
| `endpoint` | The store's OTLP endpoint, ending in `/v1/metrics`. `http://` is only for a loopback address, such as `127.0.0.1` or `[::1]`, with no token. |
| `interval` | Optional: the time between exports, with its unit, `10s` by default. A real deployment would usually send less often. |
| `histograms` | Optional: `exponential`, the default, or `explicit`, for a store or SQL that needs fixed buckets. Explicit buckets make more series, and end at 10 s. |
| `instance_id`, `token_file` | Only for an `https://` endpoint that needs a token: the user, digits only, and the token file's absolute path, with forward slashes on Windows. Keep that file outside the repository, readable by your account alone, and run a [production build](#production-and-non-production-builds). |

- **Keep the config and the token file out of folders OneDrive syncs:** the service refuses one kept only in the cloud.
- **Two commands exporting at once need a name each,** or both write the same series. Start the second with `OTEL_SERVICE_NAME=telemetry-ingest-postgres go run ...` in bash, or set `$env:OTEL_SERVICE_NAME = 'telemetry-ingest-postgres'` first in PowerShell.

**How it connects to an `https://` endpoint:** over TLS 1.2 or later, with no proxy, whatever `HTTPS_PROXY` or `HTTP_PROXY` says, and no redirect, so a token reaches only the endpoint. It trusts the system's certificate authorities:
- On Linux, `SSL_CERT_FILE` and `SSL_CERT_DIR` each replace part of them. With a token, the service warns if one is set.
- On Windows and macOS it keeps the platform's store. Leave `x509sslcertoverrideplatform` out of any `GODEBUG` you set, which could turn that off.

**For a local OpenTelemetry Collector,** as [the Collector example](#the-collector-example) runs one, the endpoint alone is enough:
```json
{"endpoint": "http://127.0.0.1:4318/v1/metrics"}
```

#### When an export fails

The service logs `error from the OpenTelemetry SDK`, or, when its last values weren't sent, `ops metrics not flushed at stop`. The line never holds the endpoint, the token or the answer, only a `reason` and, after a refusal, its `status`:

| `reason` | What to look at |
|---|---|
| `the endpoint refused the export` | The `status`: 401 is a wrong token, and a 3xx a redirect |
| `timed out` | The endpoint is slow, or kept answering that it was busy |
| `couldn't reach the endpoint, or it didn't answer` | The network, and `endpoint`'s host |
| `the endpoint's certificate isn't trusted` | The certificates, as above |
| `OTEL_RESOURCE_ATTRIBUTES has entries the SDK can't read`, `an OpenTelemetry setting isn't a valid number` | The shell's `OTEL_*` variables |
| `couldn't read the process's memory or CPU time` | Not the endpoint: that export lacks the metric whose read failed |
| `cancelled, as when the service stops` | Nothing: the stop cut an export short, and the last values follow |

#### Production and non-production builds

`-tags production` makes a production build. This makes one in `bin/`, which git ignores:
```sh
go build -tags production -o bin/ ./prototypes/cmd/ingest
```

- **Use one for any real token.** With the export on, it refuses to start while GODEBUG's debug output, which could print the token, is on.
- **The plain build** is for test tokens, or none. It logs `not a production build: debug output may include credentials; build production with -tags production` on every start, and only warns of that output.
- **The switches it refuses,** in `GODEBUG` or the binary's `DefaultGODEBUG`, are `http2debug`, `netdns` with a debug level such as `netdns=1`, `gctrace`, `gcpacertrace`, `inittrace`, `scavtrace`, `schedtrace` and `scheddetail`, at any value but 0.
- **To tell them apart,** `go version -m <binary>` lists `-tags=production` for one.

#### In the local Grafana

Every profile's Grafana has the ops dashboard, http://localhost:3000/d/ingest-ops. Its **Data source** dropdown opens on **Local Prometheus**, the only one set up, and **Service** picks the service's name. **Style** draws lines, bars or points, and so does a link ending `?var-style=bars`.

| Panel | What it shows | What can mislead |
|---|---|---|
| Request rate by status | Requests a second | It counts increases between exports, so a status's first appearance, or traffic before the first export, shows nothing |
| Latency of POST /v1/events | p50, p95 and p99 | With explicit histograms, nothing reads over 10 s |
| Error rate | The shares of 4xx and 5xx | A generator run that ends early can leave 500s that no store caused |
| Requests since the service started, by status | The running count | For four intervals after a restart it can show the previous run's |
| State | `ingest.state` at each export | It holds a stopped service's last state for four intervals, and a long range can miss a short `degraded` spell |
| Reporting | Whether the service is still sending | It takes four intervals, 40 s by default, to say it isn't, and nothing alerts you. An older run at a longer interval can read as not reporting |
| Shutdown errors, and Restarts | The runs that ended with each kind of error, or `aborted` or `failed` | A killed run isn't counted |
| Availability | The share of the range's exports that said `ready` | It's off while the range holds runs at two intervals |
| Memory, and CPU | The process's physical memory, and its share of one core | Two busy cores read 200% |
| Write latency, and Failed writes since the service started | The Postgres or ClickHouse sink's writes | They're empty for the hour files and Kafka |

Prometheus names the metrics `http_server_request_duration_seconds`, `db_client_operation_duration_seconds`, `ingest_state`, `ingest_shutdown_errors_total`, `process_memory_usage_bytes`, `process_cpu_time_seconds_total` and `ingest_export_interval_seconds`, with the service's name in `job`.

## Local passwords

Every Docker profile needs this once. The `secrets` service, which each `up` runs first, makes every local password inside Docker, so none is in a file on the host, in `docker inspect` or in a log. Each service mounts only its own folder of the secrets volume, read-only.

```mermaid
flowchart LR
  you(["You"]) -->|"set-password.sh, set, reset"| mk
  subgraph docker["Docker"]
    mk["secrets service"] -->|"makes what's missing"| vol[("Secrets volume")]
    certs["certs service"] -->|"makes ClickHouse's certificate"| vol
    vol -->|"postgres/"| pg[("Postgres")]
    vol -->|"clickhouse/"| ch[("ClickHouse")]
    vol -->|"kafka/"| kafka["Kafka"]
    vol -->|"grafana/"| graf["Grafana"]
    vol -->|"collector/, kafka-setup/"| copies["Collector, kafka-setup"]
  end
  pg --> host["Programs on the host"]
  ch --> host
  kafka --> host
  graf -->|"docker exec, the one password needed"| host
```

**Versions:** Docker Engine 29.9.3 or later and Docker Compose 5.7.0 or later, which Docker Desktop 4.99.0 and later ship together. Earlier ones have known high-severity flaws: on Linux, engines before 28.0 let other machines reach ports published on 127.0.0.1.

**The commands:** every one starts `docker compose --project-directory . -f prototypes/compose.yaml`, which names the project after the checkout's folder, `telemetry` on this page, unless `COMPOSE_PROJECT_NAME` is set. Without that flag, a command looks for a project called `prototypes`. Keep no `.env` file in the root: Compose would read it.

**Make the volume, once,** before any profile's first `up`. It's named after the checkout's folder, plus `-secrets`, and `up` names it if it's missing:
```sh
docker volume create telemetry-secrets
```
`down -v` deletes the stores' data and Grafana's, but never this volume. Don't delete one of its files by hand, since a store would refuse the password made in its place: make [new passwords](#new-passwords) instead.

**Pull the images, once,** as each section shows, and again whenever a pin in `compose.yaml` changes. Compose never pulls one itself, so if a command reports a missing image, run that section's pulls. Setting a password needs Grafana's image, so pull that one first.

**Sign in to Grafana** at http://localhost:3000 as `viewer`, which sees every dashboard and can change none. Choose its password, one you use nowhere else, before the first `up` or after it:
```sh
bash prototypes/secrets/set-password.sh viewer
```
- It asks twice, showing nothing, and takes 4 characters or more.
- If Grafana is running, restart it to take the new password, which ends your sessions: `docker compose --project-directory . -f prototypes/compose.yaml restart grafana`.
- A session ends after a day unused, and a week after its sign-in.
- Five wrong passwords within 5 minutes lock the account for 5 minutes. `up --wait` can give up meanwhile: run it again.
- If Grafana doesn't turn healthy, read the `sync-viewer:` lines in `docker compose --project-directory . -f prototypes/compose.yaml logs grafana`. `admin's password was refused` for over 5 minutes means Grafana's data is older than the secrets volume: start over with `down -v` and your profile, which deletes the store's data too.

**To sign in as `admin`,** which nothing here needs, copy its password straight to the clipboard, never onto the screen, while Grafana runs:
- Git Bash: `docker compose --project-directory . -f prototypes/compose.yaml exec -T grafana sh -c 'cat /run/secrets/admin' | clip`
- PowerShell: the same, ending `| Set-Clipboard`. Never `| clip` there, which can add characters to it.
- macOS: ending `| pbcopy`. Linux: ending `| wl-copy`, or `| xclip -selection clipboard`.

Then copy something else, since a clipboard history can keep it, and sign out when you're done: while you're signed in as `admin`, a page on any port of localhost can act as admin.

**Programs on the host** fetch the passwords they need from the running containers, so start the profile first. A variable of a password's name, such as `TELEMETRY_PG_WRITER_PASSWORD`, overrides it: 16 or more letters and digits, or any one line for `GRAFANA_VIEWER_PASSWORD`.

**A second checkout,** such as a worktree in `docker-passwords/`, is a project of its own, with its own data and passwords:
- It makes its volume once, `docker volume create docker-passwords-secrets`.
- It uses the same ports, so stop the other's stack first.
- Two folders whose names are the same, or differ only in case, dots or spaces, share one project and its passwords: rename one.

#### New passwords

**New passwords** need new data. Keep this order, since a store whose data holds the old passwords refuses new ones:
1. Stop the stores and Grafana, and delete their data: `docker compose --project-directory . -f prototypes/compose.yaml --profile postgres --profile clickhouse --profile collector --profile kafka down -v`.
2. Delete the passwords: `docker compose --project-directory . -f prototypes/compose.yaml run --rm -T --no-deps secrets reset`. It keeps the Google sign-in settings. It deletes ClickHouse's CA and certificate too, and the next `up` makes new ones, so start any program on the host again to fetch the new CA.
3. Choose the viewer's password again with `set-password.sh`, if you had, then start as for the first time and send the events again.

#### ClickHouse's certificate

Every connection to ClickHouse uses TLS: no port without it can be reached from outside its container. Each client checks ClickHouse's certificate against a local CA, which it trusts alone, before it sends its password.

- **The `certs` service** makes the CA and the certificate inside Docker, on an `up` with the `clickhouse`, `collector` or `kafka` profile. The CA's key is in a folder of the secrets volume that only `secrets` and `certs` mount. A Grafana that was running without ClickHouse takes the CA by itself, a few seconds later.
- **The yearly renewal:** the certificate lasts a year, and the CA ten. An `up` in the certificate's last 30 days makes a new one, which ClickHouse loads without a restart. The CA stays the same, so the clients need nothing.
- **If the certificate is missing or expired,** no client can connect, `clickhouse client` in the container included, until the next `up` makes one.

### The local Prometheus

Prometheus 3.13 LTS, with its [OTLP receiver](https://prometheus.io/docs/guides/opentelemetry/) on, so the service can send it the ops metrics with no account and no token.

1. **Make the secrets volume, once,** as [Local passwords](#local-passwords) says.
2. **Pull the images, once:**
   ```sh
   docker pull prom/prometheus:v3.13.5@sha256:aafa9d694e6a883c02db516d9f6e5b84e14195f49a2a6456a4cca815edda72b9
   docker pull grafana/grafana:13.3.1@sha256:0615ec4fbd4072004b7d86b46ded63013a74b7d6eb1119273dd89e8fa25c13cf
   ```
   Then choose the viewer's password, as [Local passwords](#local-passwords) says.
3. **Start Prometheus and Grafana:**
   ```sh
   docker compose --project-directory . -f prototypes/compose.yaml --profile prometheus up -d
   ```
   http://127.0.0.1:9090/-/ready answers once Prometheus is ready.
4. **The ops config** is `prototypes/prometheus/ops-metrics.json`, the receiver's endpoint alone, `http://127.0.0.1:9090/api/v1/otlp/v1/metrics`. To change it, use a copy, `prototypes/ops-metrics-local.json`, which git ignores.
5. **Start the service with the config,** in place of step 3 of [Run it](#run-it-from-a-fresh-shell):
   ```sh
   go run ./prototypes/cmd/ingest -ops-config prototypes/prometheus/ops-metrics.json
   ```
   It logs `ops metrics export on, over OTLP/HTTP`, then exports every 10 s, and once more as it stops: on Windows run it from PowerShell, where Ctrl+C stops it cleanly. With no token to protect, the plain build will do. The Postgres, ClickHouse and Kafka commands take `-ops-config` the same way.
6. **Run the generator in real time,** `go run ./prototypes/cmd/generator`, and give it half a minute: some panels need two exports with traffic between them.
7. **Open the dashboard** at http://localhost:3000/d/ingest-ops, signed in as `viewer`. [In the local Grafana](#in-the-local-grafana) explains its panels.
8. **Stop** the generator, then the service, with Ctrl+C, then Prometheus alone, leaving the shared Grafana running:
   ```sh
   docker compose --project-directory . -f prototypes/compose.yaml --profile prometheus stop prometheus
   ```
   When every dashboard is done, stop Grafana too:
   ```sh
   docker compose --project-directory . -f prototypes/compose.yaml --profile prometheus stop grafana
   ```
   With no other profile in use, `docker compose --project-directory . -f prototypes/compose.yaml --profile prometheus down` removes both containers. The metrics stay until you run `docker volume rm telemetry_prometheus-data` after `down`; `down -v` deletes them with Grafana's database.

**It has no sign-in,** so stop it when it isn't in use:
- **Who can read it and write to it:** every process on this machine, every container on the Compose network, or on Docker Desktop every container at all, and a web page that rebinds its own name to 127.0.0.1. Any other page can send it a simple request, but not read the answer.
- **What a writer can do:** show a state the service never had, fill the store until old blocks are deleted, or send a sample stamped ahead, after which Prometheus refuses the service's exports with `out of order sample`.
- **Its own page** runs queries such as `ingest_state{job="telemetry-ingest"}`. Open it as http://127.0.0.1:9090, never as localhost:9090, which shares a site with Grafana: it shows label values any writer can pick.

**The stack tests,** behind the `opsstack` tag, need Prometheus up. They export to it in both histogram formats, and check the series it stores, every query of the ops dashboard and the CORS setting:
```sh
go test -tags opsstack -count=1 ./prototypes/ingest/
```
Run them only while no ingest command exports to the local Prometheus: both would write the same series. They leave a few samples under `telemetry-ingest` and jobs of their own, which the Service dropdown then lists.

## Google sign-in

Optional: Grafana's own **Sign in with Google**, which lets one Google account in as a Viewer, beside `viewer`'s password. `compose.google.yaml` turns it on.

1. **Make a Google client, once,** signed in to Google as the account you'll sign in to Grafana with:
   - Open https://console.cloud.google.com/auth/overview/personal and choose the **Personal** user type, which [lets in only the account that created the app](https://support.google.com/cloud/answer/15549945).
   - On the **Clients** page, click **Create client**, pick **Web application**, and add the authorized redirect URI `http://localhost:3000/login/google`.
   - Copy the client ID and the secret, which Google shows whole only once. A change to the client can take 5 minutes to a few hours to apply.
2. **Set the client and your email** into the secrets volume, from bash or zsh, Git Bash on Windows. Run each line alone. The first two wait silently: paste the value and press Enter. The third shows what you type:
   ```sh
   read -rs GOOGLE_ID; printf '%s' "$GOOGLE_ID" | docker compose --project-directory . -f prototypes/compose.yaml -f prototypes/compose.google.yaml run --rm -T --no-deps secrets set google-client-id; unset GOOGLE_ID
   read -rs GOOGLE_SECRET; printf '%s' "$GOOGLE_SECRET" | docker compose --project-directory . -f prototypes/compose.yaml -f prototypes/compose.google.yaml run --rm -T --no-deps secrets set google-client-secret; unset GOOGLE_SECRET
   read -r GOOGLE_EMAIL; printf '%s' "$GOOGLE_EMAIL" | docker compose --project-directory . -f prototypes/compose.yaml -f prototypes/compose.google.yaml run --rm -T --no-deps secrets set google-email; unset GOOGLE_EMAIL
   ```
   Each prints `make-secrets: set grafana/<name>`. After a change with Grafana running, recreate it: `docker compose --project-directory . -f prototypes/compose.yaml -f prototypes/compose.google.yaml --profile postgres up -d --force-recreate grafana`.
3. **Start with both Compose files,** and give both to every command while the overlay is on, `up`, `restart`, `logs` and `down` alike. With the profile you run:
   ```sh
   docker compose --project-directory . -f prototypes/compose.yaml -f prototypes/compose.google.yaml --profile postgres up --detach --wait
   ```
   With the `kafka` profile, use `up -d`, since `--wait` exits 1 there. To turn it off, run `up` with `compose.yaml` alone. Either switch signs you out.
4. **Check, once, that another account is refused:** in a private window, sign in with a second Google account. Google should refuse it with `client_user_mismatch`.

If your own sign-in gets "IdP did not return a role attribute", the email you set isn't the one Google sends, letter for letter, dots and case included.

What it changes:
- **Cookies are Lax, not Strict,** since the sign-in returns from google.com. So while you're signed in, a link on another site can sign you out, open a dashboard, or make Grafana send the local Prometheus a GET. Its POSTs, `fetch()` calls, images and frames still carry no session.
- **[The tab rule](#grafana) no longer helps:** a redirect that another site's link plants can run at once, so only Explore and alerting being off protects you.
- **Grafana's log can hold your email:** check `logs grafana` before you share it.
- **Your Google account becomes a key** to the dashboards, wherever you're signed in to it, though Google asks for consent on every sign-in.
- **Grafana stores your Google tokens,** encrypted, in its volume, until you sign out with the overlay on, or `down -v` deletes the volume.
- **Settings saved in Grafana win:** leave Google's unsaved on its admin pages, or they override the overlay's.

**The stack tests,** behind the `googlestack` tag, run a throwaway project in which Dex stands in for Google, and check who gets in, the cookies and Grafana's guards. They need the [Postgres](#the-postgres-prototype) profile's images, and ports 3000 and 5556 free, so no checkout's stack running. Pull Dex's image, once, then run them:
```sh
docker pull ghcr.io/dexidp/dex:v2.46.1@sha256:65b72ca0f4b0bf6d4ada84ec21da8851782563404ac7b8f926923d27ceced9ab
```
```sh
go test -tags googlestack -count=1 -timeout 20m ./prototypes/postgres/
```
A run stopped by Ctrl+C or `-timeout` leaves its project behind. List what's left with `docker ps -a`, `docker volume ls` and `docker network ls`, each with `--filter name=google-signin-test-`, and remove it with `docker rm -f`, `docker volume rm` and `docker network rm`.

## The Postgres prototype

The baseline the other stores are compared with: the ingest service writes each accepted event to a Postgres staging table, SQL views compute the scorecard from it, and Grafana shows the views, reading them through a role that can read nothing else.

### Run it, from a fresh shell

It needs Go, as steps 1 and 2 of [Run it](#run-it-from-a-fresh-shell) set it up, and Docker. Ports 5432, 3000 and 8080 on 127.0.0.1 must be free.

**If 5432 is taken,** set another port, for Compose and for the service, in every terminal that runs `up`, the service or the stack tests. An `up` without `TELEMETRY_PG_PORT` puts Postgres back on 5432.
- bash: `export TELEMETRY_PG_PORT=15432 TELEMETRY_PG_ADDR=127.0.0.1:15432`
- PowerShell: `$env:TELEMETRY_PG_PORT = "15432"; $env:TELEMETRY_PG_ADDR = "127.0.0.1:15432"`

1. **Pull the two images, once:**
   ```sh
   docker pull postgres:18.7-trixie@sha256:64c8b0d31e4ab6ea665e8426ea406a94bf52de3c05b3a4a8bf713704eefa9328
   docker pull grafana/grafana:13.3.1@sha256:0615ec4fbd4072004b7d86b46ded63013a74b7d6eb1119273dd89e8fa25c13cf
   ```
2. **Make the secrets volume, once,** and choose the viewer's password, as [Local passwords](#local-passwords) says.
3. **Start Postgres and Grafana:**
   ```sh
   docker compose --project-directory . -f prototypes/compose.yaml --profile postgres up --detach --wait
   ```
   It returns once `viewer` can sign in. On its first start, Grafana downloads the ClickHouse plugin from grafana.com.
4. **Start the ingest service with the Postgres sink** in one terminal:
   ```sh
   go run ./prototypes/cmd/postgres
   ```
   It logs `ingest listening on the loopback interface` with `port=8080`. It takes `-port`, and ignores `-data`.
5. **Send the generator's simulated week at 1x** from a second terminal:
   ```sh
   go run ./prototypes/cmd/generator -days 7
   ```
   It ends with `generator finished batches=66143 events=104445 accepted=104445 duplicates=0`, after about 3 to 12 minutes.
6. **Open the dashboard on that week** at http://localhost:3000/d/telemetry-postgres-scorecard?from=1793491200000&to=1794096000000, signed in as `viewer`. Without those dates, it opens on the last 7 days. **Style** draws lines, bars or points.
7. **Stop** the service with Ctrl+C, then the stack:
   ```sh
   docker compose --project-directory . -f prototypes/compose.yaml --profile postgres down
   ```
   That keeps the data, in the volumes `telemetry_postgres-data` and `telemetry_grafana-data`. Add `-v` to delete it and start over.

**After any change under `postgres/initdb/`,** run `down -v`, then `up`, and send the week again: Postgres runs that SQL only on an empty volume.

**Sending the week again** stores nothing twice: the table's primary key, `(tenant, app, id)`, skips an event it holds. A restarted service still answers such events as accepted, so check the table, not the counts.

### Settings

Each password is a file in the secrets volume. All but the viewer's are set only when the data is new, so to change them make [new passwords](#new-passwords).

| File | Whose password | Variable that overrides it on the host |
|---|---|---|
| `postgres/writer` | `telemetry_writer`, the sink's role | `TELEMETRY_PG_WRITER_PASSWORD` |
| `postgres/grafana` | `telemetry_grafana`, Grafana's role | `TELEMETRY_PG_GRAFANA_PASSWORD` |
| `postgres/superuser` | `postgres`, the superuser | |
| `grafana/admin` | Grafana's `admin`, which makes the viewer | |
| `grafana/viewer` | `viewer`, yours to choose | `GRAFANA_VIEWER_PASSWORD` |

Compose publishes Postgres on `TELEMETRY_PG_PORT`, or else 5432, always on 127.0.0.1. The sink connects to `TELEMETRY_PG_ADDR`, as `host:port`, or else to 127.0.0.1:5432, and needs a server that signs it in with SCRAM. The connection is unencrypted, so keep it on the loopback address. The `PG*` variables its driver reads, such as `PGCONNECT_TIMEOUT`, apply to what it doesn't set. A write gives up after 10 s, for a 500.

### The database

| Role | What it may do |
|---|---|
| `telemetry_owner` | Owns the table and the views, and can't log in |
| `telemetry_writer` | Insert into the staging table, and nothing else |
| `telemetry_grafana` | Read the three scorecard views, not the table |

- **What's limited:** [whatever SQL a viewer sends](#grafana) runs as `telemetry_grafana`, which gets at most 10 connections, Grafana at most 5 of them, and 256 MB of temporary files per process.
- **What isn't:** a viewer can change that role's password or default settings, breaking the dashboard until `down -v`, or run slow queries. None of this stops a local process that can run `docker`.
- **Commits:** for `telemetry_writer` only, `synchronous_commit` is off, so a 200 doesn't wait for the disk. A crash of Postgres or its machine can lose the last few batches acknowledged, which no client sends again.
- **The staging table,** `telemetry.events`, holds a row for each event. Postgres refuses NUL characters, so the sink stores U+FFFD in place of each.

Three views, in `postgres/initdb/03-scorecard.sql`, hold a row for each app, environment, app version and UTC day. The dashboard shows `demo` in `prod`, a series per app version:

| View | Panel | Definition |
|---|---|---|
| `telemetry.scorecard_tasks` | Completed tasks | `completed` |
| | Missed tasks, share of tasks due | `missed_rate`: missed ÷ (completed + missed) |
| `telemetry.scorecard_alerts` | Alerts per 1,000 completed tasks | `alerts_per_1000_tasks`: 1,000 × alerts raised ÷ completed |
| | Dismissed alerts, share of alerts | `dismissed_rate`: dismissed ÷ raised |
| `telemetry.scorecard_stability` | Crash-free tasks, for platform and for watchdog records | `crash_free_rate`: 1 − `crash` reports ÷ completed |
| | Hangs per 1,000 completed tasks, for each too | `hangs_per_1000_tasks`: 1,000 × `hang` reports ÷ completed |

- **No metric counts users:** no install ID is sent, so rates per completed task stand in for crash-free users and hang rates.
- **Counts weigh each event** by `1 / sample_rate`. A rate with nothing to divide by, or of 1e300 or more, is empty.
- **The dashboard slows as rows accumulate:** each panel reads the whole table, whatever the range.

### Grafana

One Grafana serves every prototype, at http://localhost:3000, the one name it answers for: 127.0.0.1 gets a redirect. Every page and query needs a sign-in. A panel shows an error until its store runs.

Grafana runs the queries its signed-in viewers send, so what a web page can do with your session matters:
- **Another site can't send a query or read an answer:** the session cookie is `SameSite=Strict`, and Grafana's CSRF check refuses a request whose `Origin` names another host.
- **The tab rule:** sign in, and reload or type a Grafana URL while signed in, only in a tab you opened yourself. A link from another site can plant a redirect in its tab, which Grafana follows at that tab's next signed-in load, so close such a tab.
- **Explore and alerting are off,** as the pages known to run a query their URL holds. The tab rule is the only guard against any other such page.
- **A page on another port of localhost** counts as the same site, so its requests carry your session. Don't open one you don't trust while you're signed in.

No one, `admin` included, can install a plugin, or publish a dashboard or a snapshot. Beyond its plugin, Grafana downloads nothing and reports no usage.

It reads `grafana/provisioning/` only as it starts: after a change there, run `docker compose --project-directory . -f prototypes/compose.yaml --profile postgres restart grafana`.

### Stack tests

Behind the `postgresstack` tag, they check the sink, the roles, every view and panel, Grafana's sign-in and guards, and how the secrets are made. They need the `postgres` profile up, without the Google overlay, the generator's week sent, and [ClickHouse's image](#the-clickhouse-prototype) pulled:
```sh
go test -tags postgresstack -count=1 -timeout 20m ./prototypes/postgres/
```
Without the stack they fail rather than skip, as every stack test here does. They also fail when the database was made from other SQL than `postgres/initdb/` holds now. Each run leaves 49 events under the apps `sink_test` and `sink_test_other`, which no panel shows.

## The ClickHouse prototype

The same ingest service and generator, with the events stored in ClickHouse and shown in Grafana, for comparison with the Postgres prototype.

### Run it, from a fresh shell

1. **Install Go and keep it on its version,** as steps 1 and 2 of [Run it](#run-it-from-a-fresh-shell) say, and start Docker. `docker info` should answer.
2. **Make the secrets volume, once,** as [Local passwords](#local-passwords) says.
3. **Start ClickHouse and Grafana.** First pull their images, once:
   ```sh
   docker pull clickhouse/clickhouse-server:26.8.37.168@sha256:a56702852d7c8055a021a42a3a60f49daa49e9204a949ea033e51bb327948648
   docker pull grafana/grafana:13.3.1@sha256:0615ec4fbd4072004b7d86b46ded63013a74b7d6eb1119273dd89e8fa25c13cf
   ```
   Then choose the viewer's password, as [Local passwords](#local-passwords) says, and start them:
   ```sh
   docker compose --project-directory . -f prototypes/compose.yaml --profile clickhouse up -d
   ```
   `docker compose --project-directory . -f prototypes/compose.yaml --profile clickhouse ps` should show both running. On its first start, Grafana downloads its ClickHouse plugin before it answers.
4. **Start the ingest service with the ClickHouse sink:**
   ```sh
   go run ./prototypes/cmd/clickhouse
   ```
   If it stops with `check ClickHouse:` in the error, run it again a few seconds later.
5. **Send one simulated day of events at 1x** from a second terminal: `go run ./prototypes/cmd/generator -days 1`.
6. **Open the dashboard,** **Demo scorecard (ClickHouse prototype)**, at http://localhost:3000/d/telemetry-clickhouse-scorecard?from=1793491200000&to=1794096000000. Its panels are [the Postgres prototype's](#the-database).
7. **Check every panel shows data:**
   ```sh
   go run ./prototypes/cmd/paneltime -dashboard prototypes/grafana/dashboards/clickhouse/scorecard.json -runs 1
   ```
   It prints each panel's rows and query time, and fails naming any panel with no rows.
8. **Stop** the service with Ctrl+C, then the containers with `docker compose --project-directory . -f prototypes/compose.yaml --profile clickhouse down`. Add `-v` to delete ClickHouse's data and Grafana's too.

**If the first start fails,** `docker compose --project-directory . -f prototypes/compose.yaml --profile clickhouse logs clickhouse` says why. Start again after `down -v`, as after any change under `clickhouse/initdb/`, which ClickHouse runs only on a new volume.

The sink's settings, from the environment:

| Variable | Default | Meaning |
|---|---|---|
| `CLICKHOUSE_ADDR` | `127.0.0.1:9440` | ClickHouse's native interface in TLS, as `host:port`. The host must be a name [its certificate](#clickhouses-certificate) holds: `127.0.0.1` or `localhost`. |
| `CLICKHOUSE_CA_CERT` | fetched | The certificate of the CA that signed ClickHouse's, the only one the sink trusts, from the ClickHouse container. Set it to the PEM text itself, not a path. |
| `CLICKHOUSE_INGEST_USER` | `ingest` | The user the sink inserts with. |
| `CLICKHOUSE_INGEST_PASSWORD` | fetched | Its password, from the ClickHouse container. |
| `CLICKHOUSE_DATABASE` | `telemetry` | The database that holds the `events` table. |
| `CLICKHOUSE_WRITE_TIMEOUT` | `10s` | How long one write may take. Keep twice this plus `CLICKHOUSE_INSERT_WAIT` under the service's own 30 s, or a client can get no answer. |
| `CLICKHOUSE_INSERT_BATCHES` | `100` | The most batches one insert holds: at the typical rate, about 1,000 rows, the least ClickHouse advises. |
| `CLICKHOUSE_INSERT_WAIT` | `0s` | How long the writer waits for more batches after taking one. With `0s` it takes only those already waiting. A wait delays every batch, and groups nothing for one client. |

**The integration test,** behind the `chtest` tag, checks the sink, the views, the users' grants and limits, and the dashboards through Grafana:
```sh
docker compose --project-directory . -f prototypes/compose.yaml --profile clickhouse up --detach --wait --pull never
go test -tags chtest -count=1 -timeout 20m ./prototypes/clickhouse/
```
Run it while no ingest command writes to that ClickHouse, or its counts fail. It leaves a few rows under apps named `chtest_...`, which the pipeline dashboard counts.

A run stopped by Ctrl+C or `-timeout` can leave a throwaway container behind. List what's left with `docker ps -a --filter name=-ca-test-`, and remove it with `docker rm -f -v`.

### What it stores

- **The table,** `telemetry.events`, is a ReplacingMergeTree with a row for each event: every envelope field, an absent one empty, `ingested_at`, the service's time, and `stored_at`, ClickHouse's own.
- **Times** are in UTC, to the microsecond. Only those from 1677-09-21 to 2262-04-11 are stored as sent, and only days from 1970 to 2106 are grouped as Postgres groups them.
- **The scorecard's views** match the Postgres prototype's of the same names, column for column, so [its definitions](#the-database) hold here.

| User | What it may do |
|---|---|
| `admin` | The container's own: it made the others, and the views run as it |
| `ingest` | Insert into `telemetry.events`, and nothing else |
| `grafana` | Read the scorecard views and the [pipeline views](#the-pipeline-dashboard), not the table |
| `otel_writer`, `otel_reader` | Insert into, or read, [the Collector example](#the-collector-example)'s tables |
| `kafka_setup` | Make and remove [the Kafka profile](#the-kafka-comparison-profile)'s consumers |

[Whatever SQL a viewer sends](#grafana) runs as `grafana` or `otel_reader`, so a settings profile, `grafana_reader` in `initdb/02-users.sh`, bounds each:

| Setting | Bound |
|---|---|
| `max_execution_time` | 60 s; a query may set 1 to 65 s |
| `max_memory_usage` | 1 GiB a query |
| `max_memory_usage_for_user` | 2 GiB across a user's queries, so the sink's inserts still find memory |
| `max_result_bytes` | 64 MiB a result, though one built from constants or `LowCardinality` columns can pass it |
| `max_temporary_data_on_disk_size_for_user` | 256 MiB of spill files |
| `max_concurrent_queries_for_user` | 10; Grafana opens at most 5 connections |

### Batching and delivery

- **One insert for what has queued:** the writer takes the batches waiting for it, up to `CLICKHOUSE_INSERT_BATCHES`, stores them in one INSERT, and answers each once it returns. So a 200 means stored, and a failed insert answers every batch in it with a 500.
- **Small inserts:** with the generator's one client, each insert holds one batch, about 10 events at the typical rate, so a day at 10x makes about 150,000 small parts for ClickHouse to merge. Run it with `-days 1 -clients 4` to see batches grouped.
- **Errors** name a server exception by its code and class only, since its message can quote the rows. Look it up in ClickHouse's log, as above.
- **At least once:** an insert sent again whole is dropped, if it's among the last 1,000. A batch sent again in another group, or after a restart, is stored again, until a merge keeps one row of each event.
- **Reading the table:** the views use `FINAL`, so the panels count each event once. In a query of your own, add `FINAL`, or de-duplicate on `tenant`, `app` and `id`.

## The Collector example

The ingest service's [ops metrics](#ops-metrics) through the contrib OpenTelemetry Collector into the ClickHouse prototype's ClickHouse, shown in Grafana with SQL panels.

### Run it, from a fresh shell

1. **Install Go and Docker, and make the secrets volume,** as steps 1 and 2 of [the ClickHouse prototype](#run-it-from-a-fresh-shell-2) say.
2. **Pull the images, once:**
   ```sh
   docker pull clickhouse/clickhouse-server:26.8.37.168@sha256:a56702852d7c8055a021a42a3a60f49daa49e9204a949ea033e51bb327948648
   docker pull grafana/grafana:13.3.1@sha256:0615ec4fbd4072004b7d86b46ded63013a74b7d6eb1119273dd89e8fa25c13cf
   docker pull otel/opentelemetry-collector-contrib:0.166.0@sha256:3e18fe04181de50bdd72e23ad4a4d6214b54351e63d496f1c58127cc4541ad7f
   ```
   Then choose the viewer's password, as [Local passwords](#local-passwords) says.
3. **Start the Collector, ClickHouse and Grafana:**
   ```sh
   docker compose --project-directory . -f prototypes/compose.yaml --profile collector up -d
   ```
   If a Grafana or a Collector from before you last updated the repository is running, recreate both: `docker compose --project-directory . -f prototypes/compose.yaml --profile collector up -d --force-recreate grafana collector`.
4. **Start the service exporting to the Collector,** in place of step 3 of [Run it](#run-it-from-a-fresh-shell), with the example's ops config, which holds no token and asks for `explicit` histograms:
   ```sh
   go run ./prototypes/cmd/ingest -ops-config prototypes/collector/ops-metrics.json
   ```
5. **Run the generator,** as step 4 of [Run it](#run-it-from-a-fresh-shell) does, and wait about 15 s, for the next export and the Collector's batch.
6. **Open the dashboard,** **Ingest service: ops, through the Collector**, at http://localhost:3000/d/ingest-ops-collector. `docker compose --project-directory . -f prototypes/compose.yaml --profile collector logs collector` shows a line for each export received.
7. **Stop** the service with Ctrl+C, then the Collector, `docker compose --project-directory . -f prototypes/compose.yaml --profile collector stop collector`, or every service of the profile with `down`. The metrics stay in ClickHouse's volume for about 30 days.

### What it runs

`collector/config.yaml` has one pipeline, of metrics alone. `collectorconfig_test.go` holds it to these settings, so change both together.

| Stage | What to know |
|---|---|
| Receive, over OTLP/HTTP | It has [no sign-in](#who-can-write-to-it) |
| Limit memory, to 512 MiB | It refuses new data near the limit |
| Convert, in the transform processor | It turns exponential histograms into explicit ones, [with risks](#the-conversions-risks); explicit ones pass as they are |
| Batch and write, in the ClickHouse exporter | It writes over TLS, and checks [ClickHouse's certificate](#clickhouses-certificate). It sends at 8,192 data points, or after 5 s, from a queue in memory, which a stop loses. It drops data when the queue is full, and an insert that fails for 5 minutes |

- **The exporter is alpha for metrics** at v0.166.0, so its tables may change between releases. `clickhouse/initdb/sql/04-otel.sql` makes them, from the exporter's own templates, Copyright The OpenTelemetry Authors, under the [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0).
- **For production, build your own:** the contrib image holds many components this doesn't use, and the [OpenTelemetry Collector Builder](https://opentelemetry.io/docs/collector/custom-collector/) leaves them out.

The dashboard reads those tables as `otel_reader`, for the service named `telemetry-ingest` only:

| Panel | What can mislead |
|---|---|
| Request rate by status | If the run started before the range, its first export there only sets the starting count |
| Latency of POST /v1/events | p50, p90 and p99 are only as fine as the explicit buckets, and end at 10 s |
| Share of 5xx answers | The same first export is missing |
| State | Two exports within a second show as the later one |

### The conversion's risks

- **It can lose precision:** the OpenTelemetry Specification doesn't define it, and the processor is beta for metrics at v0.166.0.
- **It rounds up:** the `upper` distribution counts each exponential bucket whole in the explicit bucket its upper bound falls in, so no request moves to a faster bucket than its own.

### Who can write to it

The receiver has no sign-in. Every process on this machine, every container on the Compose network, or on Docker Desktop every container at all, and a web page that rebinds its own name to 127.0.0.1 can send it metrics.

Such a writer can name itself `telemetry-ingest`, so the panels show requests or a state the service never sent, and can fill ClickHouse's disk. Stop the Collector when it isn't in use.

### Stack tests

Behind the `collectorstack` tag, they send the Collector metrics in both histogram formats, and check the rows, every panel, the two users' grants, and that it leaks no password:
```sh
docker compose --project-directory . -f prototypes/compose.yaml --profile collector up --detach --wait
go test -tags collectorstack -count=1 ./prototypes/ingest/
```
- Run them while no ingest command exports to the Collector: its rows would pass for the tests'.
- After any change under `clickhouse/initdb/`, run `docker compose --project-directory . -f prototypes/compose.yaml --profile clickhouse --profile collector down -v` first.
- Each run leaves a few rows, most under `telemetry-ingest`, some of them 20 days back.
- A run stopped by Ctrl+C or `-timeout` can leave a throwaway container behind. List it with `docker ps -a --filter name=-ca-test-`, and remove it with `docker rm -f -v`.

## The Kafka comparison profile

A comparison: Kafka between the ingest service and the ClickHouse prototype's ClickHouse. The service acknowledges a batch once Kafka holds it, and ClickHouse reads the topic into `telemetry.events` at its own pace.

### Run it, from a fresh shell

1. **Install Go and Docker, and make the secrets volume,** as steps 1 and 2 of [the ClickHouse prototype](#run-it-from-a-fresh-shell-2) say.
2. **Give Docker's VM 6 GB of memory,** in Docker Desktop's resource settings. ClickHouse and Grafana took about 3.17 GiB, and Kafka up to 718 MiB.
3. **Pull the images, once:**
   ```sh
   docker pull apache/kafka:4.4.0@sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f
   docker pull clickhouse/clickhouse-server:26.8.37.168@sha256:a56702852d7c8055a021a42a3a60f49daa49e9204a949ea033e51bb327948648
   docker pull grafana/grafana:13.3.1@sha256:0615ec4fbd4072004b7d86b46ded63013a74b7d6eb1119273dd89e8fa25c13cf
   ```
   Then choose the viewer's password, as [Local passwords](#local-passwords) says.
4. **Start Kafka, ClickHouse, the consumer's setup and Grafana:**
   ```sh
   docker compose --project-directory . -f prototypes/compose.yaml --profile kafka up -d
   ```
   Don't use `--wait`, which exits 1 here, since `kafka-setup` exits once it's done. `docker compose --project-directory . -f prototypes/compose.yaml --profile kafka logs kafka-setup` ends with `kafka-setup: done` once ClickHouse's consumer is made.
5. **Start the ingest service with the Kafka sink:**
   ```sh
   go run ./prototypes/cmd/kafka
   ```
   If it stops with `check Kafka:` in the error, run it again a few seconds later.
6. **Send one simulated day of events at 1x** from a second terminal: `go run ./prototypes/cmd/generator -days 1`. Watch them on [the pipeline dashboard](#the-pipeline-dashboard), http://localhost:3000/d/telemetry-kafka-pipeline. [The ClickHouse prototype's dashboard](http://localhost:3000/d/telemetry-clickhouse-scorecard?from=1793491200000&to=1794096000000) shows them a little later.
7. **Stop** the service with Ctrl+C, then the containers with `docker compose --project-directory . -f prototypes/compose.yaml --profile kafka down`. The topic stays in the `kafka-data` volume until `down -v`, which deletes ClickHouse's and Grafana's data too.

**Never run `cmd/clickhouse` and `cmd/kafka` at once:** both write `telemetry.events`. Until it stops, ClickHouse keeps dialing Kafka, so to go back to the plain `clickhouse` profile, run step 7's `down` first, or `docker compose --project-directory . -f prototypes/compose.yaml --profile clickhouse up -d --force-recreate clickhouse`.

The sink's settings, from the environment:

| Variable | Default | Meaning |
|---|---|---|
| `KAFKA_ADDR` | `127.0.0.1:9092` | The broker, as an IP address and port. The connection is unencrypted, so keep it on the loopback address. |
| `KAFKA_INGEST_PASSWORD` | fetched | The `ingest` user's password, from the Kafka container. |
| `KAFKA_WRITE_TIMEOUT` | `10s` | How long one write may take, at least `1s`. Keep it under the service's own 30 s. While Kafka is down, a batch also waits out the writes ahead of it, so with several `-clients` one can get no answer. |

### Delivery

- **A 200** means Kafka has acknowledged each of the batch's events, one record each. ClickHouse hasn't read them yet, and a crash can still lose them, as [Its limits](#its-limits) says.
- **After a 500, send the batch again.** Some or all of it may be in Kafka all the same; sending it again stores what was lost, and the scorecard counts a copy once.

### What it runs

- **Kafka 4.4.0,** one node, configured by `kafka/server.properties`. It listens on 127.0.0.1:9092 for the host and on `kafka:19092` for ClickHouse, each with a password, over an unencrypted connection.
- **One topic,** `telemetry.events.v1`, with one partition. The user `ingest` may only write to it. `clickhouse` may read it, in its consumer group, `clickhouse-telemetry-events`, or a [replay's](#drills).
- **ClickHouse's consumer,** which the `kafka-setup` service makes on every `up`: a Kafka table, `kafka_ingest.events_queue`, and a view that inserts what it reads into `telemetry.events`. ClickHouse forgets both when it stops.
- **Dead letters:** a record ClickHouse can't read becomes a row of `system.dead_letter_queue`, kept 30 days, and the next is read.

### The pipeline dashboard

**Kafka pipeline (Kafka comparison profile)**, in the folder `kafka`, opens on the last 30 minutes and refreshes every 10 s.

| Panel | What it shows | What can mislead |
|---|---|---|
| Consumers by partition | Each consumer's `lag`, the records past its last commit, with its last poll, commits and errors. `replay_queue` is a replay's | While events keep arriving the lag never settles at 0: ClickHouse commits only every 7.5 s |
| Time since the last stored row | How long ago ClickHouse stored a row | It grows when no events are sent, too |
| Duplicates waiting for a merge | Copies a merge will remove | The scorecard already counts each event once |
| End-to-end delay | `stored_at` minus `ingested_at`: the median, the 99th percentile and the most | They're two clocks, Docker's VM's and the host's |
| Rows stored a minute | Rows by the minute they were stored | A merge keeps the copy stored last, so the earlier minute loses its row |
| Dead letters a minute | Records a Kafka table couldn't read | Nothing else shows an accepted event that ClickHouse can't store |
| Consumers' latest errors | Each consumer's 10 latest, newest first | An old error can stay listed after a recovery |

### Drills

Each starts with the profile up, `cmd/kafka` running and the pipeline dashboard open. Two of them read ClickHouse as its admin, through this function, which keeps the password inside the container:
```sh
ch_admin() {
  docker compose --project-directory . -f prototypes/compose.yaml --profile kafka exec -T clickhouse \
    bash -c 'export CLICKHOUSE_PASSWORD="$(cat /run/secrets/admin)"; exec clickhouse client "$@"' ch_admin "$@"
}
```

- **Outage:** send a day slowly, `go run ./prototypes/cmd/generator -days 1 -start 2026-11-02 -pace 5`, which takes about 32 minutes. A minute in, stop ClickHouse:
  ```sh
  docker compose --project-directory . -f prototypes/compose.yaml --profile kafka stop clickhouse
  ```
  The generator still gets a 200 for each batch: Kafka holds them. The dashboard answers nothing, since Grafana reads ClickHouse. A few minutes later, start ClickHouse and its consumer again:
  ```sh
  docker compose --project-directory . -f prototypes/compose.yaml --profile kafka up -d --pull never
  ```
  The lag of `events_queue` falls as ClickHouse reads the backlog, and End-to-end delay shows the outage's length. A 10x typical day, 1,500,407 events, was all in the table within 76 s of the `up`.
- **Replay:** read the whole topic again into a scratch table, `telemetry.events_replay`:
  ```sh
  docker compose --project-directory . -f prototypes/compose.yaml --profile kafka run --rm --pull never --no-deps kafka-setup replay
  ```
  Once the lag of `replay_queue` is 0, compare the two tables:
  ```sh
  ch_admin --query "SELECT (SELECT count() FROM telemetry.events FINAL), (SELECT count() FROM telemetry.events_replay FINAL)"
  ```
  They match unless some rows came from `cmd/clickhouse`, or are older than what the topic keeps. Then remove the replay:
  ```sh
  docker compose --project-directory . -f prototypes/compose.yaml --profile kafka run --rm --pull never --no-deps kafka-setup remove-replay
  ```
- **Duplicate:** restart `cmd/kafka`, which forgets the ids it saw, and send the same day again, `go run ./prototypes/cmd/generator -days 1`. Each event is stored a second time. Duplicates waiting for a merge counts the copies until they merge, while the scorecard's numbers don't move.
- **Poison:** produce a record that isn't an event, as Kafka's admin, inside its container. `MSYS_NO_PATHCONV=1` is for Git Bash; other shells ignore it:
  ```sh
  printf '%s\n' 'not an event' | MSYS_NO_PATHCONV=1 docker compose --project-directory . -f prototypes/compose.yaml --profile kafka exec -T -e KAFKA_HEAP_OPTS=-Xmx256m kafka \
    /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server 127.0.0.1:9094 --topic telemetry.events.v1
  ```
  Dead letters a minute shows it within about 7.5 s, and later events still arrive. Read it, its text included, with `ch_admin --query "SELECT * FROM system.dead_letter_queue ORDER BY event_time DESC LIMIT 1 FORMAT Vertical"`.

### Its limits

- **The size cap:** the topic keeps 7 days, up to 2 GiB, then deletes its oldest 64 MiB, read or not. A ClickHouse outage longer than the cap holds loses events already answered 200. A 10x typical week takes about 0.83 GiB, at 84 B an event, and a 10x lean week about 0.30 GiB.
- **A crash of Docker's VM,** or of the machine, loses what Kafka acknowledged but hadn't reached the disk. How much hasn't been measured.
- **While Kafka is down,** ClickHouse's error log fills with Kafka lines, about 96 in 2 minutes. The consumer rejoins by itself.
- **After ClickHouse restarts,** nothing reads the topic until the next `--profile kafka up`. The events wait in Kafka.
- **After a change to `kafka/kafka-setup.sh` or `clickhouse/config.d/kafka-statistics.xml`,** restart ClickHouse with `docker compose --project-directory . -f prototypes/compose.yaml --profile kafka restart clickhouse`, then run `up -d`.
- **After a change to `kafka/start-kafka.sh` or `kafka/server.properties`,** recreate Kafka with `docker compose --project-directory . -f prototypes/compose.yaml --profile kafka up -d --force-recreate kafka`.
- **The broker's heap,** `KAFKA_HEAP_OPTS`, is 512 MiB: at most 180 MiB stayed in use after each garbage collection while the generator's weeks ran.

### Kafka or the group commit

What Kafka adds to the ClickHouse sink's own grouping, and what it costs, on a 1x typical day, 150,068 events in 15,000 batches from 4 clients, `go run ./prototypes/cmd/generator -days 1 -rate typical -clients 4`, each path run alone from new volumes:

| | The ClickHouse sink, grouping what has queued | Kafka in front |
|---|---|---|
| A 200 means | The batch is stored | One broker holds the batch in memory; ClickHouse reads it later |
| ClickHouse is down | Each batch gets a 500, for the client to send again | Each batch gets a 200, and Kafka holds the backlog up to its size cap |
| A record ClickHouse can't store | Its batch gets a 500 | The client has its 200; only the pipeline dashboard shows the dead letter |
| The day's run | About 107 s | About 33 s, and every row stored about 10 s after the last 200 |
| Inserts | 7,500, of 20 rows each on average, with 1,788 merges | 5, of 30,014 rows each on average, with no merge |
| Delay, `stored_at` minus `ingested_at` | Median 17 ms, 99th percentile 29 ms, most 64 ms | Median 4.4 s, 99th percentile 8.4 s, most 8.7 s |
| Copies | An insert sent again whole is dropped; others wait for a merge | Every redelivery waits for a merge |
| Peak memory | ClickHouse 781 MiB and Grafana 267 MiB: 1,044 MiB in all | ClickHouse 299 MiB, Kafka 596 MiB and Grafana 264 MiB: 1,157 MiB in all |
| To run | Nothing more | A broker, its users and ACLs, the topic's disk, and a lag to watch |

### When not to use Kafka

- **A small deployment, or a machine short of memory:** a broker costs memory and adds a way to fail, since a full broker disk answers every upload with a 500.
- **Counting that must be exact without `FINAL`,** such as an invoice: each redelivered copy counts until a merge. Keep such records in the app's own database.
- **When a failure must be loud:** a dead letter's client has its 200, and a stalled consumer freezes the dashboards while the service says `ready`. Someone must watch both.
- **Erasure:** the topic keeps events for 7 days, so a replay brings back those the table deleted.

### Stack tests

Behind the `kafkastack` tag, they send the generator's week through Kafka, and check what arrives, the ACLs, the dashboard, the drills, and recovery after each store stops. With step 4's services up, wait for Grafana, then run them:
```sh
docker compose --project-directory . -f prototypes/compose.yaml --profile kafka up --detach --wait --pull never grafana
go test -tags kafkastack -count=1 -timeout 30m ./prototypes/kafka/
```
- Run them when nothing else uses this checkout's stack, and no ingest command runs: they stop Kafka and ClickHouse in turn, and bring the profile up again.
- A run stopped by Ctrl+C or `-timeout` can leave its replay: remove it as the replay drill does.
- They leave the week's events, in a random week of 2000 to 2019, and a few rows under apps named `kafkastack_...`.
- After any change under `clickhouse/initdb/`, run `docker compose --project-directory . -f prototypes/compose.yaml --profile clickhouse --profile collector --profile kafka down -v` first.

## Comparing ClickHouse with Postgres

Query times and on-disk sizes, measured the same way for both stores on the same events. The note records numbers only and makes no recommendation.

### Method

A later comparison run uses this method, and writes the bulk loaders it needs.

1. **Generate each week once into hour files,** one directory per load. For each load, start the service in one terminal, send the week from a second, then stop the service with Ctrl+C:
   ```sh
   go run ./prototypes/cmd/ingest -data prototypes/data/week-1x
   go run ./prototypes/cmd/generator -seed 1 -rate typical -days 7 -load 1

   go run ./prototypes/cmd/ingest -data prototypes/data/week-10x
   go run ./prototypes/cmd/generator -seed 1 -rate typical -days 7 -load 10
   ```
   That's about 1.05 million events at 1x and 10.5 million at 10x. The 10x files take about 6 GB: check first, with `df -h .`, that at least 15 GB is free.
2. **Load the same hour files into each store,** on new volumes, through its own sink, with a bulk loader that makes large inserts and reads the files as [the ingest service](#the-ingest-service) says. Then delete them.
3. **Settle each store** before anything is timed. ClickHouse finishes its merges, then merges every part into one:
   ```sh
   ch_admin() {
     docker compose --project-directory . -f prototypes/compose.yaml --profile clickhouse exec -T clickhouse \
       bash -c 'export CLICKHOUSE_PASSWORD="$(cat /run/secrets/admin)"; exec clickhouse client "$@"' ch_admin "$@"
   }
   wait_for_merges() {
     until [ "$(ch_admin --query "SELECT count() FROM system.merges WHERE database = 'telemetry'")" = 0 ]; do
       sleep 5
     done
   }
   wait_for_merges
   ch_admin --query "OPTIMIZE TABLE telemetry.events FINAL SETTINGS optimize_throw_if_noop = 1"
   wait_for_merges
   ```
   For Postgres, in its container, as the database's superuser:
   ```sql
   VACUUM (ANALYZE) telemetry.events;
   ```
4. **Time each panel's query,** with only that store's profile running and no dashboard open: one warm-up, then the median of 10 runs, through Grafana.
   ```sh
   go run ./prototypes/cmd/paneltime \
     -dashboard prototypes/grafana/dashboards/clickhouse/scorecard.json -from 2026-11-01 -to 2026-11-08 -runs 10
   ```
   For Postgres, pass `prototypes/grafana/dashboards/postgres/scorecard.json`. Each number holds Grafana's time and Docker's port forwarding too, the same for both; ClickHouse's own is `query_duration_ms` in `system.query_log`. On Windows, differences under about 1 ms don't show.
5. **Measure each store's size on disk,** in that settled state. `row_count` should equal the number of events in the hour files.
   - **ClickHouse:** the table's active parts.
     ```sh
     ch_admin --multiquery <<'SQL'
     SELECT sum(rows) AS row_count, sum(bytes_on_disk) AS disk_bytes, formatReadableSize(disk_bytes) AS on_disk
     FROM system.parts
     WHERE database = 'telemetry' AND table = 'events' AND active
     FORMAT Vertical;
     SQL
     ```
     Report it with and without `stored_at`, a column Postgres's table lacks:
     ```sh
     ch_admin --query "SELECT sum(column_bytes_on_disk) FROM system.parts_columns WHERE database = 'telemetry' AND table = 'events' AND column = 'stored_at' AND active"
     ```
   - **Postgres:** the table's heap, indexes and TOAST table, without the write-ahead log.
     ```sql
     SELECT count(*) AS row_count,
       pg_total_relation_size('telemetry.events') AS disk_bytes,
       pg_size_pretty(pg_total_relation_size('telemetry.events')) AS on_disk
     FROM telemetry.events;
     ```
6. **Record the machine** the numbers came from: its CPU, memory, disk, and Docker Desktop's limits.

**Why hour files:** a 10x week down the live path would take about 27 hours. With one client, on one machine (4 cores and 8 threads, with Docker Desktop on WSL 2), the first runs stored about 11 batches a second in ClickHouse at the typical rate, and 34 at the lean rate, against about 280 into hour files while another load was running. The quickstart's week, timed later, went faster into both.

### At 1x

Pending: the machine, the median query time of each of [the scorecard's panels](#the-database), and the size on disk, for each store.

### At 10x

Pending, the same.

## Adding a prototype

- **A sink** implements `ingest.SinkCloser`, and takes its settings from environment variables, each password in a `*_PASSWORD` one of its own. It connects from those parts, never through a URL or DSN that holds the password, which an error can quote in a log.
  - `Write` is called from one goroutine, and a batch is acknowledged once it returns. It must bound its own time, return soon after its context is cancelled, and release what it holds with `defer`.
  - A database's also implements `ingest.DatabaseSink`, so its writes are timed, with a compile-time check, `var _ ingest.DatabaseSink = (*Sink)(nil)`. One that stores several batches in a write implements `ingest.GroupingSink`.
- **A command,** `prototypes/cmd/<prototype>/main.go`, calls `ingest.Run` with a function that opens the sink, and fetches its password with a `secrets.Secret`. Copy `cmd/ingest/main.go`'s `//go:debug x509sslcertoverrideplatform=0` line, above the package clause with a blank line after it. `go list -f '{{.DefaultGODEBUG}}' ./prototypes/cmd/<prototype>` should print `x509sslcertoverrideplatform=0`.
- **Its services** go in `compose.yaml`, under the prototype's own profile. `compose_test.go`, `secretsvolume_test.go` and `provisioning_test.go` check them:
  - **The image** is pinned by tag and digest, scanned, then pulled by hand, with `pull_policy: never`. Ports are published on 127.0.0.1 only, and `logging:` caps the log.
  - **Passwords:** add each to `secrets/make-secrets.sh`, in a folder named for the service, which mounts that folder alone, read-only, at `/run/secrets`, and waits for the `secrets` service. Never put one in a variable or a `.env` file.
  - **Keys, commands, entrypoints and mounts** are only those `provisioning_test.go` lists, in `otherServiceKeys`, `serviceCommands`, `serviceEntrypoints`, `mountKeys` and `topLevelKeys`. A service binds only its own folder, read-only, such as `./prototypes/postgres/initdb:/docker-entrypoint-initdb.d:ro`.
  - **Before adding to one of those lists,** check that it shares nothing with the host, or with Grafana, which holds the passwords it reads the stores with.
  - **A service that dials another with a password** sets `dns_opt` `ndots:1` and `dns_search` `.`, so Docker never asks the host's resolver for that name.
- **Grafana** is one service for every prototype. Add your profile to its `profiles:`, and any plugin it doesn't bundle to `GF_PLUGINS_PREINSTALL_SYNC`, as `plugin_id@version`, pinned and scanned. `grafanaServiceKeys`, `grafanaEnvironment` and `grafanaMounts` list what else it may set and mount.
- **Its datasource** is `grafana/provisioning/datasources/<prototype>.yaml`, plain block YAML with no anchor, tag, flow collection, escape or byte order mark, and a `name` and `uid` no other has. A value it reads with `$__file{...}` is a file `make-secrets.sh` always makes, since Grafana stops on one it can't read.
- **Its dashboards** are JSON in `grafana/dashboards/<prototype>/`, which becomes a Grafana folder of that name.
- **SQL in `postgres/initdb/`** is named such as `04-retention-policy.sql`: an unused two-digit number under 90, then lower-case letters, digits and hyphens. The folder holds nothing else.
