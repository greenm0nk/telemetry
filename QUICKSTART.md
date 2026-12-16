# Quickstart

Run one option on your machine, and look at what it stores. The [README](README.md) says what each option is, and `prototypes/README.md` has every setting.

## Pick an option

The hour files need only Go, so start there if you aren't sure.

| Option | What it needs | Docker VM memory | Disk |
|---|---|---|---|
| [Hour files](#hour-files) | Go | No Docker | 56 MiB of files |
| [Postgres](#postgres) | Go, Docker | 4 GB, with room to spare | 2.7 GB of images, 0.2 GB of data |
| [ClickHouse](#clickhouse) | Go, Docker | 4 GB at least, 6 GB to be comfortable | 3.2 GB of images, up to 3.3 GB of data |
| [Ops metrics on the local Prometheus](#ops-metrics-on-the-local-prometheus) | Go, Docker | 4 GB, with room to spare | 2.4 GB of images, 0.1 GB of data |
| [The Collector example](#the-collector-example) | Go, Docker | ClickHouse's, plus up to 512 MiB | 3.8 GB of images; data not measured |
| [Kafka](#kafka) | Go, Docker | 6 GB | 3.9 GB of images, up to 2 GiB for Kafka's topic, and ClickHouse's data |
| [Google sign-in](#google-sign-in) | A Google account, and any option that starts Grafana | Nothing more | Nothing more |

The figures are for the week of events each section sends. Memory was measured with containers capped as a Docker VM of that size would cap them, not on real VMs. Disk leaves out Go and Docker themselves.

Run one option at a time: each starts the ingest service on port 8080. The other ports, all on 127.0.0.1 too, are Grafana's 3000, Postgres's 5432, ClickHouse's 9440, Prometheus's 9090, the Collector's 4318 and Kafka's 9092.

## Install

**Supported platforms:** Windows on x86-64, macOS on Intel or Apple silicon, and Linux on x86-64 or 64-bit ARM (for ClickHouse, an ARM chip that meets [its requirements](https://hub.docker.com/r/clickhouse/clickhouse-server)).

You need Go 1.27.5, Git and, for the options that use it, Docker Engine 29.9.3 or later with Compose 5.7.0 or later: `docker version` and `docker compose version` show them. Don't use an older Docker: on Linux, some let other machines on your network reach ports published on 127.0.0.1. Download Go from https://go.dev/dl/, and check its SHA-256 against that page.

- **Windows:** Go's `go1.27.5.windows-amd64.msi`; [Git for Windows](https://git-scm.com/install/windows), whose Git Bash runs the commands below; [Docker Desktop](https://docs.docker.com/desktop/setup/install/windows-install/), with the WSL 2 backend.
- **macOS:** Go's `.pkg` for your chip, `darwin-arm64` or `darwin-amd64`; [Git](https://git-scm.com/install/mac); [Docker Desktop](https://docs.docker.com/desktop/setup/install/mac-install/) for your chip.
- **Linux:** Go's `.tar.gz` for your chip, installed as [Go's install page](https://go.dev/doc/install) shows; Git; [Docker Engine](https://docs.docker.com/engine/install/) with the [Compose plugin](https://docs.docker.com/compose/install/linux/), and Docker's [post-installation steps](https://docs.docker.com/engine/install/linux-postinstall/) to run `docker` without `sudo`.

Give Docker's VM the memory your option needs. In Docker Desktop, that's **Settings** > **VM resources** > **Advanced**, **Memory limit**. On Windows with WSL 2, it's `memory` in `.wslconfig` ([WSL's settings](https://learn.microsoft.com/en-us/windows/wsl/wsl-config)), then `wsl --shutdown`.

Clone this repository, and run every command below from its root. **On Windows, clone it under your user folder** (`%USERPROFILE%`): elsewhere, other accounts may be able to change the code you run, and that code can read every password here. To check a folder, run `icacls <folder>` in PowerShell: every entry but you, `SYSTEM` and `Administrators` should end in `(R)` or `(RX)`.

On every change, CI runs this page's commands on Linux on x86-64: the Go install, the hour files, Postgres, and the ops metrics on the local Prometheus. It leaves out the ClickHouse week, the Collector example, Kafka and Google sign-in. On Windows, and on macOS on Apple silicon, it runs the Go install, the build and the tests that need no Docker.

## Set up Docker, once

Skip this for the hour files.

1. Create the volume where Docker keeps the local passwords, which it makes itself. It's named after your clone's folder, plus `-secrets`. For a clone in `telemetry/`:
   ```sh
   docker volume create telemetry-secrets
   ```
   A second clone needs a folder of another name, or it shares the first one's passwords, data and containers.
2. Pull Grafana's image. Compose never pulls one itself, so each option below starts with a pull of its own:
   ```sh
   docker pull grafana/grafana:13.3.1@sha256:0615ec4fbd4072004b7d86b46ded63013a74b7d6eb1119273dd89e8fa25c13cf
   ```
3. Choose the password you'll sign in to Grafana with, as `viewer`: at least 4 characters, and used nowhere else.
   ```sh
   bash prototypes/secrets/set-password.sh viewer
   ```
   It asks twice, showing nothing, then prints `Saved the viewer's password. Sign in to Grafana as viewer.` To change it later, run it again, then the restart command it prints if Grafana is running.

## Hour files

Start the ingest service in one terminal:

```sh
go run ./prototypes/cmd/ingest
```

When it logs `ingest listening`, send a week of the demo app's events from a second terminal:

```sh
go run ./prototypes/cmd/generator -days 7
```

It takes under a minute, and ends with `accepted=104445 duplicates=0`. The events land in `prototypes/data/`, in a file for each hour of arrival.

Every option below works the same way: start its service in one terminal, then send the week, with the same command, from another. Stop the last option's service first, since they share a port.

**To watch events arrive live,** leave out `-days 7`: the generator then sends events dated now until you press Ctrl+C. Watch [the ops metrics](#ops-metrics-on-the-local-prometheus), or for ClickHouse or Kafka, http://localhost:3000/d/telemetry-kafka-pipeline.

## Postgres

```sh
docker pull postgres:18.7-trixie@sha256:64c8b0d31e4ab6ea665e8426ea406a94bf52de3c05b3a4a8bf713704eefa9328
docker compose --project-directory . -f prototypes/compose.yaml --profile postgres up --detach --wait
```

```sh
go run ./prototypes/cmd/postgres
```

[Send the week](#hour-files), which takes 3 to 12 minutes. Then open [that week's scorecard](http://localhost:3000/d/telemetry-postgres-scorecard?from=1793491200000&to=1794096000000), and sign in as `viewer`.

## ClickHouse

```sh
docker pull clickhouse/clickhouse-server:26.8.37.168@sha256:a56702852d7c8055a021a42a3a60f49daa49e9204a949ea033e51bb327948648
docker compose --project-directory . -f prototypes/compose.yaml --profile clickhouse up --detach --wait
```

```sh
go run ./prototypes/cmd/clickhouse
```

[Send the week](#hour-files), which takes 15 to 19 minutes. Then open [that week's scorecard](http://localhost:3000/d/telemetry-clickhouse-scorecard?from=1793491200000&to=1794096000000).

## Ops metrics on the local Prometheus

This shows the service's own health, not the events. It's the hour files' service, sending its metrics to Prometheus:

```sh
docker pull prom/prometheus:v3.13.5@sha256:aafa9d694e6a883c02db516d9f6e5b84e14195f49a2a6456a4cca815edda72b9
docker compose --project-directory . -f prototypes/compose.yaml --profile prometheus up --detach --wait
```

```sh
go run ./prototypes/cmd/ingest -ops-config prototypes/prometheus/ops-metrics.json
```

[Send the week](#hour-files), wait over 10 s, and send it again: the service exports every 10 s, and the rate panels show what changed between two exports. Then open http://localhost:3000/d/ingest-ops.

Every service on this page takes `-ops-config`, so you can watch any store this way.

## The Collector example

Pull ClickHouse's image, as for [ClickHouse](#clickhouse), then the Collector's:

```sh
docker pull otel/opentelemetry-collector-contrib:0.166.0@sha256:3e18fe04181de50bdd72e23ad4a4d6214b54351e63d496f1c58127cc4541ad7f
docker compose --project-directory . -f prototypes/compose.yaml --profile collector up --detach --wait
```

```sh
go run ./prototypes/cmd/ingest -ops-config prototypes/collector/ops-metrics.json
```

[Send the week](#hour-files), wait about 15 s for the service's next export, and open http://localhost:3000/d/ingest-ops-collector.

## Kafka

Give Docker's VM 6 GB. Pull ClickHouse's image, as for [ClickHouse](#clickhouse), then Kafka's:

```sh
docker pull apache/kafka:4.4.0@sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f
docker compose --project-directory . -f prototypes/compose.yaml --profile kafka up -d
```

It's `-d` here, not `--wait`, which fails when the profile's setup step finishes and exits.

Never run this service while ClickHouse's is running: both fill the same table, so it would get every event twice.

```sh
go run ./prototypes/cmd/kafka
```

[Send the week](#hour-files), which takes a few minutes, and watch it arrive at http://localhost:3000/d/telemetry-kafka-pipeline. [ClickHouse's own dashboard](http://localhost:3000/d/telemetry-clickhouse-scorecard?from=1793491200000&to=1794096000000) shows the same events.

## Google sign-in

An add-on for any option that starts Grafana. First make a Google client of the **Personal** type: `prototypes/README.md`, "Google sign-in", has the steps. [Its page](docs/google-sign-in.md) says what it changes.

Set the client's ID, its secret and your email. Run each line alone; the first two show nothing as you paste:

```sh
read -rs GOOGLE_ID; printf '%s' "$GOOGLE_ID" | docker compose --project-directory . -f prototypes/compose.yaml -f prototypes/compose.google.yaml run --rm -T --no-deps secrets set google-client-id; unset GOOGLE_ID
read -rs GOOGLE_SECRET; printf '%s' "$GOOGLE_SECRET" | docker compose --project-directory . -f prototypes/compose.yaml -f prototypes/compose.google.yaml run --rm -T --no-deps secrets set google-client-secret; unset GOOGLE_SECRET
read -r GOOGLE_EMAIL; printf '%s' "$GOOGLE_EMAIL" | docker compose --project-directory . -f prototypes/compose.yaml -f prototypes/compose.google.yaml run --rm -T --no-deps secrets set google-email; unset GOOGLE_EMAIL
```

Start your option's profile with both Compose files, and give both to every later command, `down` included. With Kafka, use `up -d`. For Postgres:

```sh
docker compose --project-directory . -f prototypes/compose.yaml -f prototypes/compose.google.yaml --profile postgres up --detach --wait
```

Grafana's sign-in page then offers **Sign in with Google**.

## Stop

Stop the service with Ctrl+C, and wait for `ingest stopped`. If Git Bash on Windows ends it without that line, run the service from PowerShell instead.

Then stop the containers, with the profile you started: `docker compose --project-directory . -f prototypes/compose.yaml --profile postgres down`. That keeps the data. Add `-v` to delete it; the passwords stay either way.

## If something goes wrong

- **`up` can't find a volume or an image.** Create the volume it names, which follows your clone's folder, or run the option's pull.
- **`up` can't use port 5432, or the Postgres service stops with `connect: connection failed`.** If another Postgres holds 5432, give this one another port in every terminal, as `prototypes/README.md` says, then run `up` and the service again.
- **The service stops with `check ClickHouse:` or `check Kafka:`.** The store isn't ready yet. Run the service again a few seconds later.
- **`up --wait` says Grafana is unhealthy.** Five wrong passwords lock an account for 5 minutes, so wait, and run it again. If `docker compose --project-directory . -f prototypes/compose.yaml logs grafana` still shows `admin's password was refused`, see the next point.
- **A store or Grafana refuses its password** (`SQLSTATE 28P01` from Postgres, `server exception 516` from ClickHouse). If you moved Postgres to another port, set `TELEMETRY_PG_ADDR` in this terminal too, as `prototypes/README.md` says. Otherwise its data is older than the passwords' volume: run `down -v` with its profile, which deletes the data, and start again.
