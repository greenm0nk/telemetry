# Design overview

One ingest service takes every event, and one generator sends the same events whatever you run, so you can compare the options fairly. They run on one machine, by default with every port open only on 127.0.0.1.

## How the options fit together

```mermaid
flowchart LR
  gen["Event generator"] -->|"batches of events"| svc["Ingest service"]
  subgraph events["Product events: one store per run"]
    hf[/"Hour files"/]
    pg[("Postgres")]
    topic[["Kafka topic"]]
    ch[("ClickHouse")]
  end
  subgraph ops["Ops metrics: off, or one target per run"]
    col["OpenTelemetry Collector"]
    prom[("Prometheus")]
  end
  svc --> hf
  svc --> pg
  svc --> ch
  svc --> topic
  topic --> ch
  svc -.-> col
  svc -.-> prom
  col -.-> ch
  pg --> graf["Grafana"]
  ch --> graf
  prom -.-> graf
```

On every page, a rectangle is a program, a cylinder a store, a double-edged box a topic and a slanted box files. Solid arrows carry product events, and dotted ones the service's own metrics.

The ingest service and the generator are Go programs that run on your machine. Grafana, the Collector and the local stores run in Docker, from `prototypes/compose.yaml`, with a profile for each option and every image pinned by its digest.

## The event envelope

A client sends a batch, gzip-compressed, to `POST /v1/events`. `prototypes/envelope/envelope.go` defines it:

- **The header** says what's true of the whole batch: the app and its version, the environment, the platform, the tenant, the consent state, and whether the events link to a person. Device details are meant to be coarse, such as a low, mid or high tier.
- **Each event** has an ID made on the device, a name such as `task_completed`, its time, a sample rate, and only the extra fields listed for that name.

If any part breaks a rule, the service rejects the whole batch, with an answer that names the rule. It never reads the client's IP address, and it stores only the envelope's own fields.

It doesn't check everything yet: the environment, the device details and the consent state are stored as the client sent them.

The generator's events carry no user or install ID, so every dashboard counts events, not people.

## At-least-once delivery

A 200 means the batch is stored, or, with Kafka, that Kafka holds it. After a 408 or a 500, the client should send it again. So the service can get an event twice, and it drops repeats in two places:

- **In memory,** by event ID within a tenant and app, for at least 48 hours and up to 2 million IDs. A restart forgets them all.
- **In the store,** for the repeats that get past that. Postgres skips them, by its key. ClickHouse keeps copies until it merges them, and counts each event once when a query asks with `FINAL`. Hour files keep both, for their reader to drop.

No option waits for the disk before its 200, so a crash of the machine or a power cut can lose the last batches.

## Raw events are kept

Every store keeps each accepted event whole, and the dashboards compute their numbers when they're read. That costs storage and query time, and in return you can:

- add a metric, or correct one, over events you already have;
- split a total by a field nobody planned for;
- load the same events into another store.

## Least privilege

- **The service** can add events to a database, and can't read, change or delete them.
- **The dashboards** can read the views made for them, and not the raw events.
- **Passwords** are made inside Docker and kept in a volume of their own. Each container sees only those it needs, and none is in a file on your machine.
- **Grafana** needs a sign-in for every page and query, as `viewer`, who can see every dashboard and change none.

These limits guard against mistakes, not against a hostile program on the same machine. [SECURITY.md](../SECURITY.md) lists what they leave open.

## Product events and ops metrics stay apart

**Product events** say what happened in an app. They're checked, de-duplicated and kept raw. **Ops metrics** say how the ingest service is doing. They can bear some loss, so they never go through the event pipeline, and they hold nothing from an event or a client. A metrics store that's down doesn't stop events being stored.

## Which one fits

| Option | Fits when | What it costs you |
|---|---|---|
| [Hour files](hour-files.md) | You want the raw record before you choose a store, or no database at all | No queries without a loader; readers drop repeats themselves |
| [Postgres](postgres.md) | You run Postgres already, and volumes are modest | Dashboards slow down as events pile up |
| [ClickHouse](clickhouse.md) | Dashboards scan many events | More memory; queries must ask for each event once |
| [Kafka](kafka.md), in front of ClickHouse | Clients must get a 200 even while the store is down, traffic comes in spikes, the store needs to read at its own pace, or reading has to scale | A broker to run and watch, and seconds of delay; often not worth it |
| [Ops metrics](ops-metrics.md) on the local Prometheus, the default | You want to see the service's own health | A store to run, with no sign-in |
| [The Collector example](collector.md) | You want the metrics in ClickHouse, or to see a Collector at work | A Collector to run, with no sign-in |
| [Google sign-in](google-sign-in.md) | You'd rather sign in to Grafana with Google | A Google client to set up, and looser cookies |

Each run stores its events in one place and can send its metrics to one. Any store goes with any metrics target.
