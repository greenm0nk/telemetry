# ClickHouse

The same events, scorecard and dashboard as the [Postgres](postgres.md) prototype, in ClickHouse, a columnar store: it keeps each column apart, compressed, so a query reads only the columns it names. [Run it](../QUICKSTART.md#clickhouse).

```mermaid
flowchart LR
  gen["Event generator"] -->|"batches of events"| svc["Ingest service"]
  subgraph docker["Docker"]
    ch[("ClickHouse")]
    graf["Grafana"]
  end
  svc -->|"one insert for the batches waiting"| ch
  ch -->|"scorecard views, read only"| graf
  graf --> you(["You"])
```

The [design overview](overview.md) explains the envelope, the delivery rules and how this compares with the other options.

## Prefer it when

- **Dashboards scan many events.** A query for one app and a few event names reads only its columns, and skips the rest of the table. This repository has no measured query times yet, so measure with your own data.
- **Events are written once and read many times.** Rows are only ever added, and a column that repeats a few values, such as the platform, keeps each value once.
- **You'll keep raw events and aggregate when you read.** A new metric is a new view over the events you already have.
- **You want to compare it with Postgres.** Both take the same events, and their views match column for column.

## Consider

- **It prefers few, large inserts.** The service puts the batches waiting, up to 100, in one insert. The generator's one client waits for each answer, so each insert holds one batch, and a day at `-days 1 -load 10 -rate typical` leaves about 150,000 small parts on disk for ClickHouse to merge.
- **One insert at a time is slow:** the quickstart's week takes 15 to 19 minutes, against under a minute into hour files.
- **Copies of an event stay until a merge.** A batch sent again can be stored again. The scorecard reads with `FINAL`, which counts each event once; a plain `SELECT` counts every copy.
- **A crash of the machine can lose the last batches.** ClickHouse answers before the disk has the insert.
- **Its own logs fill the disk.** With the generator in real time and the scorecard open, ClickHouse's volume grows by about 0.9 GB a day, scaled from a 10-minute run. Nearly all of that is its own logs, and most of those never expire. `down -v` deletes the logs, and the events with them.
- **Plan for memory.** Large sorts and groupings take a lot, so the dashboard's user is held to 1 GiB a query and 2 GiB at once. On a Docker VM smaller than 8 GB, that may still leave too little for inserts.

## Design constraints

- **Copies share a key.** Rows are sorted by app, event name, day, app version, tenant and event id, so a merge keeps one row for each event.
- **ClickHouse's own insert buffering is off,** since the service already groups the batches waiting. An insert is stored whole or not at all.
- **The table has no partition key.** A batch from a device with a wrong clock could span more partitions than one insert may write, and fail on every retry.
- **Grafana needs a plugin,** pinned to one version, which it installs from grafana.com on its first start.
- **A changed view needs a new volume,** as with Postgres.
- **TLS on every connection.** Docker makes a local CA and ClickHouse's certificate, and each client checks that certificate before it sends its password. It lasts a year: start the profile again in its last 30 days, or after it expires, and it's renewed.
