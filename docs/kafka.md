# Kafka

A comparison, not a recommendation. Kafka sits between the ingest service and [ClickHouse](clickhouse.md): the service answers once Kafka holds a batch, and ClickHouse reads the topic at its own pace. [Run it](../QUICKSTART.md#kafka).

```mermaid
flowchart LR
  gen["Event generator"] -->|"batches of events"| svc["Ingest service"]
  subgraph docker["Docker"]
    topic[["Kafka topic"]]
    ch[("ClickHouse")]
    graf["Grafana"]
  end
  svc -->|"one record an event"| topic
  topic -->|"stored every 7.5 s or so"| ch
  ch -->|"scorecard and pipeline views"| graf
  graf --> you(["You"])
```

## When not to use Kafka

Most small deployments don't need it. The ClickHouse prototype already groups the batches waiting into one insert, with nothing more to run. Leave Kafka out when:

- **The load is low and nobody is on call.** It adds a broker's memory and one more way to fail: a full broker disk answers every upload with a 500.
- **Counts must be exact without `FINAL`.** Every redelivered event is a copy until a merge.
- **A failure must be loud.** An event ClickHouse can't store has already had its 200, and if ClickHouse stops reading, the service still says it's ready. Someone has to watch how far behind ClickHouse is (the lag), and the events it couldn't read (the dead letters).
- **Erased data must stay erased.** The topic keeps events for 7 days, so a replay brings back rows the table has deleted.

## Prefer it when

- **Clients must get a 200 while the store is down.** With ClickHouse stopped, Kafka took a day of 1.5 million events, and all were in the table within 76 s of its restart.
- **Traffic comes in spikes.** Clients are answered once Kafka holds a batch, so the events measured below took 33 s to send, against 107 s without it.
- **The store can't keep up at the peaks (backpressure).** The backlog waits in the topic while ClickHouse reads at its own pace, in a few large inserts: 5 for those events, against 7,500.
- **Reading has to scale.** Kafka [divides a topic's partitions among a group's consumers](https://kafka.apache.org/44/design/design/#consumer-position), so more of each can share the work. This prototype runs one partition, so it doesn't show that.
- **You want to replay events.** A replay reads the whole topic again into a second table.

## What changes

Measured over the same 150,068 events, sent by 4 clients:

| | ClickHouse alone | With Kafka |
|---|---|---|
| A 200 means | The batch is in the table | One broker holds the batch |
| While ClickHouse is down | Every batch gets a 500 | Kafka keeps the backlog |
| From receipt to stored, median | 17 ms | 4.4 s |
| Time to send them all | 107 s | 33 s |
| Inserts | 7,500 | 5 |
| Containers' memory, at peak | 1,044 MiB | 1,157 MiB |

## Design constraints

- **The topic keeps 7 days, or 2 GiB if that comes first,** then deletes its oldest events, read or not. A longer outage loses events the service has already answered with a 200.
- **One broker, one partition, one copy.** A crash of the machine can lose events Kafka acknowledged but hadn't written to disk.
- **Run `cmd/kafka` or `cmd/clickhouse`, never both.** Each writes the same table, so it would get every event twice.
- **ClickHouse forgets its consumer when it restarts.** Run the profile's `up` again to make it; the events wait in Kafka.
- **Connections aren't encrypted,** though each user signs in, so keep Kafka on the loopback address.
