# The Collector example

An OpenTelemetry Collector between the ingest service and a store. It takes the service's [ops metrics](ops-metrics.md) and writes them into ClickHouse, where Grafana reads them with SQL. Product events never go through it. [Run it](../QUICKSTART.md#the-collector-example).

```mermaid
flowchart LR
  svc["Ingest service"]
  subgraph docker["Docker"]
    col["OpenTelemetry Collector"]
    ch[("ClickHouse")]
    graf["Grafana"]
  end
  svc -.->|"OTLP, every 10 s"| col
  col -.->|"inserts, in batches"| ch
  ch -.->|"SQL"| graf
  graf -.-> you(["You"])
```

## Prefer it when

- **You want events and metrics in one store.** ClickHouse holds both, in separate databases, with no metrics store to run.
- **The service shouldn't know its store.** It sends to one address, and the Collector converts, batches, writes and retries.
- **You want to see how a Collector is set up,** with no account and no token.

## Consider

- **The receiver has no sign-in.** Anything that can reach 127.0.0.1:4318, containers included, can send it metrics that pass for the service's, and fill ClickHouse's disk. Stop the Collector when you aren't using it.
- **Metrics it holds can be lost.** Its queue is in memory, so a stop loses what's waiting, and an insert that keeps failing is dropped after 5 minutes. The service doesn't send them again.
- **Latency is only as fine as the buckets,** and reads no higher than 10 s.
- **The ClickHouse exporter is alpha for metrics,** so its settings and tables may change between releases. The image is pinned to one version.
- **The image holds many components this example doesn't use.** For production, the Collector's docs recommend [a build of your own](https://opentelemetry.io/docs/collector/custom-collector/) with only the ones you need.

## Design constraints

- **Histograms arrive with fixed buckets.** The example's config asks the service for them. The Collector converts exponential ones to the same buckets, which can lose some precision.
- **Two ClickHouse users, one database.** `otel_writer` can only insert and `otel_reader` can only read, both in the `otel` database alone.
- **ClickHouse makes the tables, not the Collector,** on its first start with an empty volume, and drops rows after about 30 days.
- **One way in:** metrics over HTTP, on 127.0.0.1:4318. It takes no gRPC, traces or logs.
