# Postgres

Each accepted event is a row of one Postgres table. SQL views compute a scorecard of the demo app's events from those rows, and a Grafana dashboard shows it. [Run it](../QUICKSTART.md#postgres).

```mermaid
flowchart LR
  gen["Event generator"] -->|"batches of events"| svc["Ingest service"]
  subgraph docker["Docker"]
    pg[("Postgres")]
    graf["Grafana"]
  end
  svc -->|"rows, insert only"| pg
  pg -->|"scorecard views, read only"| graf
  graf --> you(["You"])
```

The [design overview](overview.md) explains the envelope, the delivery rules and how this compares with the other options.

## Prefer it when

- **You already run Postgres,** or want one well-known system: it's one table, a few views and three roles, in plain SQL.
- **De-duplication must survive a restart.** The table's primary key is `(tenant, app, id)`, and an insert skips a row it already holds, so sending a week again stores nothing twice.
- **Least privilege matters.** The service's role can only insert, the dashboard's can only read three views, and the role that owns the table can't log in.
- **Volumes are modest, and metric definitions should be reviewed like code.** The views are SQL files in the repository.

## Consider

- **Every panel reads the whole table,** whatever time range it shows, so the dashboard slows as rows accumulate.
- **A crash can lose the last few batches.** For speed, the writer's commits don't wait for the disk (`synchronous_commit` is off for its role alone). The database itself stays consistent.
- **A read-only role can still do harm.** Anyone signed in to the local Grafana can run any query the role may, change its password, which breaks the dashboard, or hold its 5 connections with slow queries.
- **A changed view needs a new volume.** Postgres runs `prototypes/postgres/initdb/` only on an empty volume, so after an edit, delete the volume, with its events, and send them again.
- **After a restart, count the rows, not the answers.** The service reports a re-sent event as accepted, though the table skips it.

## Design constraints

- **A batch is stored whole or not at all.** Its inserts run as one transaction, and a write gives up after 10 s, so the client gets a 500 it can retry on.
- **Postgres text can't hold a NUL character.** The service replaces each with U+FFFD, since one would otherwise fail its batch on every retry.
- **No TLS.** The connection isn't encrypted, so keep Postgres on the loopback address.
