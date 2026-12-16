# Hour files

The ingest service's own store: each accepted event is one line of JSON, in a file for each hour of arrival. It needs nothing but Go. [Run it](../QUICKSTART.md#hour-files).

```mermaid
flowchart LR
  gen["Event generator"] -->|"batches of events"| svc["Ingest service"]
  svc -->|"one write a batch"| hf[/"Hour files"/]
  hf -->|"a loader you write"| store[("A store you pick later")]
```

Each line holds the batch's header, the event, and `ingested_at`, when the service received it. The [design overview](overview.md) explains the envelope and the delivery rules.

## Prefer it when

- **You haven't chosen a store yet.** An event you never stored can't be recovered later. Keep the raw record now, and load it once you've chosen.
- **You don't want to run a database.** There's nothing else to install, start or secure.
- **You're comparing stores.** Two stores loaded from the same files hold exactly the same events.
- **Writes must be fast.** The quickstart's week takes under a minute to store in hour files, against 15 to 19 minutes in ClickHouse, one insert at a time.

## Consider

- **There's no query engine.** To count or chart anything, you need a loader, which this repository doesn't include, or a tool that reads newline-delimited JSON.
- **The last line can be cut short** if the process is killed during a write. Readers should skip a final line that has no newline.
- **An event can appear twice,** since delivery is at least once. Readers should de-duplicate on `tenant`, `app` and `id`.
- **A file can still grow just after its hour ends,** so a loader shouldn't treat it as finished at that moment.
- **Nothing deletes old files.** A simulated day at ten times the load and the higher event rate (`-days 1 -load 10 -rate typical`) makes about 840 MB.
- **A power cut can lose the last batches.** A write returns once the operating system has the data, not the disk.

## Design constraints

- **Each run writes files of its own,** so two services on one folder never share a file.
- **Files follow arrival, not event time.** An event from one day that arrives the next is in the next day's files.
- **The service drops only the repeats it remembers.** It keeps each id in memory for at least 48 hours, up to 2 million ids, and a restart forgets them all. In a test at that cap, its memory peaked at about 400 to 530 MB.
- **Local disk only.** Nothing uploads the files anywhere.
