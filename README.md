# stat-pg

<p align="center">
  <a href="https://statpg.com/">
    <img src="https://statpg.com/assets/mascot-pulse-mecha.jpg" alt="stat_pg official mascot — The Pulse Mecha" width="380" />
  </a>
</p>

<p align="center">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue" alt="MIT license" /></a>
  <a href="https://github.com/jefflunt/stat_pg/tags"><img src="https://img.shields.io/github/v/tag/jefflunt/stat_pg?label=latest%20tag" alt="Latest git tag" /></a>
</p>

<p align="center">
  🌐 <strong>Website:</strong> <a href="https://statpg.com/">https://statpg.com/</a>
  · <strong>This tree:</strong> v0.5.0
</p>

A minimalist PostgreSQL extension for metric ingestion and aggregation.

`stat-pg` v0.5.0 (this crate, and the latest git tag) runs UDP listeners inside PostgreSQL as background workers, sums metrics in memory, and writes the sums to ordinary tables. You query them with SQL, including joins against the rest of your data.

The extension listens on **UDP 8125** and speaks a binary packet format. It does not accept TCP, and it does not parse StatsD or Graphite text. Apps that already speak StatsD point at the bundled `stat_pg_client` proxy on **UDP 8126**, which registers names and forwards binary datagrams to 8125.

[statpg.com](https://statpg.com/) has the architecture write-up and the optimization story. A few things on that site do not match this repository; they are listed at the bottom.

---

## Quickstart

Docker is enough. The image builds the extension, `docker-compose.yml` preloads it, and publishes Postgres on host port **5433** and the ingest port on **8125/udp**. The first `cargo build` of the proxy is the slow part.

```bash
docker compose up --build -d
until docker compose exec db pg_isready -U postgres; do sleep 1; done
docker compose exec db psql -U postgres -c "CREATE EXTENSION IF NOT EXISTS stat_pg;"

docker compose exec db cargo build --release --manifest-path client/Cargo.toml
# Inside the db container Postgres listens on 5432. Host port 5433 is the compose mapping.
docker compose exec -d db ./target/release/stat_pg_client \
  --listen 127.0.0.1:8126 \
  --server 127.0.0.1:8125 \
  --db postgres://postgres:postgres@127.0.0.1:5432/postgres

# The proxy batches for 1s, then inserts the name and sends binary UDP.
# Workers only learn new ids on their flush (default 10s). A datagram for an
# id they have not loaded yet is ignored, so the first sample often vanishes.
# Send twice.
sleep 2
docker compose exec db bash -lc 'echo "api.request.count:1|c" >/dev/udp/127.0.0.1/8126'
sleep 12
docker compose exec db bash -lc 'echo "api.request.count:1|c" >/dev/udp/127.0.0.1/8126'
sleep 12

docker compose exec db psql -U postgres -c \
  "SELECT m.name, s.at, s.value FROM stat_pg_secs s JOIN stat_pg_metrics m ON m.id = s.metric_id;"
```

`s.at` is the worker's Unix timestamp at flush time, not a timestamp from the client. `s.value` is the sum of samples in that bucket.

Any StatsD library can send the same line. Point it at UDP **8126** on the proxy, not at 8125. From the host, with Rust installed, the proxy's defaults already match this compose file (listen `127.0.0.1:8126`, server `127.0.0.1:8125`, database `127.0.0.1:5433`):

```bash
cargo run --release --manifest-path client/Cargo.toml
echo "api.request.count:1|c" | nc -u -w1 127.0.0.1 8126
```

Send it a second time after the flush interval, same as above. A Graphite/Carbon client (`name value timestamp`, or pickle) has nothing to connect to.

---

## How it compares

`stat-pg` is for the job StatsD and Graphite got hired to do: fire a counter from the app, keep time rollups, ask questions later. The rollups are Postgres tables (`stat_pg_secs`, `stat_pg_mins`, `stat_pg_hours`, `stat_pg_days`, `stat_pg_30s`), so the question can be a join against users, tenants, or whatever else is in the database. `stat_pg_30s` is a 30-day bucket (`at / 2592000`), not a 30-second one.

That is the whole compatibility claim.

- **StatsD, partially.** `stat_pg_client` accepts `name:value|type` on UDP 8126 and sums every sample. `|ms` is stored as a second series named `{name}_ms`. `|curr` is marked `currency` and scaled by 10,000 in the proxy. Sample rates (`|@0.1`), sets, and histograms are not implemented. Gauges are summed, not last-write-wins.
- **Not Graphite.** No Carbon plaintext listener, no pickle protocol, no Graphite functions.
- **Not Prometheus.** No PromQL, no scrape, no label sets. A metric is a flat name plus a type string in `stat_pg_metrics`, and a summed `double precision` in a rollup table.
- **No alerting.** Nothing in this repo evaluates rules or sends notifications.

Ingest only adds. A bucket is written when its sum is greater than zero; a flush that nets to zero or below is dropped. `SUM` in SQL is the native reading. `AVG`, `MIN`, and `MAX` run over stored bucket sums, which is not the same as aggregating the original samples.

The ingest port is open. UDP 8125 is unauthenticated and unencrypted, bound to `0.0.0.0` by default, inside the Postgres process. Any host that can send a datagram to it can add to any metric id the workers currently know. Names are not created on that port; they are inserted through SQL (the proxy does that with its database login). Do not publish 8125 on the public internet. There is no auth hook on the parser. This is early alpha.

High ingest shares CPU, memory bandwidth, and the staging merge with your other queries. If that shows up in transaction latency, give `stat-pg` its own Postgres.

---

## Design

On startup the extension registers `stat_pg.workers` background workers (default 4, up to 16). Each worker binds the same UDP port with `SO_REUSEPORT` and, on Linux, pulls packets with `recvmmsg`. The compose file in this repo sets `stat_pg.workers=8`.

Metric names become 16-bit ids in `stat_pg_metrics`. The hot path never hashes a string. A packet is a segment count, then segments of one numeric width:

```
[num_segments u8]
  [format_id u8] [num_updates u16 LE] [updates...]
```

There are 16 formats, from 2 bytes (`+1` / `-1` and an id) up to 10 bytes (an id and an `f64`). The widths are in `USER_GUIDE.md`. Updates for an id the worker has not loaded yet are ignored. Ids are not assigned by a handshake; the TCP registration protocol that used to do that was removed.

Each worker adds into an in-memory `Vec<f64>`. Every `stat_pg.flush_interval` seconds (default **10**, not 1) it swaps that buffer out, writes a CSV under `/dev/shm`, and `COPY`s it into the unlogged `stat_pg_staging` table. Worker 0 merges staging into `stat_pg_secs`. Other workers roll completed epochs up to minutes, hours, days, and 30-day buckets, coordinated by watermarks in `stat_pg_rollups`. The merge runs with `synchronous_commit = off`.

`stat_pg.buffer_window` is still a GUC and nothing reads it. The old five-second arrival window left with TCP. The timestamp on a row is the flush time.

An optional eBPF XDP program lives at `src/bpf/stat_pg_xdp.bpf.c`. It is not attached by default. Loading it is described in `agent_docs/01_orientation/onboarding.md`.

### Install on a database you already have

Yes. It is a normal extension: `shared_preload_libraries = 'stat_pg'`, restart, `CREATE EXTENSION stat_pg`. One worker pool binds the UDP port and flushes into the single database named by `stat_pg.database` (default `postgres`).

---

## Configuration

```ini
# postgresql.conf
shared_preload_libraries = 'stat_pg' # required, or the workers never start

stat_pg.database = 'postgres'         # database the workers connect to
stat_pg.user = 'postgres'             # role they connect as
stat_pg.bind_address = '0.0.0.0'      # UDP bind address
stat_pg.port = 8125                   # UDP port
stat_pg.workers = 4                   # processes, 1–16, read at startup
stat_pg.threads_per_worker = 1        # UDP receiver threads, 1–32, read at startup
stat_pg.flush_interval = 10.0         # seconds between flushes, 0.1–3600, read at startup

# stat_pg.buffer_window exists (default 5) and is not used

stat_pg.aggregate_secs = on           # stat_pg_secs
stat_pg.aggregate_mins = on           # stat_pg_mins
stat_pg.aggregate_hours = on          # stat_pg_hours
stat_pg.aggregate_days = on           # stat_pg_days
stat_pg.aggregate_30s = on            # stat_pg_30s, 30-day buckets
```

Bind address, port, flush interval, worker count, and threads per worker are captured when the worker starts. Changing them means a Postgres restart. The `stat_pg.aggregate_*` flags are read on each flush, so `SELECT pg_reload_conf();` is enough for those.

---

## Tests

```bash
docker compose up --build -d
docker compose exec db cargo test
```

Parsing tests are plain Rust. The `#[pg_test]`(s) run against the Postgres in the container.

---

## Benchmarks

Two numbers show up in public material. They are not two measurements of the same thing, and this README did not re-run either of them.

### 14.3 million metrics/sec — the old TCP sample

An earlier copy of this file printed a `stat_pg_bench` result from when ingest was a bidirectional TCP handshake:

```text
Sender Threads : 4
Run Duration   : 5 seconds
Unique Metrics : 1000
Protocol Format: Bidirectional TCP (ID Handshake)
Elapsed Time   : 5.13s
Average MPS    : 14,345,100 Metrics/sec (Ingested)
Throughput     : 280.10 MB/sec
```

That is **14.3 million metrics/sec** over about **280 MB/sec**, 4 threads, 5 seconds, 1,000 names. The repository does not record which machine printed it. `optimize-ideas.md` (section 2.3) describes that TCP design topping out around 7–14 million metrics/sec before it was removed: connection overhead, and an 8-byte timestamp on every update, dominated the wire.

The bench tool in this tree is UDP. It will not reprint that banner. A separate note in `agent_docs/03_deep_dives/network_ingestion_scaling.md` puts a single UDP socket thread near ~14.5 million metrics/sec because of one core. That note is not the 14.3 million TCP sample.

### 1.147 billion metrics/sec — persisted, with client-side pre-aggregation

`optimize-ideas.md` (section 1.12) and the same deep dive record **1.147 billion metrics/sec persisted** into PostgreSQL: **68.87 billion metrics in 60 seconds**. The method is `stat_pg_bench --local-agg`: each sender thread sums locally, then packs the resulting values into MTU-sized binary datagrams.

In the tool that is in this tree, `--local-agg` sums a batch of 5,000 samples and sends immediately. The site's footnote describes the published run as accumulating **per second** across 64 threads. That is a different cadence than the current batch of 5,000. The command below is what this tree actually runs.

The MPS line needs a careful reading. `Average MPS ... Metrics/sec (Sent)` is `total_sent / seconds`, and `total_sent` is the **sum of the positive per-metric values** in those datagrams. A sample of `1` counts as one. A sample drawn from the large-integer branches (up to 2^32, and a thinner branch up to 10^7) counts as its full numeric value. `Total Metrics Generated (Raw)` is the loop count, which is a different and smaller number. After the run the tool prints `Values Persisted` from `SUM(stat_pg_secs)`. The 1.147B figure is the project treating that value-sum, after pre-aggregation, as a metric rate. It is not a count of UDP packets.

[statpg.com](https://statpg.com/) publishes the same 1.147B figure and describes the rig in the homepage footnote: client-side pre-aggregation, **64 sender threads**, a 2026 MacBook Pro with an M5 Max, `stat_pg_bench` inside a Linux Docker container, on the local container network (the site writes the OS as "macOS Tohoe"). The journey page also quotes **2.88 billion metrics/sec** as a raw in-memory ingest rate under that same `--local-agg` setup, and separate eBPF numbers (13.03 GB/s, 9.50 million packets/sec). Those are not the 1.147B persistence figure. On a physical NIC the wire rate is the link rate.

Reproduce the persistence run with the bench tool that is in this repo, after `CREATE EXTENSION stat_pg`, against the compose database:

```bash
cargo run --release --manifest-path bench/Cargo.toml -- \
  --host 127.0.0.1 \
  --port 8125 \
  --db-port 5433 \
  --threads 64 \
  --duration 60 \
  --metrics 1000 \
  --local-agg
```

`--local-agg` is the switch that makes the billion-scale figure possible. Leave it off and the tool sends unaggregated updates; expect something far closer to a single machine's UDP ceiling than to 1.147B. Your hardware will not match the M5 Max number just because the command line does. `--readers N` adds concurrent SQL readers. The full flag list is in `USER_GUIDE.md`.

---

## What to fix on statpg.com

The site is not in this repository. As of this writing it still disagrees with the code:

- The footer badge and `/version.txt` say **v1.1.0**. This repo's tags and `Cargo.toml` stop at **v0.5.0**.
- The homepage quickstart sends StatsD text to **UDP 8125**. The extension will not parse it. StatsD text goes to the proxy on **8126**.
- `how-it-works` shows `stat_pg.flush_interval = 1.0`. The code default is **10.0**.
- That same page joins `stat_pg_metrics.tag`. The column does not exist. The table is `id`, `name`, `type`.
- It also says a UDP sender can register metric names. Registration is an SQL insert. The UDP port only updates ids the worker has already loaded.

---

More of the wire format, the GUC list, and the query examples are in [`USER_GUIDE.md`](USER_GUIDE.md).
