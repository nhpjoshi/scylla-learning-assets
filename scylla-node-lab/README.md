# ScyllaDB + Node.js Lab

A hands-on project for learning **how an application should use ScyllaDB to get the most out of it**.
You run a local 3-node cluster in Docker, then work through ten short Node.js lessons. Each lesson
measures a good pattern next to a bad one so you can see the difference in numbers, not just read about it.

Stack: **ScyllaDB 2026.1 (LTS)** · 3 nodes × 2 shards · keyspace with tablets · **Node.js 22** ·
**`@scylladb/driver`** (ScyllaDB's shard-aware, tablet-aware Node.js driver with a Rust core). The official
`cassandra-driver` is also included so you can compare the two drivers.

---

## 1. Architecture of the lab

```
            your laptop (Docker)
┌──────────────────────── network scylla-net 172.30.0.0/24 ─────────────────────────┐
│                                                                                   │
│  scylla-node1 (.11)       scylla-node2 (.12)       scylla-node3 (.13)             │
│  ┌──────┬──────┐          ┌──────┬──────┐          ┌──────┬──────┐                │
│  │shard0│shard1│          │shard0│shard1│          │shard0│shard1│   RF = 3       │
│  └──────┴──────┘          └──────┴──────┘          └──────┴──────┘                │
│        ▲  one connection per shard per node (shard-aware driver)                  │
│        │                                                                          │
│  app container (node:22)  ── runs lessons 00–08                                   │
│  api container  (node:22) ── lesson 09 HTTP API, published on localhost:3000      │
└───────────────────────────────────────────────────────────────────────────────────┘
```

**Why does Node run inside Docker?** There are two reasons:
1. The driver finds every node by its internal IP (172.30.0.x) and connects to each node and each shard.
   You can reach those IPs from inside the Docker network, but not from a macOS or Windows host.
2. `@scylladb/driver` ships native binaries for **Linux x64 and arm64** only. The container gives you
   Linux whatever your host OS is.

## 2. Setup

Prerequisites: Docker Desktop (or Docker Engine) with at least **4 GB RAM** for Docker.

```bash
cd scylla-node-lab

# 1) Start the cluster. The nodes join one after another, which takes about 1–3 minutes.
docker compose up -d
docker compose ps                                    # wait until all 3 show "healthy"
docker compose exec scylla-node1 nodetool status     # expect 3 lines starting with "UN"

# 2) Install dependencies inside the Linux container (only once)
docker compose run --rm app npm install

# 3) Create the schema
docker compose run --rm app npm run 00
```

Shortcut alias (optional):
```bash
alias lab='docker compose run --rm app'
lab npm run 01
DRIVER=cassandra docker compose run --rm app npm run 01   # same lesson on cassandra-driver
```

Useful server-side commands while you experiment:
```bash
docker compose exec scylla-node1 cqlsh                          # CQL shell
docker compose exec scylla-node1 nodetool status                # ring / node health
docker compose exec scylla-node1 nodetool tablestats iot        # per-table stats, partition sizes
docker compose exec scylla-node1 nodetool getendpoints iot devices <uuid>   # replicas of a key
docker compose logs -f scylla-node2
```

## 3. Project layout

```
docker-compose.yml          3-node cluster + app + api containers
src/lib/db.js               the ONE client, bounded-concurrency helper, latency stats
src/00-schema.js            keyspace + query-first tables
src/01-connect-and-topology.js   discovery, shard-aware connections, query tracing
src/02-data-modeling.js     partition keys, buckets, denormalization, good vs bad model
src/03-prepared-statements.js    prepared vs string CQL, IN(...) vs parallel reads
src/04-concurrency-and-batches.js  sequential vs unbounded vs bounded; batch myths
src/05-consistency-levels.js     ONE / LOCAL_QUORUM / ALL, kill-a-node experiment
src/06-paging.js            cursors for APIs, async iteration, streams
src/07-ttl-lwt-counters.js  TTL, lightweight transactions, counters
src/08-token-range-scan.js  parallel full-table scan with BYPASS CACHE
src/09-api/                 capstone: telemetry REST API + load generator
```

---

## 4. The lessons

The use case is an IoT/telemetry platform: devices belong to owners and send readings all the time.

### Lesson 00 — Query-first schema · `npm run 00`
In ScyllaDB you **design tables from your queries**. One access pattern usually means one table.

| Query | Table | Primary key |
|---|---|---|
| Get device by id | `devices` | `(device_id)` |
| Devices of an owner | `devices_by_owner` | `((owner), device_id)` |
| Latest readings / time window | `readings_by_device_day` | `((device_id, day), ts DESC)` |
| Unique username | `usernames` | `(username)` + LWT |
| Event counters | `device_counters` | `((device_id), metric)` |

Things to notice:
- `NetworkTopologyStrategy` with RF 3, even with one DC.
- A **time bucket** (`day`) in the partition key, so no partition grows without limit.
- `CLUSTERING ORDER BY (ts DESC)`, so reading "the latest N" is a sequential read from the start of the partition.
- **TWCS + `default_time_to_live`** for time series: whole SSTables expire together, with no scattered tombstones.
- `readings_by_type_bad` is an anti-pattern, included on purpose for lesson 02.

Use `npm run 00 -- --reset` to drop the keyspace and start again.

### Lesson 01 — One client, topology, shard-awareness · `npm run 01`
- Create **one `Client` per process** and reuse it everywhere. It owns the pools, the topology view and the prepared-statement cache.
- You give it a few contact points and it **discovers the rest of the cluster** itself.
- `system.clients` shows server-side connections per **shard**. Run the lesson with `DRIVER=scylla` and then with `DRIVER=cassandra` and compare. The Scylla driver opens a connection to every shard and sends each request to the core that owns the data.
- **Query tracing** (`traceQuery: true`) shows the coordinator, the replicas and the shard for every step. Use it whenever a query is slower than you expect.

### Lesson 02 — Data modeling in practice · `npm run 02`
Seeds 50 devices and 20,000 readings, writing each one to both the good and the bad model, then compares them.
- **Partition key cardinality.** The good model has 100 partitions (one per device per day), so all 6 shards get work. The bad model has 3 partitions, so most shards sit idle while a few take all the load, and those partitions never stop growing.
- **Same question, two models.** The good model reads 10 rows. The bad model scans a whole partition (`ALLOW FILTERING`) to find the same 10 rows.
- **Denormalization.** Devices are written to `devices` and `devices_by_owner` in parallel. Writes are cheap in ScyllaDB, so you write twice and read once.
- If CQL tells you to add `ALLOW FILTERING`, **change the model** instead of adding the clause.

### Lesson 03 — Prepared statements & routing · `npm run 03`
- A prepared statement is parsed once. The driver then knows which bind value is the partition key, so it sends the request **straight to a replica, and to the right CPU core on it**.
- String-built CQL loses that routing, gets re-parsed on every call, and is open to CQL injection.
- **`WHERE pk IN (...)` with many keys** makes one coordinator wait for the slowest replica, and it creates a new prepared statement for every list length. Parallel single-partition reads usually work better.
- `db.js` sets `prepare: true` as the client default, so prepared statements are what you get without asking.

### Lesson 04 — Concurrency, and why batches aren't a speed trick · `npm run 04`
Writes the same rows sequentially, with unbounded `Promise.all`, and with **bounded concurrency** (16, 64 and 256 in flight).
- Sequential `await` leaves the cluster mostly idle.
- Unbounded `Promise.all` floods the driver queues. Latency goes up and requests can fail.
- **Bounded concurrency** (`runConcurrent(items, limit, fn)` in `db.js`) gets you high throughput with stable p99. Choose the smallest limit that gets you close to peak ops/sec.
- **Batches:** a *logged multi-partition* batch is the slowest option. It writes a batchlog first and funnels everything through one coordinator. An *unlogged single-partition* batch is fine, because it becomes a single mutation. Use logged batches only when you need **atomicity across tables** (lesson 09 does this when it creates a device).

### Lesson 05 — Consistency levels & failure · `npm run 05`
- `LOCAL_QUORUM` for both reads and writes gives you strong consistency (R + W > RF: 2 + 2 > 3) and **keeps working with one node down**.
- Experiment:
  ```bash
  lab npm run 05                         # every CL works
  docker compose stop scylla-node3
  lab npm run 05                         # ALL fails; LOCAL_QUORUM and ONE keep working
  docker compose start scylla-node3
  ```
- Mark writes that are safe to repeat with `isIdempotent: true`. The driver can then retry them, or send a speculative copy to another replica. Never mark counters or list appends as idempotent.

### Lesson 06 — Paging · `npm run 06`
- CQL has **no OFFSET**. For an API, return one page plus an **opaque cursor** (`pageState`, encoded as base64url) and let the caller send the cursor back for the next page.
- For jobs, use `for await (const row of result)` or `client.stream()`. Pages are fetched as you consume them, so memory stays flat.

### Lesson 07 — TTL, LWT, counters · `npm run 07`
- **TTL:** watch a row expire. `TTL()` and `WRITETIME()` show the metadata on each cell.
- **LWT** (`IF NOT EXISTS`, `IF col = ?`): a compare-and-set that is correct even under concurrent requests, such as registering a unique username. The lesson measures how much it costs compared with a plain write. Keep LWT off your hot path.
- **Counters:** 1,000 concurrent increments give exactly 1,000. Counters are not idempotent, so they are fine for metrics but not for money.

### Lesson 08 — Scanning a whole table · `npm run 08`
- Split the token ring `[-2^63, 2^63-1]` into many ranges and scan them **in parallel**. Each range goes to a replica that owns it, so every node and shard works at once. Spark connectors and the Scylla Migrator scan tables the same way.
- `BYPASS CACHE` (a ScyllaDB CQL extension) stops analytics scans from evicting hot rows from the cache. Scans also rarely need more than `LOCAL_ONE`.

### Lesson 09 — Capstone: a telemetry API
```bash
docker compose --profile app up api            # API on http://localhost:3000

# in another terminal
curl -s -XPOST localhost:3000/devices -d '{"owner":"nitish","name":"drone-07","type":"quadcopter"}'
ID=<device_id from the response>
curl -s -XPOST localhost:3000/devices/$ID/readings -d '{"temperature":31.2,"battery":88}'
curl -s "localhost:3000/devices/$ID/readings?limit=5"
curl -s "localhost:3000/devices/$ID/readings?limit=5&cursor=<nextCursor>"
curl -s localhost:3000/owners/nitish/devices
curl -s localhost:3000/devices/$ID            # includes the counters

# load test: 5,000 requests, 64 in flight
docker compose run --rm app node src/09-api/load.js $ID 5000 64 http://api:3000
```
`repository.js` uses every pattern from the lessons in the shape a real service would: CQL as constants, one client, single-partition queries, idempotent flags, a logged batch only where two tables must agree, cursor pagination, and graceful shutdown.

### Lesson 10 — Reading from a specific node (debugging) · `npm run 10 [-- scylla-node2]`
- The node you send a query to is only the **coordinator**. It reads from as many replicas as the consistency level requires, and those replicas can be other nodes.
- The lesson pins a client to one node with `AllowListPolicy`, reads at `CL ONE` with tracing, and prints which nodes actually served the row.
- To see exactly what one node stores, use `SELECT * FROM MUTATION_FRAGMENTS(iot.devices) ...` in `cqlsh` on that node. Each piece is labelled memtable, row cache or SSTable.
- This is for debugging only. Pinning a client turns off token/shard-aware routing and failover.

---

## 5. Checklist: using ScyllaDB well from an application

**Connection & driver**
- [ ] One long-lived client per process, connected at startup. Never one per request.
- [ ] Use a shard-aware ScyllaDB driver (`@scylladb/driver`). On tablet keyspaces it is also tablet-aware.
- [ ] Set `localDataCenter` explicitly. It is case-sensitive.
- [ ] Make sure the shard-aware port **19042** is reachable from the app, as well as 9042.

**Modeling**
- [ ] Design one table per query pattern. Denormalize instead of joining.
- [ ] Use high-cardinality partition keys, and bucket time series (`(id, day)`).
- [ ] Keep partitions bounded. Watch `nodetool tablestats` and `toppartitions`.
- [ ] Use clustering columns for order and range queries.
- [ ] No `ALLOW FILTERING` on the request path.

**Queries**
- [ ] Prepared statements with bind markers, always.
- [ ] Read single partitions. Prefer parallel point reads over large `IN` lists.
- [ ] Paginate with `pageState` cursors. Stream big reads.
- [ ] Scan whole tables only with parallel token ranges and `BYPASS CACHE`.

**Writes**
- [ ] Use bounded concurrency for throughput.
- [ ] Use batches for atomicity, never for speed. Keep unlogged batches to a single partition.
- [ ] Mark idempotent statements (`isIdempotent: true`).
- [ ] Use LWT only where you truly need compare-and-set.
- [ ] Prefer table-level TTL with TWCS for expiring time-series data.

**Consistency & ops**
- [ ] Default to `LOCAL_QUORUM`. Use `LOCAL_SERIAL` for LWT.
- [ ] Watch p99, not averages. Use query tracing and ScyllaDB Monitoring (Prometheus + Grafana) in real environments.

---

## 6. Troubleshooting

| Symptom | Fix |
|---|---|
| Nodes stay "starting" or restart in a loop | Give Docker at least 4 GB RAM, or change `--memory 1G` to `750M` and `--smp 2` to `1` in `docker-compose.yml`. |
| `Could not setup Async I/O` / aio errors | On a Linux host run `sudo sysctl -w fs.aio-max-nr=1048576`. |
| `npm install` fails on macOS host | Expected: install inside the container (`docker compose run --rm app npm install`). |
| Lessons fail after `docker compose stop scylla-node3` with a DNS error | Run with `docker compose run --rm -e SCYLLA_CONTACT_POINTS=scylla-node1 app npm run 05`. |
| Want to start over | `docker compose down -v` deletes the containers and data. |
| Want a single node instead | Comment out node2 and node3, and change RF to 1 in `00-schema.js`. |

## 7. Where to go next
- Add a second datacenter to the compose file and see `localDataCenter` and `LOCAL_QUORUM` in action.
- Run the official ScyllaDB Monitoring Stack against the cluster and watch per-shard load while lesson 04 runs.
- Load-test with `cassandra-stress` or `latte`, then compare against the Node numbers.
- Driver docs: https://nodejs-rs-driver.docs.scylladb.com/ · ScyllaDB docs: https://docs.scylladb.com/
