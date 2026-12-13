# ScyllaDB 3-node monitoring test runbook

13 tests for the 3-node lab cluster built by `setup.sh`. Each test lists the command, what you
should see, and a checklist to confirm it worked.

Nodes: scylla-1 `172.30.0.2`, scylla-2 `172.30.0.3`, scylla-3 `172.30.0.4`.

| # | Test | Tool |
| --- | --- | --- |
| 1 | Idle baseline | none |
| 2 | Balanced load | scylla-lab |
| 3 | Capacity ceiling | scylla-lab |
| 4 | Hot partition | scylla-lab |
| 5 | Imbalanced replicas | scylla-lab |
| 6 | Balanced replicas | scylla-lab |
| 7 | Coordinator skew | scylla-lab |
| 8 | Write-heavy | scylla-lab |
| 9 | Cache hits vs misses | scylla-lab |
| 10 | Node failure and consistency levels | scylla-lab |
| 11 | Write ramp | cassandra-stress |
| 12 | Saturation point | cassandra-stress |
| 13 | CQL anti-patterns | cqlsh |

Suggested order: 1 → 2 → 4 → 5 → 6 → 7 → 3 → 8 → 9 → 11 → 12 → 13 → 10.
Node failure goes last because it stops a node and reloads data with RF=3.

---

## Before you start

Run every `./scylla-lab` command from the `scylla-go-lab` folder inside the kit. Check the cluster first:

```bash
cd ~/Downloads/scylla-lab-kit
./setup.sh --status
```

- [ ] `nodetool status` shows three `UN` lines.
- [ ] All three CQL ports (9042, 9043, 9044) are reachable.
- [ ] http://localhost:9090/targets shows the **scylla** job at 3/3 UP.
- [ ] Grafana Overview shows Status green and # Nodes = 3.

One-time data load for tests 1–9 (RF=1, so each key has exactly one owner node and no replicas):

```bash
cd scylla-go-lab
./scylla-lab -mode setup -rf 1
./scylla-lab -mode load
```

Grafana settings for every test: time range **Last 15 minutes**, auto-refresh **10s**, and
`cluster = local-cluster` at the top.

### Validation queries

Run these in Grafana **Explore** (Prometheus, Code mode) or http://localhost:9090/query, one query
per box. The checklists below refer to them by name.

| Name | PromQL | Meaning |
| --- | --- | --- |
| Q1 Load | `avg by (instance) (scylla_reactor_utilization)` | CPU busy % per node |
| Q2 Coordinator | `sum by (instance) (rate(scylla_transport_requests_served[1m]))` | Client requests each node received |
| Q3 Replica writes | `sum by (instance) (rate(scylla_database_total_writes[1m]))` | Writes each node stored |
| Q4 Replica reads | `sum by (instance) (rate(scylla_database_total_reads[1m]))` | Reads each node served from its data |
| Q5 Cache hit ratio | `sum by (instance) (rate(scylla_cache_row_hits[1m])) / (sum by (instance) (rate(scylla_cache_row_hits[1m])) + sum by (instance) (rate(scylla_cache_row_misses[1m])))` | 1.0 = every read from memory |
| Q6 Compactions | `sum by (instance) (scylla_compaction_manager_compactions)` | Compactions running now |

If a query returns no data under load, the metric name differs in your version. List the real names:

```bash
docker exec scylla-1 curl -s localhost:9180/metrics | grep -oE '^scylla_[a-z_]+' | sort -u
```

The `scylla-lab` terminal prints a line every 5 s: ops/s, read/write split, p50/p95/p99 latency,
and `coordinators:` (which node received each request). Compare it with Grafana: they should agree.

---

## Test 1 — Idle baseline

Command: none. Leave the cluster idle for 3 minutes.

What you should see: Overview Load near 0%, Writes and Reads near 0, Status green, # Nodes 3, # Cores 3.

- [ ] Q1 Load below 5% on every node.
- [ ] Q2 near 0 on every node.
- [ ] Noted the idle values in the results log.

## Test 2 — Balanced load

```bash
./scylla-lab -mode balanced -rate 2000 -duration 5m
```

What you should see: 2,000 requests/s spread evenly. With the default 75% reads, that is about
1,500 reads/s and 500 writes/s for the cluster, about 667 requests/s per node.

- [ ] Terminal: about `2000 ops/s (r 1500 / w 500)`, `err=0`.
- [ ] Terminal: `coordinators:` about 33% each for `.2`, `.3`, `.4`.
- [ ] Overview Reads ≈ 1,500 rd/s and Writes ≈ 500 wr/s.
- [ ] Q2, Q3 and Q4: three lines at about the same height (within ~10%).
- [ ] Q1 Load similar on all three nodes and well below 100%.
- [ ] Overview p99 latency flat and in single-digit ms.

This is the healthy reference shape. Screenshot the Load and requests graphs to compare with later tests.

## Test 3 — Capacity ceiling

```bash
./scylla-lab -mode balanced -rate 0 -workers 32 -duration 3m
./scylla-lab -mode balanced -rate 0 -workers 128 -duration 3m
```

What you should see: with no rate limit, throughput rises until the nodes saturate. Quadrupling
the workers then adds latency, not throughput.

- [ ] Q1 Load at or near 100% on all nodes during the 128-worker run.
- [ ] Terminal ops/s for 128 workers within ~10–20% of the 32-worker run.
- [ ] Terminal p99 clearly higher with 128 workers than with 32.
- [ ] Noted the maximum ops/s: this laptop's ceiling, used to size later tests.

## Test 4 — Hot partition

```bash
./scylla-lab -mode hot-partition -hot-pct 90 -duration 5m
```

In a second terminal while it runs:

```bash
docker exec scylla-1 nodetool toppartitions lab kv 10000
```

What you should see: 90% of requests hit partition `id=1`. With RF=1 it lives on one node, which
takes about 93% of the work (90% plus its third of the rest). The other two nodes get about 3–4%
each. The terminal prints the owner at startup: `hot partition id=1 lives on 172.30.0.x`.

- [ ] Terminal: `coordinators:` about 93% on the owner node (the driver routes each request to the replica).
- [ ] Q3 and Q4: one line far above the other two.
- [ ] Q1 Load clearly higher on the owner than on the other two.
- [ ] Q5 cache hit ratio near 1.0 on the owner (one row, always in memory).
- [ ] `toppartitions` lists partition `1` at the top of reads and writes.
- [ ] `docker exec scylla-1 nodetool getendpoints lab kv 1` names the same node as the terminal.

Lesson: Grafana shows *which node* is hot; `toppartitions` shows *which key*.

## Test 5 — Imbalanced replicas

```bash
./scylla-lab -mode imbalanced-replica -target 172.30.0.2 -skew 90 -duration 5m
```

What you should see: at startup the terminal prints how many keys each node owns (about 66,000
each), then sends 90% of requests to the many keys owned by `.2`.

- [ ] Terminal: `node 172.30.0.x owns N of the 200000 keys` for all three nodes.
- [ ] Q3 and Q4: `.2` far above `.3` and `.4`, as in test 4.
- [ ] Q5 cache hit ratio on `.2` lower than the owner's ratio in test 4 (many keys, not one).
- [ ] `toppartitions` shows no single dominant key, unlike test 4.

Lesson: the same node-level skew can come from one hot key or from data placement. Only the
per-key view tells them apart.

## Test 6 — Balanced replicas

```bash
./scylla-lab -mode balanced-replica -duration 5m
```

What you should see: requests split equally between the keys each node owns.

- [ ] Q3 and Q4: three lines within ~10% of each other.
- [ ] Terminal `coordinators:` about 33% each.
- [ ] Side by side with test 5 in Grafana: same total load, even split.

## Test 7 — Coordinator skew

```bash
./scylla-lab -mode coordinator-skew -target 172.30.0.2 -duration 5m
```

What you should see: token-aware routing is off and the client talks only to `.2`, so `.2`
receives every request and forwards two thirds of them to the replicas that own the keys.

- [ ] Terminal: `coordinators: 172.30.0.2=100%`.
- [ ] Q2 Coordinator: all requests on `.2`, near 0 on `.3` and `.4`.
- [ ] Q3 and Q4 Replica: still about one third per node.
- [ ] Q1 Load: `.2` higher than the others (coordination costs CPU).
- [ ] Terminal p50 higher than in test 2 (extra network hop).

Lesson: Q2 vs Q3/Q4 separates coordinator load from replica load. A client without token
awareness shows up exactly like this.

## Test 8 — Write-heavy

```bash
./scylla-lab -mode balanced -read-pct 0 -rate 0 -workers 64 -duration 5m
```

What you should see: only writes, as fast as the cluster takes them. Writes land in memtables
(RAM) and the commitlog, get flushed to SSTables, and the SSTables are merged by compaction.

- [ ] Terminal: `r 0 / w <all>`, `err=0`.
- [ ] Overview Writes high, Reads near 0.
- [ ] Detailed dashboard: memtable panels show a saw-tooth (fill, flush, drop).
- [ ] Q6 Compactions above 0 in bursts, a little after flushes.
- [ ] Advanced dashboard, I/O queues: commitlog and memtable_flush classes busy.

## Test 9 — Cache hits vs misses

Phase A, one hot row, reads only:

```bash
./scylla-lab -mode hot-partition -read-pct 100 -hot-pct 99 -duration 3m
```

Phase B, all 200,000 keys, reads only:

```bash
./scylla-lab -mode balanced -read-pct 100 -duration 3m
```

Phase C, a dataset bigger than the cache. It loads about 3 GB (1 GB per node), which takes several minutes:

```bash
docker exec scylla-1 cqlsh 172.30.0.2 -e "DROP KEYSPACE lab;"
./scylla-lab -mode setup -rf 1
./scylla-lab -mode load -keys 3000000 -payload 1024
./scylla-lab -mode balanced -read-pct 100 -keys 3000000 -duration 5m
```

What you should see: A and B serve reads from memory (200,000 × 512 bytes ≈ 100 MB fits). C no
longer fits, so reads go to disk.

- [ ] Phase A: Q5 ≈ 1.0 on the owner node.
- [ ] Phase B: Q5 high on all nodes, read p99 low.
- [ ] Phase C: Q5 clearly lower, cache misses visible on the Detailed dashboard.
- [ ] Phase C: terminal p99 higher and ops/s lower than phase B at the same settings.
- [ ] Phase C: Advanced dashboard shows disk read activity in the query I/O class.

Test 10 drops and reloads the keyspace. To go back to tests 4–7 after phase C, first run
`-mode setup -rf 1` and `-mode load` again with the default sizes.

## Test 10 — Node failure and consistency levels

This needs RF=3, so every node holds every row:

```bash
docker exec scylla-1 cqlsh 172.30.0.2 -e "DROP KEYSPACE lab;"
./scylla-lab -mode setup -rf 3
./scylla-lab -mode load
```

Run A, QUORUM (2 of 3 replicas must answer). Start the load, then in a second terminal stop and restart scylla-3:

```bash
./scylla-lab -mode balanced -cl QUORUM -duration 10m
```

```bash
docker stop scylla-3     # at about minute 3
docker start scylla-3    # at about minute 7
```

Run B, ALL (every replica must answer), same steps:

```bash
./scylla-lab -mode balanced -cl ALL -duration 10m
```

What you should see: with one node down, QUORUM still finds 2 replicas and keeps working. ALL
needs all 3, so it fails until scylla-3 returns. Writes meant for the down node are kept as hints
on the other nodes and replayed when it comes back.

- [ ] Overview: Status red and Unreachable 1 while scylla-3 is stopped; green again after it starts.
- [ ] Run A: terminal `err=0` the whole time; `coordinators:` shows only `.2` and `.3` while `.4` is down.
- [ ] Hints build up while scylla-3 is down and drain to 0 after it returns. Query: `{__name__=~"scylla_hints_manager_.*"}`
- [ ] Run B: `err` climbs as soon as scylla-3 stops, with `lastErr` about not achieving consistency level ALL.
- [ ] Run B: errors stop once scylla-3 is `UN` again (`docker exec scylla-1 nodetool status`).

If scylla-3 does not come back, run `./setup.sh` from the kit folder: it raises the AIO limit
again and restarts stopped nodes.

## Test 11 — cassandra-stress write ramp

Three 3-minute steps at 1,000, 3,000 and 6,000 writes/s, RF=3 (keyspace `keyspace1`):

```bash
for R in 1000 3000 6000; do
  docker run --rm --net scylla-net scylladb/cassandra-stress write duration=3m cl=QUORUM \
    -schema "replication(strategy=NetworkTopologyStrategy,datacenter1=3)" \
    -rate threads=50 throttle=${R}/s -node 172.30.0.2,172.30.0.3,172.30.0.4
done
```

What you should see: client writes in three clear steps. With RF=3 every write is stored on all
three nodes, so each node's replica writes match the full client rate.

- [ ] Overview Writes steps to about 1k, 3k and 6k wr/s.
- [ ] Q2 Coordinator: about one third of the client rate per node.
- [ ] Q3 Replica writes: about the full client rate on each node (sum ≈ 3× the client rate).
- [ ] Q1 Load rises with each step; p99 starts climbing at the top step.
- [ ] Detailed: memtable saw-tooth and compactions after flushes.
- [ ] If 6,000/s shows errors or timeouts, note it as this laptop's write ceiling.

## Test 12 — Saturation point

Load 1 million rows, then a 1 write : 3 read mix with an automatic thread ramp:

```bash
docker run --rm --net scylla-net scylladb/cassandra-stress write n=1000000 cl=QUORUM \
  -schema "replication(strategy=NetworkTopologyStrategy,datacenter1=3)" \
  -rate threads=50 -node 172.30.0.2,172.30.0.3,172.30.0.4

docker run --rm --net scylla-net scylladb/cassandra-stress "mixed ratio(write=1,read=3)" duration=2m cl=QUORUM \
  -pop "dist=uniform(1..1000000)" -rate "threads>=4" "threads<=256" \
  -node 172.30.0.2,172.30.0.3,172.30.0.4
```

What you should see: cassandra-stress prints a summary per thread count. Throughput rises, then
flattens: that point is the cluster's real capacity. The ramp runs many steps, so press Ctrl+C once
throughput has clearly flattened.

- [ ] Overview Reads + Writes rise with each thread step, then stay flat.
- [ ] Q1 Load pinned near 100% after the flattening point.
- [ ] p99 rises steeply after the flattening point.
- [ ] Noted the thread count and ops/s where throughput stopped rising.

## Test 13 — CQL anti-patterns

A 1,000-row demo table and 2,000 bad queries that trigger the **CQL Optimization** dashboard:

```bash
{
  echo "CREATE KEYSPACE IF NOT EXISTS demo WITH replication = {'class':'NetworkTopologyStrategy','datacenter1':3};"
  echo "CREATE TABLE IF NOT EXISTS demo.users (id int PRIMARY KEY, city text);"
  for i in $(seq 1 1000); do echo "INSERT INTO demo.users (id, city) VALUES ($i, 'city$((i % 20))');"; done
} > /tmp/setup.cql

{
  echo "CONSISTENCY ALL;"
  echo "PAGING OFF;"
  for i in $(seq 1 2000); do echo "SELECT * FROM demo.users WHERE city = 'city7' ALLOW FILTERING;"; done
} > /tmp/bad.cql

docker cp /tmp/setup.cql scylla-1:/tmp/setup.cql
docker cp /tmp/bad.cql scylla-1:/tmp/bad.cql
docker exec scylla-1 cqlsh 172.30.0.2 -f /tmp/setup.cql
docker exec scylla-1 cqlsh 172.30.0.2 -f /tmp/bad.cql > /dev/null
```

What you should see: the CQL Optimization dashboard flags four patterns at once. Panel titles can
differ slightly between monitoring releases.

- [ ] Non-prepared statements panel rises (cqlsh does not prepare).
- [ ] ALLOW FILTERING panel rises.
- [ ] Consistency level ALL panel rises.
- [ ] Unpaged queries panel rises.
- [ ] For contrast: during tests 2–12 (prepared, paged, ONE or QUORUM) the same panels stay near 0.

The Go load generator has no anti-pattern mode, so this test uses cqlsh.

---

## Results log

| # | Test | Peak ops/s | Load % (per node) | p99 | Cache hit | Passed? | Notes |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | Idle baseline | | | | | | |
| 2 | Balanced load | | | | | | |
| 3 | Capacity ceiling | | | | | | |
| 4 | Hot partition | | | | | | |
| 5 | Imbalanced replicas | | | | | | |
| 6 | Balanced replicas | | | | | | |
| 7 | Coordinator skew | | | | | | |
| 8 | Write-heavy | | | | | | |
| 9 | Cache hits vs misses | | | | | | |
| 10 | Node failure, QUORUM vs ALL | | | | | | |
| 11 | Write ramp | | | | | | |
| 12 | Saturation point | | | | | | |
| 13 | CQL anti-patterns | | | | | | |

## Reset and cleanup

```bash
docker exec scylla-1 cqlsh 172.30.0.2 -e "DROP KEYSPACE IF EXISTS lab; DROP KEYSPACE IF EXISTS keyspace1; DROP KEYSPACE IF EXISTS demo;"
```

To rebuild the whole cluster from scratch: `./setup.sh --reset` from the kit folder (wipes all
data). After restarting Docker or the Mac, run `./setup.sh` to bring everything back without
losing data.
