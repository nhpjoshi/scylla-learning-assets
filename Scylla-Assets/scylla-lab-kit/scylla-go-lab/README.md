# scylla-lab: partition and replica skew workloads for ScyllaDB Monitoring

A Go load generator (goroutines + channels) that drives the local 3-node Docker cluster
(`172.30.0.2`, `172.30.0.3`, `172.30.0.4`) with scenarios designed to show up in Grafana:
balanced vs hot partitions, balanced vs imbalanced replicas, and coordinator skew.

```
producer goroutine ──jobs chan──▶ N worker goroutines (-workers) ──results chan──▶ aggregator goroutine
   picks the key + paces -rate        run CQL via gocql (prepared,      prints ops/s, p50/p95/p99,
                                       token-aware)                      coordinator split every 5 s
```

## Build and run natively on macOS

The program runs on your Mac, so its CPU doesn't compete with Scylla inside Docker's VM.
macOS can't reach the containers' 172.30.0.x IPs, so each node publishes its CQL port to
localhost and the program rewrites node addresses (the `-nat` flag, on by default):

| Node | Docker IP | Reached from the Mac at |
| --- | --- | --- |
| scylla-1 | 172.30.0.2 | 127.0.0.1:9042 |
| scylla-2 | 172.30.0.3 | 127.0.0.1:9043 |
| scylla-3 | 172.30.0.4 | 127.0.0.1:9044 |

**1. Cluster and build:** run `../setup.sh` from the kit. It creates the 3 nodes with these ports,
the monitoring stack, and builds `scylla-lab` in this folder. To rebuild by hand after a code change:

```bash
go mod tidy && go build -o scylla-lab .
```

**2. Run:**

```bash
./scylla-lab -mode setup -rf 1    # keyspace lab, RF=1, vnodes (tablets off)
./scylla-lab -mode load           # writes keys 1..200000
```

RF=1 is deliberate: each partition has exactly one owner node, so replica skew shows clearly per node.
With RF=3 on 3 nodes every partition lives on every node and replica skew disappears.

## Scenarios

| Run | What it does | What Grafana should show |
| --- | --- | --- |
| `./scylla-lab -mode balanced` | Uniform keys | Load, CQL requests, replica reads/writes about one third per node |
| `./scylla-lab -mode hot-partition -hot-pct 90` | 90% of requests hit partition `id=1` | Owner node's Load and replica ops far higher; other node mostly idle; very high cache hit rate on the owner |
| `./scylla-lab -mode balanced-replica` | Equal share of requests to the keys owned by each node (from the token ring) | Even replica load, many partitions |
| `./scylla-lab -mode imbalanced-replica -target 172.30.0.2 -skew 90` | 90% of requests to many partitions all owned by `.2` | `.2` hot like hot-partition, but spread over thousands of partitions: more cache misses, more disk reads |
| `./scylla-lab -mode coordinator-skew -target 172.30.0.2` | Uniform keys, but every request goes through `.2` (token-awareness off) | CQL requests 100% on `.2`, replica work still split evenly across the 3 nodes, higher latency from the extra hop |

Common flags: `-nat ''` (connect to node IPs directly, e.g. from inside Docker), `-workers 64` (concurrent users), `-rate 2000` (req/s, `0` = unlimited),
`-duration 5m`, `-read-pct 75`, `-cl ONE|QUORUM|ALL`, `-payload 512`, `-keys 200000`.

Example of a hot partition under heavier load, writes only:

```bash
./scylla-lab -mode hot-partition -hot-keys 1 -hot-pct 95 -read-pct 0 -rate 0 -workers 128
```

The client prints a coordinator split on every line (`coordinators: 172.30.0.2=33% 172.30.0.3=33% 172.30.0.4=33%`).
Compare it with Grafana to tell coordinator load (who received the request) from replica load
(who stores the data).

## Metrics to watch

Run each query in Grafana Explore (Code mode) or http://localhost:9090/query, one per box.
Metric names can vary by version; list yours with
`docker exec scylla-1 curl -s localhost:9180/metrics | grep -oE '^scylla_[a-z_]+' | sort -u`.

| Question | PromQL | Scenarios where it moves |
| --- | --- | --- |
| How busy is each node's CPU? | `avg by (instance) (scylla_reactor_utilization)` | All; skewed in hot-partition, imbalanced-replica |
| Which node receives client requests (coordinator)? | `sum by (instance) (rate(scylla_transport_requests_served[1m]))` | coordinator-skew: one node only |
| Which node stores and serves the data (replica writes)? | `sum by (instance) (rate(scylla_database_total_writes[1m]))` | hot-partition, imbalanced-replica |
| Replica reads per node | `sum by (instance) (rate(scylla_database_total_reads[1m]))` | Same as above, for reads |
| Cache hit ratio per node | `sum by (instance) (rate(scylla_cache_row_hits[1m])) / (sum by (instance) (rate(scylla_cache_row_hits[1m])) + sum by (instance) (rate(scylla_cache_row_misses[1m])))` | Near 1 for hot-partition; lower for imbalanced-replica |
| Are requests timing out? | `sum by (instance) (rate(scylla_storage_proxy_coordinator_write_timeouts[1m]))` | Any scenario run with `-rate 0` |

Dashboards: **Overview** (per-node Load, requests), **Detailed** (per-instance and per-shard
reads/writes, latencies, cache), **Advanced** (I/O queues, scheduling groups).

## Finding the hot partition itself

Prometheus aggregates per node and per shard, not per partition. To name the hot key:

```bash
docker exec scylla-1 nodetool toppartitions lab kv 10000     # sample for 10 s while hot-partition runs
docker exec scylla-1 nodetool getendpoints lab kv 1           # which node owns id=1
```

To see skew across shards inside one node (the more common production pattern), recreate a
node with `--smp 2` and look at the per-shard panels on the Detailed dashboard.

## Cleanup

```bash
docker exec scylla-1 cqlsh 172.30.0.2 -e "DROP KEYSPACE IF EXISTS lab;"
```
