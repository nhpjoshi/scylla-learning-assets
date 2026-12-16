'use strict';
/**
 * One place that knows how to talk to ScyllaDB.
 *
 * Best practices baked in here (read these first!):
 *  1. ONE long-lived Client per process. It owns the connection pools, the topology view and the
 *     prepared-statement cache. Creating a client per request is the #1 Node.js anti-pattern.
 *  2. localDataCenter is mandatory: requests go to replicas in YOUR DC first.
 *  3. Token-aware (and, with @scylladb/driver, shard-aware) routing is the default. It only works
 *     when the driver can compute the partition key -> always use prepared statements.
 *  4. Default consistency LOCAL_QUORUM: survives 1 node down with RF=3 and stays inside the DC.
 *  5. BigInt for bigint/counter columns (both drivers support it) -> no Long objects in app code.
 *
 * DRIVER=scylla     -> @scylladb/driver  (Rust core, shard-aware + tablet-aware, Linux only)
 * DRIVER=cassandra  -> cassandra-driver  (Apache driver, token-aware only)
 * Both expose the same API, so every lesson runs on either one: great for comparisons.
 */

const DRIVER = (process.env.DRIVER || 'scylla').toLowerCase();
const driverPkg = DRIVER === 'cassandra' ? 'cassandra-driver' : '@scylladb/driver';
const driver = require(driverPkg);
const { Client, types } = driver;
const cl = types.consistencies;

const CONTACT_POINTS = (process.env.SCYLLA_CONTACT_POINTS || '127.0.0.1').split(',');
const LOCAL_DC = process.env.SCYLLA_LOCAL_DC || 'datacenter1';
const KEYSPACE = process.env.SCYLLA_KEYSPACE || 'iot';

let client; // the singleton

function getClient({ keyspace = KEYSPACE } = {}) {
  if (client) return client;
  client = new Client({
    contactPoints: CONTACT_POINTS,
    localDataCenter: LOCAL_DC,
    keyspace: keyspace || undefined,
    applicationName: 'scylla-node-lab',
    queryOptions: {
      consistency: cl.localQuorum,
      prepare: true,          // default to prepared statements for every execute()
      fetchSize: 1000,        // page size: rows per round trip (default 5000)
    },
    encoding: { useBigIntAsLong: true },
  });
  return client;
}

/** Connect without a keyspace (used by the schema script before the keyspace exists). */
function getAdminClient() {
  return getClient({ keyspace: null });
}

async function shutdown() {
  if (client) await client.shutdown();
  client = undefined;
}

/**
 * Bounded concurrency: run `worker(item)` for every item with at most `limit` in flight.
 * This is THE pattern for bulk work against ScyllaDB from Node.js: enough parallelism to keep
 * all nodes/shards busy, but bounded so you don't overload the cluster or your event loop.
 */
async function runConcurrent(items, limit, worker) {
  const iterator = items[Symbol.iterator]();
  const results = [];
  let index = 0;
  async function lane() {
    for (;;) {
      const next = iterator.next();
      if (next.done) return;
      const i = index++;
      results[i] = await worker(next.value, i);
    }
  }
  await Promise.all(Array.from({ length: Math.min(limit, items.length || limit) }, lane));
  return results;
}

/** Time an async fn and collect per-op latencies; returns throughput + percentiles. */
function newStats() {
  const lat = [];
  const t0 = process.hrtime.bigint();
  return {
    async time(fn) {
      const s = process.hrtime.bigint();
      const r = await fn();
      lat.push(Number(process.hrtime.bigint() - s) / 1e6);
      return r;
    },
    report(label) {
      const totalMs = Number(process.hrtime.bigint() - t0) / 1e6;
      const sorted = [...lat].sort((a, b) => a - b);
      const p = (q) => (sorted.length ? sorted[Math.min(sorted.length - 1, Math.floor(q * sorted.length))] : 0);
      const out = {
        label,
        ops: lat.length,
        'total ms': Math.round(totalMs),
        'ops/sec': Math.round((lat.length / totalMs) * 1000),
        'p50 ms': +p(0.5).toFixed(2),
        'p99 ms': +p(0.99).toFixed(2),
      };
      return out;
    },
  };
}

function banner(title) {
  const line = '='.repeat(Math.max(60, title.length + 4));
  console.log(`\n${line}\n  ${title}\n${line}`);
}

/** Wrap a lesson's main() so errors print nicely and the client always shuts down. */
function runLesson(main) {
  console.log(`[driver: ${driverPkg}]  contact points: ${CONTACT_POINTS.join(', ')}  dc: ${LOCAL_DC}`);
  main()
    .catch((err) => {
      console.error('\nLesson failed:', err.message || err);
      process.exitCode = 1;
    })
    .finally(async () => {
      await shutdown();
      // @scylladb/driver closes sockets on GC, not on shutdown(); exit explicitly for scripts.
      setImmediate(() => process.exit());
    });
}

/** Today's (or a given date's) UTC day bucket, as a driver LocalDate for CQL `date` columns. */
function dayBucket(d = new Date()) {
  return types.LocalDate.fromString(d.toISOString().slice(0, 10));
}

module.exports = {
  driver,
  driverPkg,
  types,
  cl,
  KEYSPACE,
  getClient,
  getAdminClient,
  shutdown,
  runConcurrent,
  newStats,
  banner,
  runLesson,
  dayBucket,
};
