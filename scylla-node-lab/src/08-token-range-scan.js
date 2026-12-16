'use strict';
/**
 * LESSON 08 — Full-table scans the ScyllaDB way: parallel token ranges
 *
 * Every partition key hashes to a token in [-2^63, 2^63-1]. A single `SELECT * FROM t` walks that
 * ring through ONE coordinator, page by page — slow and it keeps one shard busy.
 * Instead, split the ring into many sub-ranges and scan them in parallel. Each sub-range query is
 * routed to a replica that owns it, so every node and every shard works at the same time.
 *
 * Extras for analytics scans:
 *   BYPASS CACHE  (ScyllaDB CQL extension) — don't pollute the row cache your online traffic uses.
 *   LOCAL_ONE     — a scan rarely needs quorum reads.
 * This is exactly how Spark/Presto connectors and the Scylla migrator read tables.
 */
const { getClient, runLesson, banner, cl } = require('./lib/db');

const MIN = -(2n ** 63n);
const MAX = 2n ** 63n - 1n;
const RANGES = 96;       // a few x (nodes x shards); more ranges = finer-grained parallelism
const CONCURRENCY = 12;

function splitRing(n) {
  const step = (MAX - MIN) / BigInt(n);
  return Array.from({ length: n }, (_, i) => [MIN + step * BigInt(i), i === n - 1 ? MAX : MIN + step * BigInt(i + 1)]);
}

runLesson(async () => {
  const client = getClient();
  await client.connect();

  banner('1. Naive: one SELECT over the whole table');
  let t0 = Date.now();
  let rows = 0;
  let sum = 0;
  const rs = await client.execute('SELECT temperature FROM readings_by_device_day', [],
    { fetchSize: 5000, consistency: cl.localOne });
  for await (const r of rs) { rows++; sum += r.temperature; }
  const naiveMs = Date.now() - t0;
  console.log(`rows=${rows}  avg=${(sum / rows).toFixed(3)}  time=${naiveMs} ms`);

  banner(`2. Parallel: ${RANGES} token ranges, ${CONCURRENCY} in flight, BYPASS CACHE`);
  const q = `SELECT temperature FROM readings_by_device_day
             WHERE token(device_id, day) > ? AND token(device_id, day) <= ? BYPASS CACHE`;
  const ranges = splitRing(RANGES);
  t0 = Date.now();
  let pRows = 0;
  let pSum = 0;
  let next = 0;
  async function lane() {
    while (next < ranges.length) {
      const [lo, hi] = ranges[next++];
      const page = await client.execute(q, [lo, hi], { fetchSize: 5000, consistency: cl.localOne });
      for await (const r of page) { pRows++; pSum += r.temperature; }
    }
  }
  await Promise.all(Array.from({ length: CONCURRENCY }, lane));
  const parMs = Date.now() - t0;
  console.log(`rows=${pRows}  avg=${(pSum / pRows).toFixed(3)}  time=${parMs} ms`);
  console.log(`\nspeed-up: ${(naiveMs / Math.max(parMs, 1)).toFixed(1)}x  (grows with data size and node count)`);
  if (rows !== pRows) console.log('(row counts differ because other lessons may be writing at the same time)');
});
