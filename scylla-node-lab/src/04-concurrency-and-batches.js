'use strict';
/**
 * LESSON 04 — Throughput comes from concurrency, not from batches
 *
 *  - ScyllaDB is built to serve MANY requests in parallel (every shard on every node works
 *    independently). A Node app that `await`s writes one by one uses a tiny fraction of it.
 *  - Unbounded Promise.all() over a huge array is the opposite mistake: it floods driver queues,
 *    inflates latency, and can trigger timeouts / "busy connection" errors.
 *  - Bounded concurrency (a fixed number of in-flight requests) gives high throughput AND stable
 *    latency. Tune the limit by watching p99, not just ops/sec.
 *  - Batches are for ATOMICITY, not speed. A multi-partition LOGGED batch writes a batchlog to other
 *    nodes first and lands on one coordinator: slower than individual writes. An UNLOGGED batch
 *    to a SINGLE partition is fine: it becomes one mutation on one replica set.
 */
const { getClient, runLesson, banner, types, runConcurrent, newStats, dayBucket } = require('./lib/db');

const INSERT = 'INSERT INTO readings_by_device_day (device_id, day, ts, temperature, battery) VALUES (?, ?, ?, ?, ?)';

function makeRows(n, deviceIds) {
  const base = Date.now();
  return Array.from({ length: n }, (_, i) => {
    const ts = new Date(base - i * 1000);
    return [deviceIds[i % deviceIds.length], dayBucket(ts), ts, 25 + (i % 10), 90];
  });
}

runLesson(async () => {
  const client = getClient();
  await client.connect();
  const devices = Array.from({ length: 200 }, () => types.Uuid.random());

  banner('1. Sequential vs unbounded vs bounded concurrency');
  const seqRows = makeRows(2000, devices);
  const seq = newStats();
  for (const params of seqRows) await seq.time(() => client.execute(INSERT, params));

  const unbRows = makeRows(20000, devices);
  const unb = newStats();
  let unbErrors = 0;
  await Promise.all(unbRows.map((p) => unb.time(() => client.execute(INSERT, p)).catch(() => { unbErrors++; })));

  const results = [seq.report('sequential await (2k)'), { ...unb.report('Promise.all unbounded (20k)'), errors: unbErrors }];
  for (const limit of [16, 64, 256]) {
    const s = newStats();
    await runConcurrent(makeRows(20000, devices), limit, (p) => s.time(() => client.execute(INSERT, p)));
    results.push(s.report(`bounded, ${limit} in flight (20k)`));
  }
  console.table(results);
  console.log('Read it like this: pick the smallest limit that gets you near peak ops/sec while');
  console.log('p99 is still low. Past that point you only queue requests (latency up, no gain).');

  banner('2. Batches: multi-partition LOGGED (anti-pattern) vs single-partition UNLOGGED vs plain concurrency');
  const BATCHES = 100;
  const SIZE = 50;

  // (a) 50 rows for 50 DIFFERENT partitions in a logged batch.
  const multi = newStats();
  for (let b = 0; b < BATCHES; b++) {
    const rows = makeRows(SIZE, devices.slice(0, SIZE)); // each row -> different device -> different partition
    await multi.time(() => client.batch(rows.map((params) => ({ query: INSERT, params })), { prepare: true, logged: true }));
  }

  // (b) 50 rows for the SAME partition (one device, one day) in an unlogged batch.
  const single = newStats();
  for (let b = 0; b < BATCHES; b++) {
    const rows = makeRows(SIZE, [devices[b % devices.length]]);
    // make all rows land in the same (device, day) partition
    const day = rows[0][1];
    await single.time(() => client.batch(rows.map((p) => ({ query: INSERT, params: [p[0], day, p[2], p[3], p[4]] })),
      { prepare: true, logged: false }));
  }

  // (c) The same 5,000 rows as individual writes with bounded concurrency.
  const conc = newStats();
  await runConcurrent(makeRows(BATCHES * SIZE, devices), 64, (p) => conc.time(() => client.execute(INSERT, p)));

  const perRow = (r, rowsPerOp) => ({ ...r, 'rows/sec': Math.round((r.ops * rowsPerOp) / (r['total ms'] / 1000)) });
  console.table([
    perRow(multi.report('LOGGED batch, 50 partitions'), SIZE),
    perRow(single.report('UNLOGGED batch, 1 partition'), SIZE),
    perRow(conc.report('individual writes, 64 in flight'), 1),
  ]);
  console.log('Use a LOGGED batch only when several tables must be updated "all or nothing"');
  console.log('(e.g. devices + devices_by_owner) and you accept the extra cost.');
});
