'use strict';
/**
 * LESSON 03 — Prepared statements, routing, and the "IN (...)" trap
 *
 *  - A prepared statement is parsed ONCE on the server; later executions send only an id + values.
 *  - Because the driver knows which bind value is the partition key, it hashes it and sends the
 *    request straight to a replica (token-aware) and, with the Scylla driver, to the right CPU
 *    core on that replica (shard-aware). No extra network hop, no cross-core handoff.
 *  - String-built CQL loses all of that, is re-parsed every time, and invites CQL injection.
 *  - Multi-partition `WHERE pk IN (...)` makes ONE coordinator fan out and wait for the slowest
 *    replica. Many small parallel single-partition queries are usually faster and degrade better.
 */
const { getClient, runLesson, banner, runConcurrent, newStats } = require('./lib/db');

const N = 3000;
const CONCURRENCY = 32;

runLesson(async () => {
  const client = getClient();
  await client.connect();

  const ids = (await client.execute('SELECT device_id FROM devices LIMIT 50')).rows.map((r) => r.device_id);
  if (!ids.length) throw new Error('No devices found — run `npm run 02` first.');
  const pick = (i) => ids[i % ids.length];

  banner(`1. ${N} point reads: string-built (unprepared) vs prepared`);
  const unprepared = newStats();
  await runConcurrent(Array.from({ length: N }, (_, i) => i), CONCURRENCY, (i) => unprepared.time(() =>
    // DON'T DO THIS: literal values in the CQL text. No routing info, parsed on every call.
    client.execute(`SELECT * FROM devices WHERE device_id = ${pick(i)}`, [], { prepare: false })));

  const prepared = newStats();
  await runConcurrent(Array.from({ length: N }, (_, i) => i), CONCURRENCY, (i) => prepared.time(() =>
    // DO THIS: bind markers + prepare:true (our client default). Routed to the owning replica/shard.
    client.execute('SELECT * FROM devices WHERE device_id = ?', [pick(i)], { prepare: true })));

  console.table([unprepared.report('unprepared, literal CQL'), prepared.report('prepared, token/shard-aware')]);
  console.log('On a laptop the gap is modest (everything is local). Across real networks and busy');
  console.log('clusters, the extra coordinator hop and re-parsing show up clearly in p99.');

  banner('2. Fetch 50 partitions: one big IN (...) vs 50 parallel single-partition queries');
  const markers = ids.map(() => '?').join(',');
  const inStats = newStats();
  const parStats = newStats();
  for (let round = 0; round < 30; round++) {
    await inStats.time(() => client.execute(`SELECT * FROM devices WHERE device_id IN (${markers})`, ids));
    await parStats.time(() => Promise.all(ids.map((id) => client.execute('SELECT * FROM devices WHERE device_id = ?', [id]))));
  }
  console.table([inStats.report('IN (50 keys), 1 coordinator'), parStats.report('50 parallel point reads')]);
  console.log('Extra cost of IN: one prepared statement PER LIST LENGTH (cache pollution) and a');
  console.log('coordinator that waits on the slowest of many replicas.');
});
