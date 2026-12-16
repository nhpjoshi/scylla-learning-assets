'use strict';
/**
 * LESSON 07 — TTL, Lightweight Transactions (LWT) and counters
 *
 * TTL       Data that expires by itself. Prefer a table-level default_time_to_live (set on
 *           readings_by_device_day) + TimeWindowCompactionStrategy, so whole files expire at once
 *           instead of creating scattered tombstones.
 * LWT       `IF NOT EXISTS` / `IF col = ?` give compare-and-set with linearizable semantics.
 *           They cost extra round trips between replicas -> use for the rare operations that need
 *           them (unique usernames, idempotency keys), never for the hot path by default.
 * Counters  Distributed increments. Not idempotent: a retried increment may be applied twice,
 *           so the driver will not retry them for you. Fine for metrics, not for money.
 */
const { getClient, runLesson, banner, types, runConcurrent, newStats, dayBucket, cl } = require('./lib/db');

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

runLesson(async () => {
  const client = getClient();
  await client.connect();

  banner('1. TTL: a row that deletes itself');
  const deviceId = types.Uuid.random();
  const ts = new Date();
  await client.execute(
    'INSERT INTO readings_by_device_day (device_id, day, ts, temperature, battery) VALUES (?, ?, ?, ?, ?) USING TTL 8',
    [deviceId, dayBucket(ts), ts, 31.5, 77]);
  const q = 'SELECT temperature, TTL(temperature) AS ttl, WRITETIME(temperature) AS wt FROM readings_by_device_day WHERE device_id = ? AND day = ?';
  const row = (await client.execute(q, [deviceId, dayBucket(ts)])).first();
  console.log(`temperature=${row.temperature}  ttl=${row.ttl}s  writetime=${row.wt} (µs since epoch)`);
  console.log('waiting 10s ...');
  await sleep(10_000);
  const after = await client.execute(q, [deviceId, dayBucket(ts)]);
  console.log(`rows after TTL expired: ${after.rowLength}`);

  banner('2. LWT: unique username registration');
  const username = `nitish_${Date.now()}`;
  const register = (userId) => client.execute(
    'INSERT INTO usernames (username, user_id, created_at) VALUES (?, ?, ?) IF NOT EXISTS',
    [username, userId, new Date()],
    { serialConsistency: cl.localSerial }); // LWT stays inside the local DC
  const first = await register(types.Uuid.random());
  const second = await register(types.Uuid.random());
  console.log(`first attempt applied:  ${first.wasApplied()}`);
  console.log(`second attempt applied: ${second.wasApplied()}  (existing owner: ${second.first().user_id})`);

  banner('3. Cost of LWT vs a plain write (300 each)');
  const plain = newStats();
  const lwt = newStats();
  for (let i = 0; i < 300; i++) {
    await plain.time(() => client.execute(
      'INSERT INTO usernames (username, user_id, created_at) VALUES (?, ?, ?)', [`plain_${i}_${Date.now()}`, types.Uuid.random(), new Date()]));
    await lwt.time(() => client.execute(
      'INSERT INTO usernames (username, user_id, created_at) VALUES (?, ?, ?) IF NOT EXISTS',
      [`lwt_${i}_${Date.now()}`, types.Uuid.random(), new Date()], { serialConsistency: cl.localSerial }));
  }
  console.table([plain.report('plain INSERT'), lwt.report('INSERT ... IF NOT EXISTS')]);

  banner('4. Counters: 1,000 concurrent increments');
  const counterDevice = types.Uuid.random();
  await runConcurrent(Array.from({ length: 1000 }, (_, i) => i), 64, () => client.execute(
    'UPDATE device_counters SET value = value + 1 WHERE device_id = ? AND metric = ?',
    [counterDevice, 'telemetry_messages']));
  const c = (await client.execute(
    'SELECT value FROM device_counters WHERE device_id = ? AND metric = ?', [counterDevice, 'telemetry_messages'])).first();
  console.log(`counter value: ${c.value} (a BigInt because of useBigIntAsLong)`);
});
