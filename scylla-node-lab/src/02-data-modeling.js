'use strict';
/**
 * LESSON 02 — Data modeling: partition keys, clustering keys, denormalization, bucketing
 *
 * Rules this lesson demonstrates:
 *  1. Every read should hit ONE partition (WHERE on the full partition key).
 *  2. Partition keys need HIGH cardinality relative to the cluster's total shard count
 *     (here 3 nodes x 2 shards = 6; in production thousands). Too few partitions = idle shards.
 *  3. Bound partition growth with a time bucket (device_id, day).
 *  4. Clustering columns give you sorting + range queries inside a partition for free.
 *  5. Need another access path? Write a second table (denormalize) from the app.
 *  6. If CQL asks for ALLOW FILTERING, your model doesn't fit the query. Don't add it — remodel.
 */
const { getClient, runLesson, banner, types, runConcurrent, newStats, dayBucket } = require('./lib/db');

const OWNERS = ['nitish', 'priya', 'arjun', 'meera', 'kabir'];
const TYPES = ['quadcopter', 'weather-station', 'tracker'];
const DEVICES = 50;
const READINGS_PER_DEVICE_PER_DAY = 200;

runLesson(async () => {
  const client = getClient();
  await client.connect();

  const insDevice = 'INSERT INTO devices (device_id, owner, name, type, created_at) VALUES (?, ?, ?, ?, ?)';
  const insByOwner = 'INSERT INTO devices_by_owner (owner, device_id, name, type) VALUES (?, ?, ?, ?)';
  const insGood = 'INSERT INTO readings_by_device_day (device_id, day, ts, temperature, battery) VALUES (?, ?, ?, ?, ?)';
  const insBad = 'INSERT INTO readings_by_type_bad (device_type, ts, device_id, temperature) VALUES (?, ?, ?, ?)';

  banner(`1. Seed ${DEVICES} devices (written to TWO tables = denormalization)`);
  const devices = Array.from({ length: DEVICES }, (_, i) => ({
    id: types.Uuid.random(),
    owner: OWNERS[i % OWNERS.length],
    name: `device-${String(i).padStart(3, '0')}`,
    type: TYPES[i % TYPES.length],
  }));
  await runConcurrent(devices, 50, async (d) => {
    // Two independent writes, sent in parallel. No batch needed: each is idempotent,
    // so a retry can simply re-run both.
    await Promise.all([
      client.execute(insDevice, [d.id, d.owner, d.name, d.type, new Date()]),
      client.execute(insByOwner, [d.owner, d.id, d.name, d.type]),
    ]);
  });
  console.log('done');

  banner(`2. Seed readings: ${DEVICES} devices x 2 days x ${READINGS_PER_DEVICE_PER_DAY} (good AND bad model)`);
  const now = Date.now();
  const jobs = [];
  for (const d of devices) {
    for (let day = 0; day < 2; day++) {
      for (let r = 0; r < READINGS_PER_DEVICE_PER_DAY; r++) {
        const ts = new Date(now - day * 86_400_000 - r * 60_000);
        jobs.push({ d, ts, temp: +(20 + Math.random() * 15).toFixed(2), battery: 100 - (r % 100) });
      }
    }
  }
  const stats = newStats();
  await runConcurrent(jobs, 128, (j) => stats.time(() => Promise.all([
    client.execute(insGood, [j.d.id, dayBucket(j.ts), j.ts, j.temp, j.battery]),
    client.execute(insBad, [j.d.type, j.ts, j.d.id, j.temp]),
  ])));
  console.table([stats.report('seed (2 writes per op)')]);
  console.log(`good model -> ${DEVICES * 2} partitions (one per device per day), each bounded to a day of data`);
  console.log(`bad model  -> ${TYPES.length} partitions, growing forever, landing on at most ${TYPES.length} replica sets`);

  const dev = devices[0];

  banner('3. Q1 + Q2: point lookup and owner listing');
  console.log(( await client.execute('SELECT * FROM devices WHERE device_id = ?', [dev.id])).first());
  const owned = await client.execute('SELECT device_id, name, type FROM devices_by_owner WHERE owner = ?', [dev.owner]);
  console.log(`${dev.owner} owns ${owned.rowLength} devices, e.g.`, owned.rows.slice(0, 3).map((r) => r.name));

  banner('4. Q3 + Q4: latest N, and a time window, inside ONE partition');
  const today = dayBucket(new Date(now));
  const latest = await client.execute(
    'SELECT ts, temperature, battery FROM readings_by_device_day WHERE device_id = ? AND day = ? LIMIT 5',
    [dev.id, today]);
  console.table(latest.rows.map((r) => ({ ts: r.ts.toISOString(), temperature: r.temperature, battery: r.battery })));

  const from = new Date(now - 30 * 60_000);
  const win = await client.execute(
    'SELECT count(*) AS n FROM readings_by_device_day WHERE device_id = ? AND day = ? AND ts >= ? AND ts <= ?',
    [dev.id, today, from, new Date(now)]);
  console.log(`readings in the last 30 min: ${win.first().n}`);

  banner('5. Same question, good model vs bad model (latency)');
  const good = newStats();
  const bad = newStats();
  for (let i = 0; i < 50; i++) {
    await good.time(() => client.execute(
      'SELECT ts, temperature FROM readings_by_device_day WHERE device_id = ? AND day = ? LIMIT 10', [dev.id, today]));
    // The bad model can only answer by scanning the whole type partition and filtering.
    await bad.time(() => client.execute(
      'SELECT ts, temperature FROM readings_by_type_bad WHERE device_type = ? AND device_id = ? LIMIT 10 ALLOW FILTERING',
      [dev.type, dev.id]));
  }
  console.table([good.report('good: (device_id, day) partition'), bad.report('bad: type partition + ALLOW FILTERING')]);
  console.log('The gap grows with data volume: the bad query reads the whole partition to return 10 rows.');

  banner('6. What happens when the model does not fit the query');
  try {
    await client.execute('SELECT * FROM readings_by_device_day WHERE temperature > ?', [30]);
  } catch (e) {
    console.log('ScyllaDB refused:', e.message.split('\n')[0]);
    console.log('-> The fix is a new table keyed for this query (or an index/MV), not ALLOW FILTERING.');
  }

  console.log('\nInspect partitions from the server side:');
  console.log('  docker compose exec scylla-node1 nodetool tablestats iot.readings_by_type_bad');
  console.log('  docker compose exec scylla-node1 nodetool toppartitions iot readings_by_type_bad 10000');
});
