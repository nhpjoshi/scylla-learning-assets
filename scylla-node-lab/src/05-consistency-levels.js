'use strict';
/**
 * LESSON 05 — Consistency levels and surviving node failure
 *
 * RF = 3 (every row lives on 3 nodes). The consistency level (CL) says how many replicas must
 * answer before the driver returns:
 *   ONE           1 replica  — fastest, may read stale data
 *   LOCAL_QUORUM  2 of 3     — default for most apps; survives 1 node down
 *   ALL           3 of 3     — fails as soon as any replica is down
 * Strong consistency rule: R + W > RF  ->  LOCAL_QUORUM writes + LOCAL_QUORUM reads (2 + 2 > 3).
 *
 * Experiment:
 *   1) npm run 05                                   all CLs succeed
 *   2) docker compose stop scylla-node3             (on your host)
 *   3) npm run 05                                   ALL fails, LOCAL_QUORUM and ONE still work
 *   4) docker compose start scylla-node3            node comes back; hinted handoff + repair catch it up
 */
const { getClient, runLesson, banner, cl, types, newStats } = require('./lib/db');

const LEVELS = [
  ['ONE', cl.one],
  ['LOCAL_QUORUM', cl.localQuorum],
  ['ALL', cl.all],
];

runLesson(async () => {
  const client = getClient();
  await client.connect();
  const deviceId = types.Uuid.random();

  banner('Writes and reads at different consistency levels (200 ops each)');
  const rows = [];
  for (const [name, consistency] of LEVELS) {
    const w = newStats();
    const r = newStats();
    let error = '';
    try {
      for (let i = 0; i < 200; i++) {
        // isIdempotent: true tells the driver it is SAFE to retry this statement or send a
        // speculative copy to another replica. INSERTs/UPDATEs with explicit values are idempotent;
        // counter updates and list appends are NOT.
        await w.time(() => client.execute(
          'INSERT INTO devices (device_id, owner, name, type, created_at) VALUES (?, ?, ?, ?, ?)',
          [deviceId, 'cl-test', `v${i}`, 'tracker', new Date()],
          { consistency, isIdempotent: true }));
        await r.time(() => client.execute('SELECT name FROM devices WHERE device_id = ?', [deviceId], { consistency }));
      }
    } catch (e) {
      error = `${e.name}: ${e.message.split('\n')[0].slice(0, 90)}`;
    }
    const wr = w.report(`write ${name}`);
    const rr = r.report(`read  ${name}`);
    rows.push({ CL: name, 'write p50': wr['p50 ms'], 'write p99': wr['p99 ms'], 'read p50': rr['p50 ms'], 'read p99': rr['p99 ms'], result: error || 'OK' });
  }
  console.table(rows);

  banner('Node status');
  const peers = (await client.execute('SELECT peer FROM system.peers', [], { prepare: false })).rows;
  console.log(`peers known to the answering node: ${peers.map((p) => String(p.peer)).join(', ')}`);
  console.log('Check from the host:  docker compose exec scylla-node1 nodetool status');
  console.log('\nNow stop a node (docker compose stop scylla-node3) and run this lesson again.');
});
