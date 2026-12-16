'use strict';
/**
 * LESSON 01 — Connecting, topology discovery, shard-awareness and tracing
 *
 * What to notice:
 *  - You give the driver 1..N contact points; it discovers the WHOLE cluster from system.peers.
 *  - The driver opens a pool to every node. @scylladb/driver opens one connection per SHARD
 *    (CPU core) per node, then routes each request to the exact core that owns the data.
 *  - Query tracing shows which node coordinated, which replicas were touched, and which shard
 *    ran each step. This is your #1 tool for "why is this query slow?".
 *
 * Try:  npm run 01                      (shard-aware Scylla driver)
 *       DRIVER=cassandra npm run 01     (token-aware only — compare the system.clients output)
 */
const { getClient, runLesson, banner, types, driverPkg } = require('./lib/db');

runLesson(async () => {
  const client = getClient();

  banner('1. Connect');
  const t0 = Date.now();
  await client.connect();
  console.log(`connected in ${Date.now() - t0} ms using ${driverPkg}`);

  banner('2. Cluster topology (what the driver discovered)');
  const local = (await client.execute(
    'SELECT host_id, data_center, rack, release_version, listen_address FROM system.local', [], { prepare: false })).first();
  const peers = (await client.execute(
    'SELECT host_id, data_center, rack, peer FROM system.peers', [], { prepare: false })).rows;
  console.log('answered by :', String(local.listen_address), local.data_center, local.rack, 'ScyllaDB', local.release_version);
  for (const p of peers) console.log('peer        :', String(p.peer), p.data_center, p.rack);

  if (typeof client.getState === 'function') {
    try {
      const state = client.getState();
      const hosts = state.getConnectedHosts();
      console.log('\nPer-host pool state (driver side):', hosts.length ? '' : 'not reported by this driver (use system.clients below)');
      for (const host of hosts) {
        console.log(`  ${host.address}  open connections: ${state.getOpenConnections(host)}  in-flight: ${state.getInFlightQueries(host)}`);
      }
    } catch (e) {
      console.log('(getState() not available in this driver version:', e.message, ')');
    }
  }

  banner('3. Connections per shard (server side, from system.clients on the answering node)');
  // system.clients is node-local: you see the connections that ONE node holds.
  // With the Scylla driver you should see connections spread over shard 0 and 1 (we run --smp 2).
  const clients = (await client.execute('SELECT * FROM system.clients', [], { prepare: false })).rows;
  const byShard = {};
  for (const c of clients) {
    const key = `${c.driver_name || c.client_type || 'unknown'} | shard ${c.shard_id}`;
    byShard[key] = (byShard[key] || 0) + 1;
  }
  console.table(byShard);
  console.log('Check every node from cqlsh:');
  console.log('  docker compose exec scylla-node2 cqlsh -e "SELECT address, port, shard_id, driver_name FROM system.clients"');

  banner('4. Write + traced read (see coordinator, replicas and shards)');
  const deviceId = types.Uuid.random();
  await client.execute(
    'INSERT INTO devices (device_id, owner, name, type, created_at) VALUES (?, ?, ?, ?, ?)',
    [deviceId, 'nitish', 'drone-01', 'quadcopter', new Date()]);

  const rs = await client.execute('SELECT * FROM devices WHERE device_id = ?', [deviceId], { traceQuery: true });
  console.log('row:', rs.first());
  const trace = await client.metadata.getTrace(rs.info.traceId);
  console.log(`\ncoordinator: ${trace.coordinator}  duration: ${trace.duration} µs  request: ${trace.request}`);
  for (const e of trace.events) {
    console.log(`  [${String(e.source).padEnd(12)}] ${String(e.thread).padEnd(8)} +${String(e.elapsed).padStart(6)}µs  ${e.activity}`);
  }
  console.log(`\nWhich nodes own this partition?  docker compose exec scylla-node1 nodetool getendpoints iot devices ${deviceId}`);
});
