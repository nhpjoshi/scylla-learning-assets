'use strict';
/**
 * LESSON 10 — Reading from a specific node (debugging only!)
 *
 * "Send my query to node X" and "read node X's copy of the data" are NOT the same thing:
 *   - The node you send a query to is only the COORDINATOR.
 *   - The coordinator asks as many REPLICAS as the consistency level needs, and those can be
 *     other nodes. A coordinator that isn't a replica for the key always forwards.
 *   - Even at CL ONE on a replica coordinator, ScyllaDB may pick another replica
 *     (heat-weighted load balancing). Tracing shows what actually happened.
 *
 * This lesson pins a client to ONE node with AllowListPolicy, reads at CL ONE with tracing,
 * and prints which node(s) really served the data.
 *
 * Run:  docker compose run --rm app npm run 10                 (all three nodes, one at a time)
 *       docker compose run --rm app npm run 10 -- scylla-node2 (just one node)
 *
 * Production apps should NOT do this: pinning disables token/shard-aware routing and failover.
 */
const { driver, getClient, runLesson, banner, cl } = require('./lib/db');

const NODES = { 'scylla-node1': '172.30.0.11', 'scylla-node2': '172.30.0.12', 'scylla-node3': '172.30.0.13' };
const { Client, policies } = driver;

function pinnedClient(ip) {
  return new Client({
    contactPoints: [ip],
    localDataCenter: process.env.SCYLLA_LOCAL_DC || 'datacenter1',
    keyspace: process.env.SCYLLA_KEYSPACE || 'iot',
    policies: {
      // Only this host may be used as a coordinator (format "ip:port").
      loadBalancing: new policies.loadBalancing.AllowListPolicy(
        new policies.loadBalancing.RoundRobinPolicy(), [`${ip}:9042`]),
    },
    encoding: { useBigIntAsLong: true },
  });
}

runLesson(async () => {
  const wanted = process.argv[2];
  const targets = wanted ? { [wanted]: NODES[wanted] } : NODES;
  if (wanted && !NODES[wanted]) throw new Error(`unknown node ${wanted}; use one of ${Object.keys(NODES).join(', ')}`);

  // Pick a key to look at using the normal (token-aware) client.
  const main = getClient();
  const row = (await main.execute('SELECT device_id FROM devices LIMIT 1')).first();
  if (!row) throw new Error('No devices yet — run `npm run 02` first.');
  const id = row.device_id;
  console.log(`key: devices.device_id = ${id}`);
  console.log(`replicas (run on host): docker compose exec scylla-node1 nodetool getendpoints iot devices ${id}`);

  for (const [name, ip] of Object.entries(targets)) {
    banner(`Coordinator pinned to ${name} (${ip}), CL ONE`);
    const c = pinnedClient(ip);
    try {
      await c.connect();
      const rs = await c.execute('SELECT name, owner FROM devices WHERE device_id = ?', [id],
        { prepare: true, consistency: cl.one, traceQuery: true });
      console.log('row:', rs.first());
      const trace = await c.metadata.getTrace(rs.info.traceId);
      const sources = [...new Set(trace.events.map((e) => String(e.source)))];
      console.log(`coordinator: ${trace.coordinator}`);
      console.log(`nodes that took part: ${sources.join(', ')}`);
      const served = trace.events
        .filter((e) => /read_data|querying locally|reading|sending a message/i.test(e.activity))
        .map((e) => `  [${e.source}] ${e.thread}  ${e.activity}`);
      if (served.length) console.log(served.join('\n'));
      console.log(sources.length === 1
        ? '-> answered entirely from this node\'s local copy'
        : '-> coordinator fetched from another replica (it is not a replica, or picked another one)');
    } catch (e) {
      console.log(`failed: ${e.message.split('\n')[0]}`);
    } finally {
      await c.shutdown();
    }
  }

  banner('To see exactly what ONE node stores (no coordination, raw storage view)');
  console.log(`docker compose exec scylla-node3 cqlsh -e "SELECT * FROM MUTATION_FRAGMENTS(iot.devices) WHERE device_id = ${id}"`);
  console.log('mutation_source shows whether each piece came from a memtable, the row cache or an SSTable.');
});
