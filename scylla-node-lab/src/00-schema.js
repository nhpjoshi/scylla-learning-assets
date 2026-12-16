'use strict';
/**
 * LESSON 00 — Keyspace & tables (query-first data modeling)
 *
 * In ScyllaDB you design tables from the QUERIES your app runs, not from entities.
 * One query pattern ≈ one table. Duplicating data across tables is normal and cheap.
 *
 * Use case for every lesson: an IoT/telemetry platform.
 *   Q1  Get a device by id                         -> devices
 *   Q2  List devices of an owner                   -> devices_by_owner
 *   Q3  Latest N readings of a device for a day    -> readings_by_device_day
 *   Q4  Readings of a device in a time window      -> readings_by_device_day (clustering range)
 *   Q5  Unique usernames (needs a uniqueness check)-> usernames (LWT)
 *   Q6  Per-device event counters                  -> device_counters
 *
 * Run:  npm run 00            (create if missing)
 *       npm run 00 -- --reset (drop keyspace and recreate)
 */
const { getAdminClient, runLesson, banner, KEYSPACE } = require('./lib/db');

const statements = [
  // RF=3 with NetworkTopologyStrategy is the production default. Always use NTS (even with one DC)
  // so you can add a DC later without a schema rewrite. Tablets are the default in 2026.x:
  // data is split into small "tablets" that ScyllaDB moves/splits automatically as you scale.
  `CREATE KEYSPACE IF NOT EXISTS ${KEYSPACE}
     WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 3}`,

  // Q1 — lookup by primary key: the cheapest possible read.
  `CREATE TABLE IF NOT EXISTS ${KEYSPACE}.devices (
     device_id  uuid PRIMARY KEY,
     owner      text,
     name       text,
     type       text,
     created_at timestamp
   )`,

  // Q2 — the same data, partitioned by owner. The app writes to both tables (denormalization).
  `CREATE TABLE IF NOT EXISTS ${KEYSPACE}.devices_by_owner (
     owner     text,
     device_id uuid,
     name      text,
     type      text,
     PRIMARY KEY ((owner), device_id)
   )`,

  // Q3/Q4 — time series. Partition key = (device_id, day): a "bucket" per device per day keeps
  // partitions bounded (rule of thumb: well under ~100 MB / ~100k rows) no matter how long a device
  // lives. Clustering by ts DESC makes "latest N" a sequential read from the start of the partition.
  // TWCS compacts time-series data by time window; default TTL expires old data automatically.
  `CREATE TABLE IF NOT EXISTS ${KEYSPACE}.readings_by_device_day (
     device_id   uuid,
     day         date,
     ts          timestamp,
     temperature double,
     battery     int,
     PRIMARY KEY ((device_id, day), ts)
   ) WITH CLUSTERING ORDER BY (ts DESC)
     AND compaction = {'class': 'TimeWindowCompactionStrategy',
                       'compaction_window_unit': 'DAYS', 'compaction_window_size': 1}
     AND default_time_to_live = 2592000`,

  // ANTI-PATTERN on purpose (lesson 02): partitioned by a low-cardinality column.
  // Only a handful of partitions -> most shards in the cluster sit idle, a few get everything,
  // and partitions grow forever ("large partitions").
  `CREATE TABLE IF NOT EXISTS ${KEYSPACE}.readings_by_type_bad (
     device_type text,
     ts          timestamp,
     device_id   uuid,
     temperature double,
     PRIMARY KEY ((device_type), ts, device_id)
   )`,

  // Q5 — uniqueness needs Lightweight Transactions (Paxos/Raft round trips; use sparingly).
  `CREATE TABLE IF NOT EXISTS ${KEYSPACE}.usernames (
     username   text PRIMARY KEY,
     user_id    uuid,
     created_at timestamp
   )`,

  // Q6 — counters live in their own tables (only key columns + counter columns allowed).
  `CREATE TABLE IF NOT EXISTS ${KEYSPACE}.device_counters (
     device_id uuid,
     metric    text,
     value     counter,
     PRIMARY KEY ((device_id), metric)
   )`,
];

runLesson(async () => {
  const client = getAdminClient();
  await client.connect();

  if (process.argv.includes('--reset')) {
    banner(`Dropping keyspace ${KEYSPACE}`);
    await client.execute(`DROP KEYSPACE IF EXISTS ${KEYSPACE}`, [], { prepare: false });
  }

  banner('Creating keyspace and tables');
  for (const cql of statements) {
    // DDL is executed unprepared, one statement at a time. The driver waits for schema agreement
    // between nodes before returning, so the next statement sees the new schema everywhere.
    await client.execute(cql, [], { prepare: false });
    console.log('  ✔', cql.split('\n')[0].replace(/\s+/g, ' ').trim());
  }

  const rs = await client.execute(
    'SELECT table_name FROM system_schema.tables WHERE keyspace_name = ?', [KEYSPACE]);
  console.log(`\nTables in ${KEYSPACE}:`, rs.rows.map((r) => r.table_name).join(', '));
  console.log('\nTip: docker compose exec scylla-node1 cqlsh -e "DESCRIBE KEYSPACE iot"');
});
