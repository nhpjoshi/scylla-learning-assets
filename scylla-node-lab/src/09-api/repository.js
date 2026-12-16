'use strict';
/**
 * Data-access layer for the capstone API. Everything the lessons taught, in "production shape":
 *  - CQL lives here as constants (stable text -> one cached prepared statement each).
 *  - Every query hits one partition and is prepared (token/shard-aware routing).
 *  - Idempotent writes are flagged so the driver may retry/speculate safely.
 *  - Multi-table writes that must stay in sync use a LOGGED batch (its legitimate use).
 *  - Lists are paged with opaque cursors, never OFFSET/ALLOW FILTERING.
 */
const { getClient, types, dayBucket } = require('../lib/db');

const CQL = {
  insertDevice: 'INSERT INTO devices (device_id, owner, name, type, created_at) VALUES (?, ?, ?, ?, ?)',
  insertDeviceByOwner: 'INSERT INTO devices_by_owner (owner, device_id, name, type) VALUES (?, ?, ?, ?)',
  getDevice: 'SELECT device_id, owner, name, type, created_at FROM devices WHERE device_id = ?',
  listByOwner: 'SELECT device_id, name, type FROM devices_by_owner WHERE owner = ?',
  insertReading: 'INSERT INTO readings_by_device_day (device_id, day, ts, temperature, battery) VALUES (?, ?, ?, ?, ?)',
  listReadings: 'SELECT ts, temperature, battery FROM readings_by_device_day WHERE device_id = ? AND day = ?',
  incCounter: 'UPDATE device_counters SET value = value + 1 WHERE device_id = ? AND metric = ?',
  getCounters: 'SELECT metric, value FROM device_counters WHERE device_id = ?',
};

const client = getClient();

const encodeCursor = (pageState) => (pageState ? Buffer.from(pageState, 'hex').toString('base64url') : null);
const decodeCursor = (cursor) => (cursor ? Buffer.from(cursor, 'base64url').toString('hex') : undefined);

async function createDevice({ owner, name, type }) {
  const id = types.Uuid.random();
  // Two tables must agree -> LOGGED batch guarantees both eventually apply (not isolation!).
  await client.batch([
    { query: CQL.insertDevice, params: [id, owner, name, type, new Date()] },
    { query: CQL.insertDeviceByOwner, params: [owner, id, name, type] },
  ], { prepare: true, logged: true, isIdempotent: true });
  return { device_id: id.toString(), owner, name, type };
}

async function getDevice(id) {
  const row = (await client.execute(CQL.getDevice, [types.Uuid.fromString(id)])).first();
  if (!row) return null;
  const counters = (await client.execute(CQL.getCounters, [row.device_id])).rows;
  return {
    ...row,
    device_id: row.device_id.toString(),
    counters: Object.fromEntries(counters.map((c) => [c.metric, Number(c.value)])),
  };
}

async function listDevicesByOwner(owner, { limit = 50, cursor } = {}) {
  const rs = await client.execute(CQL.listByOwner, [owner], { fetchSize: limit, pageState: decodeCursor(cursor) });
  return { items: rs.rows.map((r) => ({ ...r, device_id: r.device_id.toString() })), nextCursor: encodeCursor(rs.pageState) };
}

async function addReading(id, { temperature, battery, ts }) {
  const deviceId = types.Uuid.fromString(id);
  const at = ts ? new Date(ts) : new Date();
  await client.execute(CQL.insertReading, [deviceId, dayBucket(at), at, temperature, battery], { isIdempotent: true });
  // Counter update: not idempotent, so it's a separate, non-retried write. Metrics-grade accuracy.
  client.execute(CQL.incCounter, [deviceId, 'readings']).catch(() => {});
  return { device_id: id, ts: at.toISOString() };
}

async function listReadings(id, { day, limit = 50, cursor } = {}) {
  const bucket = day ? types.LocalDate.fromString(day) : dayBucket();
  const rs = await client.execute(CQL.listReadings, [types.Uuid.fromString(id), bucket],
    { fetchSize: Math.min(limit, 1000), pageState: decodeCursor(cursor) });
  return {
    items: rs.rows.map((r) => ({ ts: r.ts.toISOString(), temperature: r.temperature, battery: r.battery })),
    nextCursor: encodeCursor(rs.pageState),
  };
}

module.exports = { client, createDevice, getDevice, listDevicesByOwner, addReading, listReadings };
