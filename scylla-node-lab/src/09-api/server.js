'use strict';
/**
 * LESSON 09 (capstone) — A small telemetry HTTP API on ScyllaDB, using only node:http.
 *
 * Start (from the host):
 *   docker compose --profile app up api
 *
 * Try it (another terminal on the host):
 *   curl -s -XPOST localhost:3000/devices -d '{"owner":"nitish","name":"drone-07","type":"quadcopter"}'
 *   curl -s -XPOST localhost:3000/devices/<id>/readings -d '{"temperature":31.2,"battery":88}'
 *   curl -s 'localhost:3000/devices/<id>/readings?limit=5'
 *   curl -s 'localhost:3000/devices/<id>/readings?limit=5&cursor=<nextCursor>'
 *   curl -s localhost:3000/owners/nitish/devices
 *   curl -s localhost:3000/devices/<id>
 *   docker compose run --rm app node src/09-api/load.js <id> 5000 64 http://api:3000
 */
const http = require('node:http');
const repo = require('./repository');
const { driverPkg, shutdown } = require('../lib/db');

const PORT = Number(process.env.PORT || 3000);
const UUID = '([0-9a-f-]{36})';

const routes = [
  ['GET', /^\/health$/, async () => ({ ok: true, driver: driverPkg })],
  ['POST', /^\/devices$/, async (_m, body) => repo.createDevice(body)],
  ['GET', new RegExp(`^/devices/${UUID}$`), async (m) => repo.getDevice(m[1])],
  ['GET', /^\/owners\/([^/]+)\/devices$/, async (m, _b, q) =>
    repo.listDevicesByOwner(decodeURIComponent(m[1]), { limit: Number(q.get('limit') || 50), cursor: q.get('cursor') })],
  ['POST', new RegExp(`^/devices/${UUID}/readings$`), async (m, body) => repo.addReading(m[1], body)],
  ['GET', new RegExp(`^/devices/${UUID}/readings$`), async (m, _b, q) =>
    repo.listReadings(m[1], { day: q.get('day'), limit: Number(q.get('limit') || 50), cursor: q.get('cursor') })],
];

function readJson(req) {
  return new Promise((resolve, reject) => {
    let data = '';
    req.on('data', (c) => { data += c; if (data.length > 1e6) req.destroy(); });
    req.on('end', () => { try { resolve(data ? JSON.parse(data) : {}); } catch (e) { reject(e); } });
  });
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, 'http://x');
  const started = process.hrtime.bigint();
  try {
    for (const [method, re, handler] of routes) {
      const m = url.pathname.match(re);
      if (m && req.method === method) {
        const body = method === 'POST' ? await readJson(req) : undefined;
        const result = await handler(m, body, url.searchParams);
        res.writeHead(result ? (method === 'POST' ? 201 : 200) : 404, { 'content-type': 'application/json' });
        res.end(JSON.stringify(result ?? { error: 'not found' }));
        return;
      }
    }
    res.writeHead(404).end();
  } catch (err) {
    res.writeHead(err instanceof SyntaxError ? 400 : 500, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ error: err.message }));
  } finally {
    const ms = Number(process.hrtime.bigint() - started) / 1e6;
    if (process.env.LOG_REQUESTS) console.log(`${req.method} ${url.pathname} ${res.statusCode} ${ms.toFixed(1)}ms`);
  }
});

(async () => {
  await repo.client.connect(); // connect ONCE at startup; fail fast if the cluster is unreachable
  server.listen(PORT, () => console.log(`telemetry API on :${PORT} using ${driverPkg}`));
})().catch((e) => { console.error(e); process.exit(1); });

// Graceful shutdown: stop accepting requests, let in-flight ones finish, then close the client.
for (const sig of ['SIGINT', 'SIGTERM']) {
  process.on(sig, () => {
    console.log(`\n${sig}: shutting down`);
    server.close(async () => { await shutdown(); process.exit(0); });
    setTimeout(() => process.exit(1), 10_000).unref();
  });
}
