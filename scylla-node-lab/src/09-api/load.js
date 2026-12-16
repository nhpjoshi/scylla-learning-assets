'use strict';
/**
 * Tiny load generator for the capstone API: N POSTs with bounded concurrency.
 *   node src/09-api/load.js <deviceId> [requests=5000] [concurrency=64] [baseUrl=http://localhost:3000]
 * Run it inside the app container while the API service is up:
 *   docker compose run --rm app node src/09-api/load.js <id> 5000 64 http://api:3000
 * (or from the host with Node 20+ installed: node src/09-api/load.js <id>)
 */
const [deviceId, total = '5000', conc = '64', base = 'http://localhost:3000'] = process.argv.slice(2);
if (!deviceId) { console.error('usage: node src/09-api/load.js <deviceId> [requests] [concurrency] [baseUrl]'); process.exit(1); }

(async () => {
  const N = Number(total);
  const lat = [];
  let next = 0;
  let errors = 0;
  const t0 = Date.now();
  async function lane() {
    while (next < N) {
      next++;
      const s = performance.now();
      const r = await fetch(`${base}/devices/${deviceId}/readings`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ temperature: 20 + Math.random() * 10, battery: 50 }),
      }).catch(() => null);
      if (!r || !r.ok) errors++;
      lat.push(performance.now() - s);
    }
  }
  await Promise.all(Array.from({ length: Number(conc) }, lane));
  lat.sort((a, b) => a - b);
  const secs = (Date.now() - t0) / 1000;
  console.table([{ requests: N, errors, 'req/sec': Math.round(N / secs), 'p50 ms': lat[Math.floor(N * 0.5)].toFixed(1), 'p99 ms': lat[Math.floor(N * 0.99)].toFixed(1) }]);
})();
