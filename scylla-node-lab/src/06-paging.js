'use strict';
/**
 * LESSON 06 — Reading large results: paging, cursors, streaming
 *
 *  - The driver never pulls a huge result in one response. It fetches `fetchSize` rows per page.
 *  - For APIs: return one page + an opaque cursor (pageState). The client sends the cursor back
 *    to get the next page. There is no OFFSET in CQL — and you don't want one.
 *  - For jobs/exports: iterate with `for await` or stream(); the next page is fetched only when
 *    you consume the current one, so memory stays flat.
 */
const { getClient, runLesson, banner, types, runConcurrent, dayBucket } = require('./lib/db');

const ROWS = 5000;

runLesson(async () => {
  const client = getClient();
  await client.connect();

  const deviceId = types.Uuid.random();
  const now = new Date();
  const day = dayBucket(now);

  banner(`Seeding ${ROWS} readings into ONE partition`);
  await runConcurrent(Array.from({ length: ROWS }, (_, i) => i), 128, (i) => client.execute(
    'INSERT INTO readings_by_device_day (device_id, day, ts, temperature, battery) VALUES (?, ?, ?, ?, ?)',
    [deviceId, day, new Date(now.getTime() - i * 1000), 20 + (i % 15), 100 - (i % 100)]));
  console.log('done');

  const query = 'SELECT ts, temperature FROM readings_by_device_day WHERE device_id = ? AND day = ?';
  const params = [deviceId, day];

  banner('1. API-style pagination with an opaque cursor');
  // What a REST handler does: read ONE page, hand the cursor to the caller.
  async function getPage(cursor, pageSize = 20) {
    const rs = await client.execute(query, params, {
      fetchSize: pageSize,
      pageState: cursor ? Buffer.from(cursor, 'base64url').toString('hex') : undefined,
    });
    return {
      items: rs.rows.map((r) => ({ ts: r.ts.toISOString(), temperature: r.temperature })),
      // pageState is a hex string; base64url keeps it URL-friendly. In production, sign or
      // encrypt it so callers can't tamper with it.
      nextCursor: rs.pageState ? Buffer.from(rs.pageState, 'hex').toString('base64url') : null,
    };
  }
  let page = await getPage(null);
  console.log('page 1:', page.items.slice(0, 2), '... cursor:', page.nextCursor?.slice(0, 24) + '...');
  page = await getPage(page.nextCursor);
  console.log('page 2:', page.items.slice(0, 2));

  banner('2. Process everything with async iteration (auto paging, flat memory)');
  const rs = await client.execute(query, params, { fetchSize: 1000 });
  let count = 0;
  let sum = 0;
  for await (const row of rs) {
    count++;
    sum += row.temperature;
  }
  console.log(`rows: ${count}, avg temperature: ${(sum / count).toFixed(2)}  (fetched 1000 rows per round trip)`);

  banner('3. Stream (e.g. CSV export piped to a file or HTTP response)');
  let streamed = 0;
  await new Promise((resolve, reject) => {
    client.stream(query, params, { prepare: true, fetchSize: 1000 })
      .on('readable', function onReadable() {
        let row;
        while ((row = this.read())) streamed++;
      })
      .on('end', resolve)
      .on('error', reject);
  });
  console.log(`streamed ${streamed} rows`);

  console.log('\nAvoid: `SELECT count(*) FROM big_table` and full-table SELECTs from request handlers.');
  console.log('If you must scan a table, do it the parallel way — see lesson 08.');
});
