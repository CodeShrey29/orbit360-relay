// End-to-end smoke test: node test.js
process.env.STITCHER_TOKEN = 'tok'; process.env.SENDER_KEY = 'sk';
process.env.DATA_DIR = require('os').tmpdir() + '/o360test' + Date.now();
const assert = require('assert');
const server = require('./server');
(async () => {
  await new Promise((r) => server.listen(0, r));
  const base = 'http://127.0.0.1:' + server.address().port;
  const S = { 'x-sender-key': 'sk' }, W = { Authorization: 'Bearer tok' };
  const j = (r) => r.json();

  // auth checks
  assert.equal((await fetch(base + '/api/jobs', { method: 'POST' })).status, 401);
  assert.equal((await fetch(base + '/api/stitcher/next')).status, 401);

  let job = await j(await fetch(base + '/api/jobs', { method: 'POST', headers: { ...S, 'Content-Type': 'application/json' }, body: '{"label":"t"}' }));
  const H = { 'x-job-secret': job.secret };
  assert.equal((await fetch(base + '/api/jobs/' + job.id, { headers: { 'x-job-secret': 'wrong' } })).status, 404);
  assert.equal((await fetch(base + '/api/stitcher/next', { headers: W })).status, 204);           // not submitted yet

  for (const n of ['001_b.jpg', '000_a.jpg'])
    assert.equal((await fetch(base + '/api/jobs/' + job.id + '/files/' + n, { method: 'PUT', headers: H, body: Buffer.from('img' + n) })).status, 200);
  assert.equal((await fetch(base + '/api/jobs/' + job.id + '/files/..%2Fevil', { method: 'PUT', headers: H, body: 'x' })).status, 400);
  const upSt = await j(await fetch(base + '/api/jobs/' + job.id, { headers: H })); assert.deepEqual(upSt.uploadedFiles, ['001_b.jpg', '000_a.jpg']);
  assert.equal((await fetch(base + '/api/jobs/' + job.id + '/submit', { method: 'POST', headers: H })).status, 200);
  assert.equal((await fetch(base + '/api/jobs/' + job.id + '/files/c.jpg', { method: 'PUT', headers: H, body: 'x' })).status, 409);

  assert.equal((await j(await fetch(base + '/api/jobs/' + job.id, { headers: H }))).state, 'queued');
  const next = await j(await fetch(base + '/api/stitcher/next', { headers: W }));
  assert.equal(next.id, job.id); assert.equal(next.files.length, 2);
  assert.equal((await fetch(base + '/api/stitcher/next', { headers: W })).status, 204);           // already claimed

  const f = await fetch(base + '/api/stitcher/jobs/' + job.id + '/files/000_a.jpg', { headers: W });
  assert.equal(await f.text(), 'img000_a.jpg');
  await fetch(base + '/api/stitcher/jobs/' + job.id + '/progress', { method: 'POST', headers: W, body: '{"pct":55}' });
  let st = await j(await fetch(base + '/api/jobs/' + job.id, { headers: H }));
  assert.equal(st.state, 'processing'); assert.equal(st.progress, 55);

  assert.equal((await fetch(base + '/api/jobs/' + job.id + '/result', { headers: H })).status, 409);
  await fetch(base + '/api/stitcher/jobs/' + job.id + '/result', { method: 'PUT', headers: W, body: Buffer.from('PANO') });
  st = await j(await fetch(base + '/api/jobs/' + job.id, { headers: H }));
  assert.equal(st.state, 'done');
  assert.equal(await (await fetch(base + '/api/jobs/' + job.id + '/result', { headers: H })).text(), 'PANO');

  // failure path
  job = await j(await fetch(base + '/api/jobs', { method: 'POST', headers: S, body: '{}' }));
  const H2 = { 'x-job-secret': job.secret };
  await fetch(base + '/api/jobs/' + job.id + '/files/a.jpg', { method: 'PUT', headers: H2, body: 'x' });
  await fetch(base + '/api/jobs/' + job.id + '/submit', { method: 'POST', headers: H2 });
  await fetch(base + '/api/stitcher/next', { headers: W });
  await fetch(base + '/api/stitcher/jobs/' + job.id + '/fail', { method: 'POST', headers: W, body: '{"error":"no overlap"}' });
  st = await j(await fetch(base + '/api/jobs/' + job.id, { headers: H2 }));
  assert.equal(st.state, 'failed'); assert.equal(st.error, 'no overlap');

  // v2: long-poll, cancel, health privacy, stats, delete-after-download
  let t0 = Date.now();
  assert.equal((await fetch(base + '/api/stitcher/next?wait=1', { headers: W })).status, 204);
  assert.ok(Date.now() - t0 >= 800, 'long poll should wait');
  job = await j(await fetch(base + '/api/jobs', { method: 'POST', headers: S, body: '{}' }));
  const H3 = { 'x-job-secret': job.secret };
  const lp = fetch(base + '/api/stitcher/next?wait=10', { headers: W });
  await new Promise((r) => setTimeout(r, 500));
  await fetch(base + '/api/jobs/' + job.id + '/files/a.jpg', { method: 'PUT', headers: H3, body: 'x' });
  await fetch(base + '/api/jobs/' + job.id + '/submit', { method: 'POST', headers: H3 });
  const got = await lp; assert.equal(got.status, 200); assert.equal((await got.json()).id, job.id);
  assert.equal((await fetch(base + '/api/jobs/' + job.id, { method: 'DELETE', headers: H3 })).status, 200);
  assert.equal((await fetch(base + '/api/jobs/' + job.id, { headers: H3 })).status, 404);
  const hh = await j(await fetch(base + '/health')); assert.deepEqual(Object.keys(hh).sort(), ['avgJobSec', 'needsKey', 'ok', 'storage', 'version']);
  const stt = await j(await fetch(base + '/api/stitcher/stats', { headers: W })); assert.ok(stt.totalStitched >= 1);
  assert.equal((await fetch(base + '/api/stitcher/stats')).status, 401);
  assert.equal((await fetch(base + '/')).headers.get('referrer-policy'), 'no-referrer');
  assert.ok((await (await fetch(base + '/')).text()).includes('Orbit360'));

  // ---- v4: checksums, resumable (Range) result download, ack-based deletion ----
  const crypto = require('crypto');
  const sha = (b) => crypto.createHash('sha256').update(b).digest('hex');
  job = await j(await fetch(base + '/api/jobs', { method: 'POST', headers: S, body: '{}' }));
  const H4 = { 'x-job-secret': job.secret };
  const frame = Buffer.from('FRAMEDATA-0123456789');
  // damaged upload is rejected, intact upload accepted
  assert.equal((await fetch(base + '/api/jobs/' + job.id + '/files/a.jpg', { method: 'PUT', headers: { ...H4, 'x-content-sha256': sha('other') }, body: frame })).status, 422);
  assert.equal((await fetch(base + '/api/jobs/' + job.id + '/files/a.jpg', { method: 'PUT', headers: { ...H4, 'x-content-sha256': sha(frame) }, body: frame })).status, 200);
  await fetch(base + '/api/jobs/' + job.id + '/submit', { method: 'POST', headers: H4 });
  await fetch(base + '/api/stitcher/next', { headers: W });
  // stitcher uploads a "panorama"; wrong checksum refused, right one stored
  const pano = crypto.randomBytes(100000);
  assert.equal((await fetch(base + '/api/stitcher/jobs/' + job.id + '/result', { method: 'PUT', headers: { ...W, 'x-content-sha256': sha('nope') }, body: pano })).status, 422);
  assert.equal((await fetch(base + '/api/stitcher/jobs/' + job.id + '/result', { method: 'PUT', headers: { ...W, 'x-content-sha256': sha(pano) }, body: pano })).status, 200);
  st = await j(await fetch(base + '/api/jobs/' + job.id, { headers: H4 }));
  assert.equal(st.state, 'done'); assert.equal(st.resultBytes, pano.length); assert.equal(st.resultSha256, sha(pano));
  // resumable download: first 30000 bytes, then the rest via Range
  const full = await fetch(base + '/api/jobs/' + job.id + '/result', { headers: { ...H4, 'x-client-acks': '1' } });
  assert.equal(full.headers.get('x-content-sha256'), sha(pano));
  assert.equal(Buffer.compare(Buffer.from(await full.arrayBuffer()), pano), 0);
  const r1 = await fetch(base + '/api/jobs/' + job.id + '/result', { headers: { ...H4, 'x-client-acks': '1', range: 'bytes=0-29999' } });
  assert.equal(r1.status, 206); const b1 = Buffer.from(await r1.arrayBuffer());
  const r2 = await fetch(base + '/api/jobs/' + job.id + '/result', { headers: { ...H4, 'x-client-acks': '1', range: 'bytes=30000-' } });
  assert.equal(r2.status, 206); assert.equal(r2.headers.get('content-range'), `bytes 30000-${pano.length - 1}/${pano.length}`);
  assert.equal(Buffer.compare(Buffer.concat([b1, Buffer.from(await r2.arrayBuffer())]), pano), 0);
  assert.equal((await fetch(base + '/api/jobs/' + job.id + '/result', { headers: { ...H4, range: 'bytes=999999-' } })).status, 416);
  // new clients: nothing starts the delete timer until they ack
  const raw = JSON.parse(require('fs').readFileSync(process.env.DATA_DIR + '/' + job.id + '/job.json', 'utf8'));
  assert.ok(!raw.downloadedAt, 'must not start delete timer before ack');
  assert.equal((await fetch(base + '/api/jobs/' + job.id + '/ack', { method: 'POST', headers: H4 })).status, 200);
  const raw2 = JSON.parse(require('fs').readFileSync(process.env.DATA_DIR + '/' + job.id + '/job.json', 'utf8'));
  assert.ok(raw2.downloadedAt, 'ack starts delete timer');
  assert.equal((await fetch(base + '/api/jobs/' + job.id + '/ack', { method: 'POST', headers: { 'x-job-secret': 'bad' } })).status, 404);
  console.log('v4 checks passed');

  console.log('ALL TESTS PASSED');
  process.exit(0);
})().catch((e) => { console.error('FAIL', e); process.exit(1); });
