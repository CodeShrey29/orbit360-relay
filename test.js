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
  const hh = await j(await fetch(base + '/health')); assert.deepEqual(Object.keys(hh).sort(), ['avgJobSec', 'needsKey', 'ok', 'storage']);
  const stt = await j(await fetch(base + '/api/stitcher/stats', { headers: W })); assert.ok(stt.totalStitched >= 1);
  assert.equal((await fetch(base + '/api/stitcher/stats')).status, 401);
  assert.equal((await fetch(base + '/')).headers.get('referrer-policy'), 'no-referrer');
  assert.ok((await (await fetch(base + '/')).text()).includes('Orbit360'));
  console.log('ALL TESTS PASSED');
  process.exit(0);
})().catch((e) => { console.error('FAIL', e); process.exit(1); });
