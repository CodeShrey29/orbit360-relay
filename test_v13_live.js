// v13 test: the live lane. node test_v13_live.js
process.env.STITCHER_TOKEN = 'tok'; process.env.SENDER_KEY = 'sk';
process.env.DATA_DIR = require('os').tmpdir() + '/o360live' + Date.now();
const assert = require('assert'); const server = require('./server');
(async () => {
  await new Promise((r) => server.listen(0, r));
  const base = 'http://127.0.0.1:' + server.address().port;
  const W = { Authorization: 'Bearer tok' }, S = { 'x-sender-key': 'sk' };
  const q = 'worker=phone-live&name=Pixel&kind=phone';
  // offline: fails at once instead of making the person wait
  let t0 = Date.now();
  let r = await fetch(base + '/api/live/rpc', { method: 'POST', headers: { ...S, 'x-live-meta': encodeURIComponent(JSON.stringify({ type: 'select', key: 'k1', coords: [1, 2], labels: [1] })) }, body: '' });
  assert.equal(r.status, 503); assert(Date.now() - t0 < 500);
  // worker long-polls (held open), then the phone uploads a picture: worker must get the embed item at once (no 400 ms sleep)
  const nextP = fetch(base + '/api/stitcher/live/next?wait=20&' + q, { headers: W });
  await new Promise((r) => setTimeout(r, 100));
  t0 = Date.now();
  r = await fetch(base + '/api/live/pic/k1', { method: 'PUT', headers: S, body: Buffer.from('JPEGDATA') }); assert.equal(r.status, 200);
  let n = await nextP; assert.equal(n.status, 200);
  const dt = Date.now() - t0; assert(dt < 150, 'event-driven wake, got ' + dt + ' ms');
  assert.equal(JSON.parse(decodeURIComponent(n.headers.get('x-live-meta'))).type, 'embed'); assert.equal(n.headers.get('x-live-noreply'), '1');
  assert.equal(Buffer.from(await n.arrayBuffer()).toString(), 'JPEGDATA');
  // the picture can be fetched again by key
  r = await fetch(base + '/api/stitcher/live/pic/k1', { headers: W }); assert.equal(Buffer.from(await r.arrayBuffer()).toString(), 'JPEGDATA');
  // a select: phone holds one request open, worker answers with bytes
  const w2 = fetch(base + '/api/stitcher/live/next?wait=20&' + q, { headers: W });
  await new Promise((r) => setTimeout(r, 50)); t0 = Date.now();
  const call = fetch(base + '/api/live/rpc?timeout=10', { method: 'POST', headers: { ...S, 'x-live-meta': encodeURIComponent(JSON.stringify({ type: 'select', key: 'k1', coords: [5, 6], labels: [1] })) }, body: '' });
  const it = await w2; assert.equal(it.status, 200);
  const id = it.headers.get('x-live-id'); assert.deepEqual(JSON.parse(decodeURIComponent(it.headers.get('x-live-meta'))).coords, [5, 6]);
  await fetch(base + '/api/stitcher/live/' + id + '/reply', { method: 'POST', headers: { ...W, 'x-live-ok': '1', 'x-live-ms': '42' }, body: Buffer.from([1, 2, 3, 4]) });
  const ans = await call; assert.equal(ans.status, 200); assert.deepEqual([...Buffer.from(await ans.arrayBuffer())], [1, 2, 3, 4]); assert.equal(ans.headers.get('x-live-ms'), '42');
  assert(Date.now() - t0 < 300, 'whole round trip on loopback ' + (Date.now() - t0) + ' ms');
  // a failing reply reaches the phone as 502 with the message
  const w3 = fetch(base + '/api/stitcher/live/next?wait=20&' + q, { headers: W }); await new Promise((r) => setTimeout(r, 50));
  const call2 = fetch(base + '/api/live/rpc', { method: 'POST', headers: { ...S, 'x-live-meta': encodeURIComponent(JSON.stringify({ type: 'fill', mode: 'fix' })) }, body: Buffer.from('xx') });
  const it2 = await w3; await fetch(base + '/api/stitcher/live/' + it2.headers.get('x-live-id') + '/reply', { method: 'POST', headers: { ...W, 'x-live-ok': '0' }, body: Buffer.from('no LaMa') });
  const a2 = await call2; assert.equal(a2.status, 502); assert.equal(await a2.text(), 'no LaMa');
  // bad key / bad sender key / bad worker token
  assert.equal((await fetch(base + '/api/live/rpc', { method: 'POST', headers: { 'x-sender-key': 'nope' }, body: '' })).status, 401);
  assert.equal((await fetch(base + '/api/stitcher/live/next', { headers: { Authorization: 'Bearer bad' } })).status, 401);
  // a request nobody takes times out
  r = await fetch(base + '/api/live/rpc?timeout=2', { method: 'POST', headers: { ...S, 'x-live-meta': encodeURIComponent(JSON.stringify({ type: 'select', key: 'k2', coords: [1, 1], labels: [1] })) }, body: '' });
  assert.equal(r.status, 504);
  console.log('v13 live lane OK'); server.close(); process.exit(0);
})().catch((e) => { console.error(e); process.exit(1); });
