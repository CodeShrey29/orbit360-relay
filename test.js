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

  // ---- v10: CROP_ERASE jumps the queue; ?only= filters ----
  const mk = async (opts) => {
    const jb = await j(await fetch(base + '/api/jobs', { method: 'POST', headers: { ...S, 'Content-Type': 'application/json' }, body: JSON.stringify({ options: opts }) }));
    const HH = { 'x-job-secret': jb.secret };
    await fetch(base + '/api/jobs/' + jb.id + '/files/000_a.jpg', { method: 'PUT', headers: HH, body: 'x' });
    await fetch(base + '/api/jobs/' + jb.id + '/submit', { method: 'POST', headers: HH });
    return jb;
  };
  const longJob = await mk({ type: 'STITCH' });
  await new Promise((r) => setTimeout(r, 30));
  const cropJob = await mk({ type: 'CROP_ERASE' });
  assert.equal((await fetch(base + '/api/stitcher/next?only=CROP_ERASE', { headers: W })).status, 200);   // takes the crop job (the stitch is not eligible)
  assert.equal((await fetch(base + '/api/stitcher/next?only=CROP_ERASE', { headers: W })).status, 204);   // nothing else matches
  const rest = await j(await fetch(base + '/api/stitcher/next', { headers: W }));
  assert.equal(rest.id, longJob.id);
  const crop2 = await mk({ type: 'CROP_ERASE' }); const long2 = await mk({ type: 'STITCH' });
  const first = await j(await fetch(base + '/api/stitcher/next', { headers: W }));
  assert.equal(first.id, crop2.id, 'crop job must be served before an older-or-newer stitch');
  const second = await j(await fetch(base + '/api/stitcher/next', { headers: W }));
  assert.equal(second.id, long2.id);
  // v12: SAM_SELECT is interactive like CROP_ERASE: it jumps the queue and ?only= filters it
  const long3 = await mk({ type: 'STITCH' }); const sam1 = await mk({ type: 'SAM_SELECT', coords: [1, 2], labels: [1], key: 'k' });
  assert.equal((await fetch(base + '/api/stitcher/next?only=SAM_SELECT', { headers: W })).status, 200);
  assert.equal((await fetch(base + '/api/stitcher/next?only=SAM_SELECT', { headers: W })).status, 204);
  const sam2 = await mk({ type: 'SAM_SELECT' });
  const firstS = await j(await fetch(base + '/api/stitcher/next', { headers: W }));
  assert.equal(firstS.id, sam2.id, 'smart selection is served before a stitch');
  assert.equal(firstS.options.type, 'SAM_SELECT');
  const lastS = await j(await fetch(base + '/api/stitcher/next', { headers: W })); assert.equal(lastS.id, long3.id);
  console.log('v12 SAM_SELECT checks passed');
  console.log('v10 priority checks passed');

  // ---- v6: app update endpoint + APK hosting ----
  const fsx = require('fs');
  fsx.mkdirSync(process.env.DATA_DIR + '/apk', { recursive: true });
  fsx.writeFileSync(process.env.DATA_DIR + '/apk/Orbit360-Client-99.apk', Buffer.from('APKDATA'));
  fsx.writeFileSync(process.env.DATA_DIR + '/updates.json', JSON.stringify({
    client: { versionCode: 99, versionName: '99.0', apkFile: 'Orbit360-Client-99.apk', notes: 'n' },
    stitcher: { versionCode: 7, versionName: '7', apkUrl: 'https://example.com/s.apk', sha256: 'AB' },
  }));
  const up = await j(await fetch(base + '/api/update'));
  assert.equal(up.client.versionCode, 99);
  assert.equal(up.client.apkUrl, base.replace('http:', 'https:') + '/apk/Orbit360-Client-99.apk');
  assert.equal(up.client.sha256, require('crypto').createHash('sha256').update('APKDATA').digest('hex'));
  assert.equal(up.stitcher.apkUrl, 'https://example.com/s.apk'); assert.equal(up.stitcher.sha256, 'ab');
  const apkRes = await fetch(base + '/apk/Orbit360-Client-99.apk', { headers: { range: 'bytes=3-' } });
  assert.equal(apkRes.status, 206); assert.equal(await apkRes.text(), 'DATA');
  assert.equal((await fetch(base + '/apk/..%2Fserver.js')).status, 404);
  assert.equal((await fetch(base + '/apk/nothere.apk')).status, 404);
  console.log('v6 update checks passed');

  // ---- v7: owner admin API ----
  const A = (sub, init = {}) => fetch(base + '/api/stitcher/admin/' + sub, { ...init, headers: { ...W, ...(init.headers || {}) } });
  assert.equal((await fetch(base + '/api/stitcher/admin/overview')).status, 401);
  let ov = await j(await A('overview'));
  assert.equal(ov.version, 12); assert.ok(ov.dataStore && 'persistent' in ov.dataStore); assert.ok(Array.isArray(ov.jobs)); assert.ok(!JSON.stringify(ov).includes('"secret"'), 'no job secrets leak');
  assert.equal(ov.config.acceptJobs, true);

  // pause intake
  let cfg = await j(await A('config', { method: 'POST', body: JSON.stringify({ acceptJobs: false, maxQueue: 9999, senderKey: 'new' }) }));
  assert.equal(cfg.acceptJobs, false); assert.equal(cfg.maxQueue, 500); assert.equal(cfg.senderKey, 'new');
  assert.equal((await fetch(base + '/api/jobs', { method: 'POST', headers: { 'x-sender-key': 'new' }, body: '{}' })).status, 503);
  assert.equal((await fetch(base + '/api/jobs', { method: 'POST', headers: S, body: '{}' })).status, 401);   // old key dead
  cfg = await j(await A('config', { method: 'POST', body: JSON.stringify({ acceptJobs: true, senderKey: 'sk', maxQueue: 50 }) }));
  assert.equal(JSON.parse(fsx.readFileSync(process.env.DATA_DIR + '/config.json', 'utf8')).senderKey, 'sk');

  // job control: failed job -> requeue -> cancel; purge
  job = await j(await fetch(base + '/api/jobs', { method: 'POST', headers: S, body: '{}' }));
  const H5 = { 'x-job-secret': job.secret };
  await fetch(base + '/api/jobs/' + job.id + '/files/a.jpg', { method: 'PUT', headers: H5, body: 'x' });
  await fetch(base + '/api/jobs/' + job.id + '/submit', { method: 'POST', headers: H5 });
  await fetch(base + '/api/stitcher/next', { headers: W });
  await fetch(base + '/api/stitcher/jobs/' + job.id + '/fail', { method: 'POST', headers: W, body: '{"error":"boom"}' });
  ov = await j(await A('overview'));
  assert.equal(ov.jobs.find((x) => x.id === job.id).state, 'failed');
  assert.equal((await A('jobs/' + job.id + '/requeue', { method: 'POST' })).status, 200);
  assert.equal((await j(await fetch(base + '/api/jobs/' + job.id, { headers: H5 }))).state, 'queued');
  assert.equal((await A('jobs/' + job.id + '/cancel', { method: 'POST' })).status, 200);
  assert.equal((await fetch(base + '/api/jobs/' + job.id, { headers: H5 })).status, 404);
  assert.equal((await A('jobs/deadbeef/cancel', { method: 'POST' })).status, 404);
  assert.equal((await A('purge', { method: 'POST', body: '{"scope":"nope"}' })).status, 400);
  const pg = await j(await A('purge', { method: 'POST', body: '{"scope":"done"}' }));
  assert.ok(pg.removed >= 1);

  // APK upload + publish
  const good = Buffer.from('NEWAPK');
  const apkSha7 = require('crypto').createHash('sha256').update(good).digest('hex');
  assert.equal((await A('apk/bad.txt', { method: 'PUT', body: good })).status, 404);
  assert.equal((await A('apk/Orbit360-Stitcher-9.apk', { method: 'PUT', headers: { 'x-content-sha256': 'f'.repeat(64) }, body: good })).status, 422);
  const upl = await j(await A('apk/Orbit360-Stitcher-9.apk', { method: 'PUT', headers: { 'x-content-sha256': apkSha7 }, body: good }));
  assert.equal(upl.sha256, apkSha7); assert.equal(upl.bytes, 6);
  assert.equal((await A('updates', { method: 'POST', body: JSON.stringify({ stitcher: { apkFile: 'missing.apk' } }) })).status, 400);
  assert.equal((await A('updates', { method: 'POST', body: JSON.stringify({ stitcher: { apkUrl: 'ftp://x' } }) })).status, 400);
  const pub = await j(await A('updates', { method: 'POST', body: JSON.stringify({ stitcher: { versionCode: 9, versionName: '9.0', apkFile: 'Orbit360-Stitcher-9.apk', apkUrl: '', notes: 'hi' } }) }));
  assert.equal(pub.effective.stitcher.versionCode, 9); assert.equal(pub.effective.stitcher.sha256, apkSha7);
  assert.equal(pub.effective.client.versionCode, 99, 'untouched app keeps its entry');
  const pubUp = await j(await fetch(base + '/api/update'));
  assert.equal(pubUp.stitcher.apkUrl.endsWith('/apk/Orbit360-Stitcher-9.apk'), true);
  assert.equal((await A('apk/Orbit360-Stitcher-9.apk', { method: 'DELETE' })).status, 200);
  assert.equal((await fetch(base + '/apk/Orbit360-Stitcher-9.apk')).status, 404);
  console.log('v7 admin checks passed');


  // ---- v8: timed 360 share links
  const JPG = Buffer.concat([Buffer.from([0xff, 0xd8, 0xff, 0xe0]), Buffer.alloc(200, 7)]);
  const SJ = { ...S, 'Content-Type': 'application/json' };
  assert.equal((await fetch(base + '/api/shares', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: '{"ttlMin":5}' })).status, 401);
  assert.equal((await fetch(base + '/api/shares', { method: 'POST', headers: SJ, body: '{"ttlMin":7}' })).status, 400, 'only the fixed lifetimes');
  assert.equal((await fetch(base + '/api/shares', { method: 'POST', headers: SJ, body: '{"ttlMin":2880}' })).status, 400, 'never more than 24 h');
  for (const m of [5, 10, 30, 60, 180, 360, 480, 720, 1440]) {
    const c = await fetch(base + '/api/shares', { method: 'POST', headers: SJ, body: JSON.stringify({ ttlMin: m }) });
    assert.equal(c.status, 201, 'ttl ' + m);
    const cj = await c.json(); await fetch(base + '/api/shares/' + cj.id, { method: 'DELETE', headers: { 'x-share-secret': cj.secret } });
  }
  const sh = await j(await fetch(base + '/api/shares', { method: 'POST', headers: SJ, body: JSON.stringify({ ttlMin: 5, title: 'Living <b>room' }) }));
  assert.ok(sh.url.endsWith('/v/' + sh.id) && sh.id.length === 24);
  assert.equal((await fetch(base + '/v/' + sh.id)).status, 404, 'link is dead until the picture is uploaded');
  const SH = { 'x-share-secret': sh.secret };
  assert.equal((await fetch(base + '/api/shares/' + sh.id + '/image', { method: 'PUT', headers: { 'x-share-secret': 'bad' }, body: JPG })).status, 404);
  const bad = await j(await fetch(base + '/api/shares', { method: 'POST', headers: SJ, body: '{"ttlMin":5}' }));
  assert.equal((await fetch(base + '/api/shares/' + bad.id + '/image', { method: 'PUT', headers: { 'x-share-secret': bad.secret }, body: Buffer.from('<html>not a picture</html>') })).status, 415);
  assert.equal((await fetch(base + '/v/' + bad.id)).status, 404, 'rejected upload leaves nothing behind');
  const upS = await fetch(base + '/api/shares/' + sh.id + '/image', { method: 'PUT', headers: SH, body: JPG }); assert.equal(upS.status, 200);
  const upj = await upS.json(); assert.equal(upj.state, 'live'); assert.ok(Math.abs(upj.secondsLeft - 300) <= 3, 'clock starts after upload: ' + upj.secondsLeft);
  const page = await fetch(base + '/v/' + sh.id); assert.equal(page.status, 200);
  assert.ok((page.headers.get('content-security-policy') || '').includes("default-src 'none'")); assert.ok((page.headers.get('x-robots-tag') || '').includes('noindex'));
  const html = await page.text(); assert.ok(html.includes('"expiresAt":') && !html.includes('/*__CFG__*/null') && !html.includes('<b>room'), 'config injected, title sanitised');
  const img = await fetch(base + '/v/' + sh.id + '/image'); assert.equal(img.status, 200); assert.equal(img.headers.get('content-type'), 'image/jpeg');
  assert.ok((img.headers.get('content-disposition') || '').startsWith('inline')); assert.equal((await img.arrayBuffer()).byteLength, JPG.length);
  const rg = await fetch(base + '/v/' + sh.id + '/image', { headers: { Range: 'bytes=0-3' } }); assert.equal(rg.status, 206);
  assert.equal((await fetch(base + '/api/shares/' + sh.id + '/image', { method: 'PUT', headers: SH, body: JPG })).status, 409, 'cannot swap the picture');
  assert.equal((await j(await fetch(base + '/api/shares/' + sh.id, { headers: SH }))).views, 1);
  assert.equal((await fetch(base + '/api/shares/' + sh.id)).status, 404, 'status needs the secret');
  assert.equal((await fetch(base + '/api/shares/' + sh.id, { method: 'DELETE', headers: SH })).status, 200);       // sender stops sharing
  assert.equal((await fetch(base + '/v/' + sh.id)).status, 404); assert.equal((await fetch(base + '/v/' + sh.id + '/image')).status, 404);
  assert.ok(!require('fs').existsSync(process.env.DATA_DIR + '/shares/' + sh.id), 'picture is gone from disk');
  assert.equal((await fetch(base + '/v/ffffffffffff')).status, 404);
  console.log('v8 share-link checks passed');

  // ---- v11: several workers share the queue (a laptop and two phones) ----
  {
    const JH = { ...S, 'Content-Type': 'application/json' };
    const mk = async (type, files) => {
      const jb = await j(await fetch(base + '/api/jobs', { method: 'POST', headers: JH, body: JSON.stringify({ label: 'w', options: { type } }) }));
      for (const n of files) await fetch(base + '/api/jobs/' + jb.id + '/files/' + n, { method: 'PUT', headers: { 'x-job-secret': jb.secret }, body: Buffer.from('x') });
      await fetch(base + '/api/jobs/' + jb.id + '/submit', { method: 'POST', headers: { 'x-job-secret': jb.secret } });
      return jb;
    };
    const crops = []; for (let i = 0; i < 3; i++) crops.push(await mk('CROP_ERASE', ['000_crop.jpg', '001_mask.png']));
    const enh = await mk('ENHANCE', ['000_a.jpg']);
    const nx = (qs) => fetch(base + '/api/stitcher/next?' + qs, { headers: W });
    // a phone that only does crops, a laptop that does everything, a second phone that only does crops
    const a = await j(await nx('worker=phoneA&name=Pixel%207&kind=phone&only=CROP_ERASE'));
    const b = await j(await nx('worker=laptop1&name=My%20laptop&kind=laptop'));
    const c = await j(await nx('worker=phoneB&name=Old%20phone&kind=phone&only=CROP_ERASE'));
    assert.equal(new Set([a.id, b.id, c.id]).size, 3, 'three workers get three different jobs');
    assert.ok(crops.some((x) => x.id === a.id) && crops.some((x) => x.id === b.id) && crops.some((x) => x.id === c.id), 'crops are served before the enhance');
    assert.equal((await nx('worker=phoneA&only=CROP_ERASE')).status, 204, 'phone A is not offered the enhance');
    assert.equal((await nx('worker=phoneA&only=STITCH')).status, 204, 'type filter works for every type');
    const e = await j(await nx('worker=laptop1&only=ENHANCE'));
    assert.equal(e.id, enh.id, 'the laptop asked for enhance and got it');
    let ws = (await j(await fetch(base + '/api/stitcher/workers', { headers: W }))).workers;
    assert.equal(ws.length, 3); assert.ok(ws.every((x) => x.online));
    assert.equal(ws.find((x) => x.id === 'laptop1').current.type, 'ENHANCE');
    assert.equal(ws.find((x) => x.id === 'phoneA').current.type, 'CROP_ERASE');
    await fetch(base + '/api/stitcher/jobs/' + a.id + '/result', { method: 'PUT', headers: W, body: Buffer.from('R') });
    ws = (await j(await fetch(base + '/api/stitcher/workers', { headers: W }))).workers;
    assert.equal(ws.find((x) => x.id === 'phoneA').current, null); assert.equal(ws.find((x) => x.id === 'phoneA').jobsDone, 1);
    await fetch(base + '/api/stitcher/jobs/' + c.id + '/fail', { method: 'POST', headers: W, body: '{"error":"x"}' });
    ws = (await j(await fetch(base + '/api/stitcher/workers', { headers: W }))).workers;
    assert.equal(ws.find((x) => x.id === 'phoneB').current, null); assert.equal(ws.find((x) => x.id === 'phoneB').jobsDone, 0);
    assert.equal((await fetch(base + '/api/stitcher/workers')).status, 401, 'worker list needs the token');
    const ov = await j(await fetch(base + '/api/stitcher/admin/overview', { headers: W })); assert.equal(ov.workers.length, 3); assert.equal(ov.version, 12);
    await nx('worker=%3Cscript%3Ex&name=%3Cb%3Ehi%3C%2Fb%3E'); // nothing queued, but must not crash or store markup
    ws = (await j(await fetch(base + '/api/stitcher/workers', { headers: W }))).workers;
    assert.ok(ws.every((x) => !/[<>]/.test(x.id + x.name)), 'worker labels are sanitised');
    console.log('v11 worker checks passed');
  }

  // bad-token brute force gets throttled
  let last = 0; for (let i = 0; i < 20; i++) last = (await fetch(base + '/api/stitcher/stats', { headers: { Authorization: 'Bearer nope' } })).status;
  assert.equal(last, 429);

  console.log('ALL TESTS PASSED');
  process.exit(0);
})().catch((e) => { console.error('FAIL', e); process.exit(1); });
