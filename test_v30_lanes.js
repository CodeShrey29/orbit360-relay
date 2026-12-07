// v30 integration test: the Stitcher's two relay lanes. node test_v30_lanes.js
process.env.STITCHER_TOKEN = 'tok'; process.env.SENDER_KEY = 'sk';
process.env.DATA_DIR = require('os').tmpdir() + '/o360lanes' + Date.now();
const assert = require('assert');
const server = require('./server');
(async () => {
  await new Promise((r) => server.listen(0, r));
  const base = 'http://127.0.0.1:' + server.address().port;
  const W = { Authorization: 'Bearer tok' }, JH = { 'x-sender-key': 'sk', 'Content-Type': 'application/json' };
  const j = (r) => r.json();
  const submit = async (type, files) => {
    const jb = await j(await fetch(base + '/api/jobs', { method: 'POST', headers: JH, body: JSON.stringify({ label: type, options: { type } }) }));
    for (const n of files) await fetch(base + '/api/jobs/' + jb.id + '/files/' + n, { method: 'PUT', headers: { 'x-job-secret': jb.secret }, body: Buffer.from('x') });
    await fetch(base + '/api/jobs/' + jb.id + '/submit', { method: 'POST', headers: { 'x-job-secret': jb.secret } });
    return jb;
  };
  const MAIN = 'worker=phone-aaa&name=Pixel&kind=phone&only=STITCH,ENHANCE,REPAIR';
  const EDIT = 'worker=phone-bbb&name=Pixel%20edit%20lane&kind=phone&only=CROP_ERASE,SAM_SELECT';
  const next = (q, wait = 0) => fetch(base + '/api/stitcher/next?wait=' + wait + '&' + q, { headers: W });

  // 1) a long stitch is leased to the main lane and stays running (this is what used to block every edit)
  const st = await submit('STITCH', ['000_a.jpg', '001_b.jpg']);
  const got = await j(await next(MAIN)); assert.equal(got.id, st.id);

  // 2) while it runs, a phone sends a select and an erase
  const t0 = Date.now();
  const sam = await submit('SAM_SELECT', ['000_pic.jpg']);
  const crop = await submit('CROP_ERASE', ['000_crop.jpg', '001_mask.png']);
  const e1 = await j(await next(EDIT)), e2 = await j(await next(EDIT));
  assert.deepEqual([e1.id, e2.id].sort(), [sam.id, crop.id].sort(), 'edit lane gets both edits while the stitch is still running');
  assert(Date.now() - t0 < 1500, 'answered at once, not after the stitch');
  assert.equal((await next(EDIT)).status, 204, 'nothing else for the edit lane');

  // 3) lanes never take each other's work
  const st2 = await submit('STITCH', ['000_a.jpg']);
  assert.equal((await next(EDIT)).status, 204, 'the edit lane never takes a stitch');
  const crop2 = await submit('CROP_ERASE', ['000_crop.jpg', '001_mask.png']);
  const m2 = await j(await next(MAIN)); assert.equal(m2.id, st2.id, 'the main lane takes the stitch, never the erase');
  const nowEdit = await j(await next(EDIT)); assert.equal(nowEdit.id, crop2.id, 'the erase still goes to the edit lane');

  // 4) long-poll: an idle edit lane is woken by a new edit
  const waiter = next(EDIT, 5);
  setTimeout(() => submit('SAM_SELECT', ['000_pic.jpg']), 300);
  const w0 = Date.now(); const wr = await waiter; assert.equal(wr.status, 200); assert(Date.now() - w0 < 3000, 'long-poll returned when the edit arrived');

  // 5) both lanes are listed as separate workers
  const ws = (await j(await fetch(base + '/api/stitcher/workers', { headers: W }))).workers;
  assert(ws.some((w) => w.name === 'Pixel') && ws.some((w) => w.name === 'Pixel edit lane'), 'two lanes visible');
  console.log('v30 lane checks passed'); server.close(); process.exit(0);
})().catch((e) => { console.error(e); process.exit(1); });
