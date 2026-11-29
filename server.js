'use strict';
// Orbit360 Relay v2 - zero dependencies (Node 18+).
// Privacy: no request logging, no IPs stored on disk (rate limiting keeps salted hashes in RAM only),
// no labels/metadata kept, results deleted shortly after download, everything expires.
// Senders (app or browser) upload photos -> job queued -> your Stitcher phone claims it,
// stitches, uploads the panorama -> sender downloads the result.

const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = parseInt(process.env.PORT || '8080', 10);
const DATA = process.env.DATA_DIR || path.join(__dirname, 'data');
const STITCHER_TOKEN = process.env.STITCHER_TOKEN || '';       // REQUIRED: secret for your Stitcher phone
const SENDER_KEY = process.env.SENDER_KEY || '';               // optional: if set, senders must send x-sender-key
const MAX_FILE_MB = parseInt(process.env.MAX_FILE_MB || '40', 10);
const MAX_FILES = parseInt(process.env.MAX_FILES || '400', 10);
const KEEP_AFTER_DOWNLOAD_MIN = parseInt(process.env.KEEP_AFTER_DOWNLOAD_MIN || '10', 10); // delete result this long after first download
const UPLOAD_STALE_MIN = parseInt(process.env.UPLOAD_STALE_MIN || '90', 10);          // drop abandoned uploads
const MAX_QUEUE = parseInt(process.env.MAX_QUEUE || '50', 10);
const TTL_HOURS = parseInt(process.env.TTL_HOURS || '12', 10);
const LEASE_MIN = parseInt(process.env.LEASE_MIN || '10', 10);  // re-queue if stitcher goes silent
const RATE_PER_MIN = parseInt(process.env.RATE_PER_MIN || '30', 10);

if (!STITCHER_TOKEN) {
  console.error('Set STITCHER_TOKEN (long random string) before starting.');
  process.exit(1);
}
fs.mkdirSync(DATA, { recursive: true });

const jobs = new Map(); // id -> job
let totalStitched = 0;
const dir = (id) => path.join(DATA, id);

function loadJobs() {
  for (const id of fs.readdirSync(DATA)) {
    try {
      const j = JSON.parse(fs.readFileSync(path.join(DATA, id, 'job.json'), 'utf8'));
      if (j.state === 'processing') j.state = 'queued';
      jobs.set(id, j);
    } catch (_) { /* skip */ }
  }
}
function save(j) { fs.writeFileSync(path.join(dir(j.id), 'job.json'), JSON.stringify(j)); }
const rid = (n) => crypto.randomBytes(n).toString('hex');
const safeEq = (a, b) => {
  const x = Buffer.from(String(a)), y = Buffer.from(String(b));
  return x.length === y.length && crypto.timingSafeEqual(x, y);
};
const safeName = (s) => /^[A-Za-z0-9._-]{1,80}$/.test(s) && !s.startsWith('.');

function send(res, code, obj) {
  const body = typeof obj === 'string' ? obj : JSON.stringify(obj);
  res.writeHead(code, {
    'Content-Type': typeof obj === 'string' ? 'text/html; charset=utf-8' : 'application/json',
    'Access-Control-Allow-Origin': '*',
    'Access-Control-Allow-Headers': '*',
    'Access-Control-Allow-Methods': 'GET,POST,PUT,DELETE,OPTIONS',
    'Cache-Control': 'no-store',
    'Referrer-Policy': 'no-referrer',
    'X-Content-Type-Options': 'nosniff',
  });
  res.end(body);
}
function readJson(req, limit = 65536) {
  return new Promise((resolve, reject) => {
    let n = 0; const chunks = [];
    req.on('data', (c) => { n += c.length; if (n > limit) { reject(new Error('too large')); req.destroy(); } else chunks.push(c); });
    req.on('end', () => { try { resolve(chunks.length ? JSON.parse(Buffer.concat(chunks)) : {}); } catch (e) { reject(e); } });
    req.on('error', reject);
  });
}
function saveStream(req, dest, maxBytes) {
  return new Promise((resolve, reject) => {
    const tmp = dest + '.part';
    const out = fs.createWriteStream(tmp);
    let n = 0, dead = false;
    req.on('data', (c) => {
      n += c.length;
      if (n > maxBytes && !dead) { dead = true; out.destroy(); fs.unlink(tmp, () => {}); reject(new Error('file too large')); req.destroy(); }
    });
    req.pipe(out);
    out.on('finish', () => { if (!dead) { fs.renameSync(tmp, dest); resolve(n); } });
    out.on('error', (e) => { if (!dead) { dead = true; reject(e); } });
    req.on('error', (e) => { if (!dead) { dead = true; out.destroy(); reject(e); } });
  });
}
function streamFile(res, file, type, name) {
  if (!fs.existsSync(file)) return send(res, 404, { error: 'not found' });
  const st = fs.statSync(file);
  res.writeHead(200, {
    'Content-Type': type, 'Content-Length': st.size,
    'Content-Disposition': `attachment; filename="${name}"`,
    'Access-Control-Allow-Origin': '*',
    'Cache-Control': 'no-store', 'Referrer-Policy': 'no-referrer', 'X-Content-Type-Options': 'nosniff',
  });
  fs.createReadStream(file).pipe(res);
}

// simple per-IP rate limit on job creation / submit
const hits = new Map();
function limited(ip) {
  const now = Date.now();
  const arr = (hits.get(ip) || []).filter((t) => now - t < 60000);
  arr.push(now); hits.set(ip, arr);
  return arr.length > RATE_PER_MIN;
}
const SALT = crypto.randomBytes(16); // new every boot, never written to disk
const ipOf = (req) => crypto.createHash('sha256').update(SALT)
  .update((req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim()).digest('hex').slice(0, 20);

function senderAuthed(req) { return !SENDER_KEY || safeEq(req.headers['x-sender-key'] || '', SENDER_KEY); }
function stitcherAuthed(req) {
  const h = req.headers['authorization'] || '';
  return h.startsWith('Bearer ') && safeEq(h.slice(7), STITCHER_TOKEN);
}
function jobFor(req, id) {
  const j = jobs.get(id);
  if (!j) return null;
  return safeEq(req.headers['x-job-secret'] || '', j.secret) ? j : null;
}
const publicView = (j) => ({
  id: j.id, state: j.state, progress: j.progress || 0, error: j.error || null,
  files: j.files.length, queuePosition: j.state === 'queued' ? queuePos(j) : 0,
  resultReady: j.state === 'done',
});
function queuePos(j) {
  return [...jobs.values()].filter((x) => x.state === 'queued').sort((a, b) => a.submittedAt - b.submittedAt).findIndex((x) => x.id === j.id) + 1;
}

const server = http.createServer(async (req, res) => {
  try {
    const url = new URL(req.url, 'http://x');
    const p = url.pathname;
    if (req.method === 'OPTIONS') return send(res, 204, '');
    if (req.method === 'GET' && (p === '/' || p === '/index.html'))
      return send(res, 200, fs.readFileSync(path.join(__dirname, 'public', 'index.html'), 'utf8'));
    if (req.method === 'GET' && p === '/health')
      return send(res, 200, { ok: true, needsKey: !!SENDER_KEY });

    let m;
    // ---------- sender side ----------
    if (req.method === 'POST' && p === '/api/jobs') {
      if (!senderAuthed(req)) return send(res, 401, { error: 'bad sender key' });
      if (limited(ipOf(req))) return send(res, 429, { error: 'slow down' });
      if ([...jobs.values()].filter((j) => j.state === 'queued' || j.state === 'processing').length >= MAX_QUEUE)
        return send(res, 503, { error: 'queue full, try later' });
      const body = await readJson(req, 2 * 1024 * 1024);
      const id = rid(8), secret = rid(16);
      fs.mkdirSync(path.join(dir(id), 'in'), { recursive: true });
      const j = {
        id, secret, state: 'uploading', progress: 0, files: [], createdAt: Date.now(), submittedAt: 0,
        options: { ...(body.options || {}) }, label: '',
        lastBeat: Date.now(),
      };
      jobs.set(id, j); save(j);
      return send(res, 201, { id, secret, maxFileMB: MAX_FILE_MB, maxFiles: MAX_FILES });
    }
    if ((m = p.match(/^\/api\/jobs\/([a-f0-9]+)\/files\/([^/]+)$/)) && req.method === 'PUT') {
      const j = jobFor(req, m[1]);
      if (!j) return send(res, 404, { error: 'no such job' });
      if (j.state !== 'uploading') return send(res, 409, { error: 'job already submitted' });
      const name = decodeURIComponent(m[2]);
      if (!safeName(name)) return send(res, 400, { error: 'bad file name' });
      if (!j.files.includes(name) && j.files.length >= MAX_FILES) return send(res, 413, { error: 'too many files' });
      await saveStream(req, path.join(dir(j.id), 'in', name), MAX_FILE_MB * 1024 * 1024);
      if (!j.files.includes(name)) j.files.push(name);
      save(j);
      return send(res, 200, { ok: true, files: j.files.length });
    }
    if ((m = p.match(/^\/api\/jobs\/([a-f0-9]+)\/submit$/)) && req.method === 'POST') {
      const j = jobFor(req, m[1]);
      if (!j) return send(res, 404, { error: 'no such job' });
      if (j.files.length < 1) return send(res, 400, { error: 'no files uploaded' });
      if (j.state === 'uploading') { j.state = 'queued'; j.submittedAt = Date.now(); save(j); }
      return send(res, 200, publicView(j));
    }
    if ((m = p.match(/^\/api\/jobs\/([a-f0-9]+)$/)) && req.method === 'GET') {
      const j = jobFor(req, m[1]);
      return j ? send(res, 200, publicView(j)) : send(res, 404, { error: 'no such job' });
    }
    if ((m = p.match(/^\/api\/jobs\/([a-f0-9]+)$/)) && req.method === 'DELETE') {
      const j = jobFor(req, m[1]);
      if (!j) return send(res, 404, { error: 'no such job' });
      jobs.delete(j.id); fs.rm(dir(j.id), { recursive: true, force: true }, () => {});
      return send(res, 200, { ok: true });
    }
    if ((m = p.match(/^\/api\/jobs\/([a-f0-9]+)\/result$/)) && req.method === 'GET') {
      const j = jobFor(req, m[1]);
      if (!j) return send(res, 404, { error: 'no such job' });
      if (j.state !== 'done') return send(res, 409, { error: 'not ready' });
      if (!j.downloadedAt) { j.downloadedAt = Date.now(); save(j); }
      return streamFile(res, path.join(dir(j.id), 'result.jpg'), 'image/jpeg', `panorama_${j.id}.jpg`);
    }

    // ---------- stitcher side ----------
    if (p.startsWith('/api/stitcher/')) {
      if (!stitcherAuthed(req)) return send(res, 401, { error: 'bad stitcher token' });
      if (req.method === 'GET' && p === '/api/stitcher/next') {
        // long-poll: ?wait=25 holds the request until a job arrives (instant pickup, fewer requests)
        const waitMs = Math.max(0, Math.min(30, parseInt(url.searchParams.get('wait') || '0', 10) || 0)) * 1000;
        const until = Date.now() + waitMs;
        let gone = false; req.on('close', () => { gone = true; });
        for (;;) {
          const q = [...jobs.values()].filter((j) => j.state === 'queued').sort((a, b) => a.submittedAt - b.submittedAt);
          if (q.length) {
            const j = q[0]; j.state = 'processing'; j.lastBeat = Date.now(); j.progress = 0; save(j);
            return send(res, 200, { id: j.id, files: j.files, options: j.options, label: j.label });
          }
          if (gone || Date.now() >= until) return send(res, 204, '');
          await new Promise((r) => setTimeout(r, 400));
        }
      }
      if (req.method === 'GET' && p === '/api/stitcher/stats') {
        const c = { queued: 0, processing: 0, done: 0, failed: 0, uploading: 0 };
        for (const j of jobs.values()) c[j.state] = (c[j.state] || 0) + 1;
        return send(res, 200, { ...c, totalStitched, uptimeSec: Math.round(process.uptime()) });
      }
      if ((m = p.match(/^\/api\/stitcher\/jobs\/([a-f0-9]+)\/files\/([^/]+)$/)) && req.method === 'GET') {
        const j = jobs.get(m[1]); const name = decodeURIComponent(m[2]);
        if (!j || !safeName(name) || !j.files.includes(name)) return send(res, 404, { error: 'not found' });
        j.lastBeat = Date.now();
        return streamFile(res, path.join(dir(j.id), 'in', name), 'application/octet-stream', name);
      }
      if ((m = p.match(/^\/api\/stitcher\/jobs\/([a-f0-9]+)\/progress$/)) && req.method === 'POST') {
        const j = jobs.get(m[1]); if (!j) return send(res, 404, { error: 'no such job' });
        const b = await readJson(req);
        j.progress = Math.max(0, Math.min(100, Math.round(+b.pct || 0))); j.lastBeat = Date.now(); save(j);
        return send(res, 200, { ok: true });
      }
      if ((m = p.match(/^\/api\/stitcher\/jobs\/([a-f0-9]+)\/result$/)) && req.method === 'PUT') {
        const j = jobs.get(m[1]); if (!j) return send(res, 404, { error: 'no such job' });
        await saveStream(req, path.join(dir(j.id), 'result.jpg'), 400 * 1024 * 1024);
        j.state = 'done'; j.progress = 100; j.doneAt = Date.now(); totalStitched++; save(j);
        // originals are no longer needed
        fs.rm(path.join(dir(j.id), 'in'), { recursive: true, force: true }, () => {});
        return send(res, 200, { ok: true });
      }
      if ((m = p.match(/^\/api\/stitcher\/jobs\/([a-f0-9]+)\/fail$/)) && req.method === 'POST') {
        const j = jobs.get(m[1]); if (!j) return send(res, 404, { error: 'no such job' });
        const b = await readJson(req);
        j.state = 'failed'; j.error = String(b.error || 'stitch failed').slice(0, 300); save(j);
        return send(res, 200, { ok: true });
      }
    }
    return send(res, 404, { error: 'not found' });
  } catch (e) {
    if (!res.headersSent) send(res, 500, { error: String(e.message || e) });
  }
});

// housekeeping: requeue stalled jobs, expire old ones
setInterval(() => {
  const now = Date.now();
  for (const j of jobs.values()) {
    if (j.state === 'processing' && now - j.lastBeat > LEASE_MIN * 60000) { j.state = 'queued'; save(j); }
    const age = now - (j.doneAt || j.createdAt);
    if (j.state === 'uploading' && now - j.createdAt > UPLOAD_STALE_MIN * 60000) { jobs.delete(j.id); fs.rm(dir(j.id), { recursive: true, force: true }, () => {}); continue; }
    if (j.downloadedAt && now - j.downloadedAt > KEEP_AFTER_DOWNLOAD_MIN * 60000) { jobs.delete(j.id); fs.rm(dir(j.id), { recursive: true, force: true }, () => {}); continue; }
    if (age > TTL_HOURS * 3600000) { jobs.delete(j.id); fs.rm(dir(j.id), { recursive: true, force: true }, () => {}); }
  }
  for (const [ip, arr] of hits) if (!arr.some((t) => now - t < 60000)) hits.delete(ip);
}, 30000).unref();

loadJobs();
if (require.main === module) server.listen(PORT, () => console.log(`Orbit360 Relay on :${PORT}`));
module.exports = server;
