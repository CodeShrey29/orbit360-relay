'use strict';
// Orbit360 Relay v3 - zero dependencies (Node 18+).
// Features:
// - Optional Cloudflare R2 / Backblaze B2 (S3-compatible) direct presigned URLs so big files bypass Render disk/bandwidth.
// - Resumable uploads (GET /api/jobs/:id includes uploadedFiles).
// - Rolling average stitch duration & human-readable ETA ("about 3 min").
// - Privacy: no request logging, no IPs stored on disk, results deleted shortly after download, everything expires.

const http = require('http');
const https = require('https');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = parseInt(process.env.PORT || '8080', 10);
const DATA = process.env.DATA_DIR || path.join(__dirname, 'data');
const STITCHER_TOKEN = process.env.STITCHER_TOKEN || '';       // REQUIRED: secret for your Stitcher phone
const SENDER_KEY = process.env.SENDER_KEY || '';               // optional: if set, senders must send x-sender-key
const MAX_FILE_MB = parseInt(process.env.MAX_FILE_MB || '300', 10);
const MAX_FILES = parseInt(process.env.MAX_FILES || '400', 10);
const KEEP_AFTER_DOWNLOAD_MIN = parseInt(process.env.KEEP_AFTER_DOWNLOAD_MIN || '10', 10);
const UPLOAD_STALE_MIN = parseInt(process.env.UPLOAD_STALE_MIN || '90', 10);
const MAX_QUEUE = parseInt(process.env.MAX_QUEUE || '50', 10);
const TTL_HOURS = parseInt(process.env.TTL_HOURS || '12', 10);
const LEASE_MIN = parseInt(process.env.LEASE_MIN || '10', 10);
const RATE_PER_MIN = parseInt(process.env.RATE_PER_MIN || '30', 10);

// Optional S3-compatible object storage (Cloudflare R2 / Backblaze B2)
const S3_ENDPOINT = (process.env.S3_ENDPOINT || '').trim().replace(/\/+$/, '');
const S3_BUCKET = (process.env.S3_BUCKET || '').trim();
const S3_ACCESS_KEY_ID = (process.env.S3_ACCESS_KEY_ID || '').trim();
const S3_SECRET_ACCESS_KEY = (process.env.S3_SECRET_ACCESS_KEY || '').trim();
const S3_REGION = (process.env.S3_REGION || 'auto').trim();
const S3_ENABLED = !!(S3_ENDPOINT && S3_BUCKET && S3_ACCESS_KEY_ID && S3_SECRET_ACCESS_KEY);

if (!STITCHER_TOKEN) {
  console.error('Set STITCHER_TOKEN (long random string) before starting.');
  process.exit(1);
}
fs.mkdirSync(DATA, { recursive: true });

// ---------- Zero-dependency AWS SigV4 Presigner & S3 helper (for R2 / Backblaze B2) ----------
const sha256Hex = (s) => crypto.createHash('sha256').update(s).digest('hex');
const hmac = (k, s) => crypto.createHmac('sha256', k).update(s).digest();
const encRfc3986 = (str) => encodeURIComponent(str).replace(/[!'()*]/g, (c) => '%' + c.charCodeAt(0).toString(16).toUpperCase());

function s3Presign(method, objectKey, expiresSec = 3600, extraQuery = {}) {
  const ep = new URL(S3_ENDPOINT);
  const now = new Date();
  const amzDate = now.toISOString().replace(/[:-]|\.\d{3}/g, '');
  const dateStamp = amzDate.slice(0, 8);
  const scope = `${dateStamp}/${S3_REGION}/s3/aws4_request`;
  const cleanKey = objectKey.replace(/^\/+/, '');
  const basePath = ep.pathname.replace(/\/+$/, '');
  const canonicalUri = `${basePath}/${encRfc3986(S3_BUCKET)}/${cleanKey.split('/').map(encRfc3986).join('/')}`;

  const q = Object.assign({
    'X-Amz-Algorithm': 'AWS4-HMAC-SHA256',
    'X-Amz-Credential': `${S3_ACCESS_KEY_ID}/${scope}`,
    'X-Amz-Date': amzDate,
    'X-Amz-Expires': String(expiresSec),
    'X-Amz-SignedHeaders': 'host',
  }, extraQuery);

  const canonicalQuery = Object.keys(q).sort()
    .map((k) => `${encRfc3986(k)}=${encRfc3986(q[k])}`).join('&');
  const canonicalHeaders = `host:${ep.host}\n`;
  const canonicalReq = `${method}\n${canonicalUri}\n${canonicalQuery}\n${canonicalHeaders}\nhost\nUNSIGNED-PAYLOAD`;
  const stringToSign = `AWS4-HMAC-SHA256\n${amzDate}\n${scope}\n${sha256Hex(canonicalReq)}`;
  const kDate = hmac('AWS4' + S3_SECRET_ACCESS_KEY, dateStamp);
  const kRegion = hmac(kDate, S3_REGION);
  const kService = hmac(kRegion, 's3');
  const kSigning = hmac(kService, 'aws4_request');
  const sig = crypto.createHmac('sha256', kSigning).update(stringToSign).digest('hex');

  return `${ep.origin}${canonicalUri}?${canonicalQuery}&X-Amz-Signature=${sig}`;
}

function s3DeleteObject(objectKey) {
  if (!S3_ENABLED) return;
  try {
    const u = new URL(s3Presign('DELETE', objectKey, 300));
    const mod = u.protocol === 'https:' ? https : http;
    const req = mod.request(u, { method: 'DELETE' }, (r) => r.resume());
    req.on('error', () => {});
    req.end();
  } catch (_) { /* best effort */ }
}

function s3CleanupJob(j) {
  if (!S3_ENABLED || !j) return;
  for (const name of (j.files || [])) s3DeleteObject(`jobs/${j.id}/in/${name}`);
  s3DeleteObject(`jobs/${j.id}/result.jpg`);
}

// ---------- Job Store & Rolling ETA Stats ----------
const jobs = new Map(); // id -> job
let totalStitched = 0;
let recentDurationsMs = []; // rolling window of last 20 stitch durations
const STATS_FILE = path.join(DATA, 'stats.json');
const dir = (id) => path.join(DATA, id);

function loadStats() {
  try {
    const s = JSON.parse(fs.readFileSync(STATS_FILE, 'utf8'));
    if (typeof s.totalStitched === 'number') totalStitched = s.totalStitched;
    if (Array.isArray(s.recentDurationsMs)) recentDurationsMs = s.recentDurationsMs.filter((n) => Number.isFinite(n) && n > 0).slice(-20);
  } catch (_) { /* fresh */ }
}
function saveStats() {
  try { fs.writeFileSync(STATS_FILE, JSON.stringify({ totalStitched, recentDurationsMs })); } catch (_) {}
}
function recordDuration(ms) {
  if (!Number.isFinite(ms) || ms < 2000 || ms > 3600_000) return;
  recentDurationsMs.push(Math.round(ms));
  if (recentDurationsMs.length > 20) recentDurationsMs.shift();
  saveStats();
}
function avgStitchSec() {
  if (!recentDurationsMs.length) return null;
  const avgMs = recentDurationsMs.reduce((a, b) => a + b, 0) / recentDurationsMs.length;
  return Math.max(5, Math.round(avgMs / 1000));
}
function formatEtaText(sec) {
  if (sec == null) return null;
  if (sec < 45) return 'less than 1 min';
  const mins = Math.round(sec / 60);
  if (mins <= 1) return 'about 1 min';
  if (mins < 60) return `about ${mins} min`;
  const hrs = Math.round(mins / 60);
  return `about ${hrs} hr`;
}

function loadJobs() {
  for (const id of fs.readdirSync(DATA)) {
    if (id === 'stats.json') continue;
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
// Streams the request body to disk, hashing as it goes. Resolves {bytes, sha256}.
// If `expectSha` is given and the upload does not match, the file is discarded and it rejects with err.code = 'BAD_HASH'.
function saveStream(req, dest, maxBytes, expectSha) {
  return new Promise((resolve, reject) => {
    const tmp = dest + '.part';
    const out = fs.createWriteStream(tmp);
    const hash = crypto.createHash('sha256');
    let n = 0, dead = false;
    req.on('data', (c) => {
      n += c.length; hash.update(c);
      if (n > maxBytes && !dead) { dead = true; out.destroy(); fs.unlink(tmp, () => {}); reject(new Error('file too large')); req.destroy(); }
    });
    req.pipe(out);
    out.on('finish', () => {
      if (dead) return;
      const sha = hash.digest('hex');
      if (expectSha && String(expectSha).toLowerCase() !== sha) {
        fs.unlink(tmp, () => {});
        const e = new Error('checksum mismatch: upload was damaged in transit'); e.code = 'BAD_HASH'; return reject(e);
      }
      fs.renameSync(tmp, dest); resolve({ bytes: n, sha256: sha });
    });
    out.on('error', (e) => { if (!dead) { dead = true; reject(e); } });
    req.on('error', (e) => { if (!dead) { dead = true; out.destroy(); reject(e); } });
  });
}
// Serves a file with HTTP Range support so a dropped download of a huge panorama resumes instead of restarting.
// onComplete() fires only when the last byte of the file has been written to the socket.
function streamFile(req, res, file, type, name, extra = {}, onComplete = null) {
  if (!fs.existsSync(file)) return send(res, 404, { error: 'not found' });
  const st = fs.statSync(file);
  let start = 0, end = st.size - 1, code = 200;
  const rg = /^bytes=(\d*)-(\d*)$/.exec(String(req.headers.range || ''));
  if (rg && (rg[1] !== '' || rg[2] !== '')) {
    if (rg[1] === '') { start = Math.max(0, st.size - parseInt(rg[2], 10)); }
    else { start = parseInt(rg[1], 10); if (rg[2] !== '') end = Math.min(end, parseInt(rg[2], 10)); }
    if (!(start <= end) || start >= st.size) {
      res.writeHead(416, { 'Content-Range': `bytes */${st.size}`, 'Access-Control-Allow-Origin': '*' });
      return res.end();
    }
    code = 206;
  }
  const hdr = {
    'Content-Type': type, 'Content-Length': end - start + 1, 'Accept-Ranges': 'bytes',
    'Content-Disposition': `attachment; filename="${name}"`,
    'Access-Control-Allow-Origin': '*', 'Access-Control-Expose-Headers': '*',
    'Cache-Control': 'no-store', 'Referrer-Policy': 'no-referrer', 'X-Content-Type-Options': 'nosniff',
    ...extra,
  };
  if (code === 206) hdr['Content-Range'] = `bytes ${start}-${end}/${st.size}`;
  res.writeHead(code, hdr);
  const rs = fs.createReadStream(file, { start, end });
  rs.pipe(res);
  if (onComplete && end === st.size - 1) res.on('finish', onComplete);
}

// simple per-IP rate limit on job creation / submit
const hits = new Map();
function limited(ip) {
  const now = Date.now();
  const arr = (hits.get(ip) || []).filter((t) => now - t < 60000);
  arr.push(now); hits.set(ip, arr);
  return arr.length > RATE_PER_MIN;
}
const SALT = crypto.randomBytes(16);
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
function queuePos(j) {
  return [...jobs.values()].filter((x) => x.state === 'queued').sort((a, b) => a.submittedAt - b.submittedAt).findIndex((x) => x.id === j.id) + 1;
}
function computeEta(j, qPos) {
  const avg = avgStitchSec();
  if (!avg) return { avgJobSec: null, etaSec: null, etaText: null };
  let etaSec = null;
  if (j.state === 'queued') {
    etaSec = Math.max(10, qPos * avg);
  } else if (j.state === 'processing') {
    const p = Math.max(0, Math.min(99, j.progress || 0));
    etaSec = Math.max(10, Math.round(avg * (1 - p / 100)));
  }
  return { avgJobSec: avg, etaSec, etaText: formatEtaText(etaSec) };
}
const publicView = (j) => {
  const qPos = j.state === 'queued' ? queuePos(j) : 0;
  const eta = computeEta(j, qPos);
  const out = {
    id: j.id, state: j.state, progress: j.progress || 0, error: j.error || null,
    files: j.files.length, queuePosition: qPos,
    resultReady: j.state === 'done',
    storage: j.storage || (S3_ENABLED ? 's3' : 'local'),
    avgJobSec: eta.avgJobSec, etaSec: eta.etaSec, etaText: eta.etaText,
  };
  if (j.state === 'uploading') out.uploadedFiles = j.files;
  if (j.state === 'done') {
    if (j.resultBytes) out.resultBytes = j.resultBytes;
    if (j.resultSha256) out.resultSha256 = j.resultSha256;
  }
  if (j.state === 'done' && j.storage === 's3' && S3_ENABLED) {
    out.resultUrl = s3Presign('GET', `jobs/${j.id}/result.jpg`, 1800);
  }
  return out;
};

const server = http.createServer(async (req, res) => {
  try {
    const url = new URL(req.url, 'http://x');
    const p = url.pathname;
    if (req.method === 'OPTIONS') return send(res, 204, '');
    if (req.method === 'GET' && (p === '/' || p === '/index.html'))
      return send(res, 200, fs.readFileSync(path.join(__dirname, 'public', 'index.html'), 'utf8'));
    if (req.method === 'GET' && p === '/health')
      return send(res, 200, { ok: true, version: 4, needsKey: !!SENDER_KEY, storage: S3_ENABLED ? 's3' : 'local', avgJobSec: avgStitchSec() });

    let m;
    // ---------- sender side ----------
    if (req.method === 'POST' && p === '/api/jobs') {
      if (!senderAuthed(req)) return send(res, 401, { error: 'bad sender key' });
      if (limited(ipOf(req))) return send(res, 429, { error: 'slow down' });
      if ([...jobs.values()].filter((j) => j.state === 'queued' || j.state === 'processing').length >= MAX_QUEUE)
        return send(res, 503, { error: 'queue full, try later' });
      const body = await readJson(req, 2 * 1024 * 1024);
      const id = rid(8), secret = rid(16);
      const storage = S3_ENABLED ? 's3' : 'local';
      fs.mkdirSync(path.join(dir(id), 'in'), { recursive: true });
      const j = {
        id, secret, state: 'uploading', progress: 0, files: [], createdAt: Date.now(), submittedAt: 0,
        options: { ...(body.options || {}) }, label: '', storage,
        lastBeat: Date.now(),
      };
      jobs.set(id, j); save(j);
      return send(res, 201, { id, secret, maxFileMB: MAX_FILE_MB, maxFiles: MAX_FILES, storage });
    }

    // Batch presigned PUT URLs for direct R2/B2 upload
    if ((m = p.match(/^\/api\/jobs\/([a-f0-9]+)\/upload-urls$/)) && req.method === 'POST') {
      const j = jobFor(req, m[1]);
      if (!j) return send(res, 404, { error: 'no such job' });
      if (j.state !== 'uploading') return send(res, 409, { error: 'job already submitted' });
      if (!S3_ENABLED || j.storage !== 's3') return send(res, 400, { error: 's3 storage not enabled' });
      const body = await readJson(req, 256 * 1024);
      const names = Array.isArray(body.names) ? body.names : [];
      if (names.length > MAX_FILES) return send(res, 413, { error: 'too many files' });
      const urls = {};
      for (const raw of names) {
        const name = String(raw);
        if (!safeName(name)) return send(res, 400, { error: 'bad file name: ' + name });
        urls[name] = s3Presign('PUT', `jobs/${j.id}/in/${name}`, 3600);
      }
      return send(res, 200, { urls, uploadedFiles: j.files });
    }

    // Confirm a single uploaded file (useful for S3 resumable progress tracking)
    if ((m = p.match(/^\/api\/jobs\/([a-f0-9]+)\/files\/([^/]+)\/confirm$/)) && req.method === 'POST') {
      const j = jobFor(req, m[1]);
      if (!j) return send(res, 404, { error: 'no such job' });
      if (j.state !== 'uploading') return send(res, 409, { error: 'job already submitted' });
      const name = decodeURIComponent(m[2]);
      if (!safeName(name)) return send(res, 400, { error: 'bad file name' });
      if (!j.files.includes(name)) {
        if (j.files.length >= MAX_FILES) return send(res, 413, { error: 'too many files' });
        j.files.push(name);
        save(j);
      }
      return send(res, 200, { ok: true, files: j.files.length });
    }

    if ((m = p.match(/^\/api\/jobs\/([a-f0-9]+)\/files\/([^/]+)$/)) && req.method === 'PUT') {
      const j = jobFor(req, m[1]);
      if (!j) return send(res, 404, { error: 'no such job' });
      if (j.state !== 'uploading') return send(res, 409, { error: 'job already submitted' });
      const name = decodeURIComponent(m[2]);
      if (!safeName(name)) return send(res, 400, { error: 'bad file name' });
      if (!j.files.includes(name) && j.files.length >= MAX_FILES) return send(res, 413, { error: 'too many files' });
      try {
        await saveStream(req, path.join(dir(j.id), 'in', name), MAX_FILE_MB * 1024 * 1024, req.headers['x-content-sha256']);
      } catch (e) {
        if (e.code === 'BAD_HASH') return send(res, 422, { error: e.message });
        throw e;
      }
      if (!j.files.includes(name)) j.files.push(name);
      save(j);
      return send(res, 200, { ok: true, files: j.files.length });
    }

    if ((m = p.match(/^\/api\/jobs\/([a-f0-9]+)\/submit$/)) && req.method === 'POST') {
      const j = jobFor(req, m[1]);
      if (!j) return send(res, 404, { error: 'no such job' });
      const body = await readJson(req, 256 * 1024).catch(() => ({}));
      if (j.storage === 's3' && Array.isArray(body.files)) {
        for (const raw of body.files) {
          const name = String(raw);
          if (safeName(name) && !j.files.includes(name) && j.files.length < MAX_FILES) j.files.push(name);
        }
      }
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
      jobs.delete(j.id);
      s3CleanupJob(j);
      fs.rm(dir(j.id), { recursive: true, force: true }, () => {});
      return send(res, 200, { ok: true });
    }

    if ((m = p.match(/^\/api\/jobs\/([a-f0-9]+)\/result$/)) && req.method === 'GET') {
      const j = jobFor(req, m[1]);
      if (!j) return send(res, 404, { error: 'no such job' });
      if (j.state !== 'done') return send(res, 409, { error: 'not ready' });
      const wantsAck = req.headers['x-client-acks'] === '1';
      if (wantsAck) { j.ackMode = true; save(j); }
      if (j.storage === 's3' && S3_ENABLED) {
        if (!j.downloadedAt && !wantsAck) { j.downloadedAt = Date.now(); save(j); }
        const signed = s3Presign('GET', `jobs/${j.id}/result.jpg`, 1800, {
          'response-content-disposition': `attachment; filename="panorama_${j.id}.jpg"`,
        });
        if (url.searchParams.get('json') === '1') return send(res, 200, { url: signed });
        res.writeHead(302, { Location: signed, 'Access-Control-Allow-Origin': '*', 'Cache-Control': 'no-store' });
        return res.end();
      }
      const extra = j.resultSha256 ? { 'X-Content-SHA256': j.resultSha256 } : {};
      return streamFile(req, res, path.join(dir(j.id), 'result.jpg'), 'image/jpeg', `panorama_${j.id}.jpg`, extra,
        () => { if (!j.downloadedAt && !j.ackMode) { j.downloadedAt = Date.now(); save(j); } });
    }

    // The client confirms it received AND verified the panorama: start the (short) delete timer now.
    if ((m = p.match(/^\/api\/jobs\/([a-f0-9]+)\/ack$/)) && req.method === 'POST') {
      const j = jobFor(req, m[1]);
      if (!j) return send(res, 404, { error: 'no such job' });
      if (j.state !== 'done') return send(res, 409, { error: 'not ready' });
      if (!j.downloadedAt) { j.downloadedAt = Date.now(); save(j); }
      return send(res, 200, { ok: true });
    }

    // ---------- stitcher side ----------
    if (p.startsWith('/api/stitcher/')) {
      if (!stitcherAuthed(req)) return send(res, 401, { error: 'bad stitcher token' });
      if (req.method === 'GET' && p === '/api/stitcher/next') {
        const waitMs = Math.max(0, Math.min(30, parseInt(url.searchParams.get('wait') || '0', 10) || 0)) * 1000;
        const until = Date.now() + waitMs;
        let gone = false; req.on('close', () => { gone = true; });
        for (;;) {
          const q = [...jobs.values()].filter((j) => j.state === 'queued').sort((a, b) => a.submittedAt - b.submittedAt);
          if (q.length) {
            const j = q[0]; j.state = 'processing'; j.startedAt = Date.now(); j.lastBeat = Date.now(); j.progress = 0; save(j);
            const payload = { id: j.id, files: j.files, options: j.options, label: j.label, storage: j.storage || 'local' };
            if (j.storage === 's3' && S3_ENABLED) {
              const downloadUrls = {};
              for (const f of j.files) downloadUrls[f] = s3Presign('GET', `jobs/${j.id}/in/${f}`, 3600);
              payload.downloadUrls = downloadUrls;
              payload.resultUploadUrl = s3Presign('PUT', `jobs/${j.id}/result.jpg`, 3600);
            }
            return send(res, 200, payload);
          }
          if (gone || Date.now() >= until) return send(res, 204, '');
          await new Promise((r) => setTimeout(r, 400));
        }
      }
      if (req.method === 'GET' && p === '/api/stitcher/stats') {
        const c = { queued: 0, processing: 0, done: 0, failed: 0, uploading: 0 };
        for (const j of jobs.values()) c[j.state] = (c[j.state] || 0) + 1;
        return send(res, 200, { ...c, totalStitched, avgJobSec: avgStitchSec(), storage: S3_ENABLED ? 's3' : 'local', uptimeSec: Math.round(process.uptime()) });
      }
      if ((m = p.match(/^\/api\/stitcher\/jobs\/([a-f0-9]+)\/files\/([^/]+)$/)) && req.method === 'GET') {
        const j = jobs.get(m[1]); const name = decodeURIComponent(m[2]);
        if (!j || !safeName(name) || !j.files.includes(name)) return send(res, 404, { error: 'not found' });
        j.lastBeat = Date.now();
        return streamFile(req, res, path.join(dir(j.id), 'in', name), 'application/octet-stream', name);
      }
      if ((m = p.match(/^\/api\/stitcher\/jobs\/([a-f0-9]+)\/progress$/)) && req.method === 'POST') {
        const j = jobs.get(m[1]); if (!j) return send(res, 404, { error: 'no such job' });
        const b = await readJson(req);
        j.progress = Math.max(0, Math.min(100, Math.round(+b.pct || 0))); j.lastBeat = Date.now(); save(j);
        return send(res, 200, { ok: true });
      }
      if ((m = p.match(/^\/api\/stitcher\/jobs\/([a-f0-9]+)\/done$/)) && req.method === 'POST') {
        const j = jobs.get(m[1]); if (!j) return send(res, 404, { error: 'no such job' });
        const b = await readJson(req).catch(() => ({}));
        if (/^[a-f0-9]{64}$/i.test(String(b.sha256 || ''))) j.resultSha256 = String(b.sha256).toLowerCase();
        if (Number(b.bytes) > 0) j.resultBytes = Number(b.bytes);
        j.state = 'done'; j.progress = 100; j.doneAt = Date.now(); totalStitched++;
        recordDuration(Number(b.elapsedMs) || (j.startedAt ? j.doneAt - j.startedAt : 0));
        save(j); saveStats();
        if (j.storage === 's3' && S3_ENABLED) {
          for (const name of (j.files || [])) s3DeleteObject(`jobs/${j.id}/in/${name}`);
        }
        fs.rm(path.join(dir(j.id), 'in'), { recursive: true, force: true }, () => {});
        return send(res, 200, { ok: true });
      }
      if ((m = p.match(/^\/api\/stitcher\/jobs\/([a-f0-9]+)\/result$/)) && req.method === 'PUT') {
        const j = jobs.get(m[1]); if (!j) return send(res, 404, { error: 'no such job' });
        let info;
        try {
          info = await saveStream(req, path.join(dir(j.id), 'result.jpg'), 400 * 1024 * 1024, req.headers['x-content-sha256']);
        } catch (e) {
          if (e.code === 'BAD_HASH') return send(res, 422, { error: e.message });
          throw e;
        }
        j.resultBytes = info.bytes; j.resultSha256 = info.sha256;
        j.state = 'done'; j.progress = 100; j.doneAt = Date.now(); totalStitched++;
        if (j.startedAt) recordDuration(j.doneAt - j.startedAt);
        save(j); saveStats();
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
    if (j.state === 'uploading' && now - j.createdAt > UPLOAD_STALE_MIN * 60000) { jobs.delete(j.id); s3CleanupJob(j); fs.rm(dir(j.id), { recursive: true, force: true }, () => {}); continue; }
    if (j.downloadedAt && now - j.downloadedAt > KEEP_AFTER_DOWNLOAD_MIN * 60000) { jobs.delete(j.id); s3CleanupJob(j); fs.rm(dir(j.id), { recursive: true, force: true }, () => {}); continue; }
    if (age > TTL_HOURS * 3600000) { jobs.delete(j.id); s3CleanupJob(j); fs.rm(dir(j.id), { recursive: true, force: true }, () => {}); }
  }
  for (const [ip, arr] of hits) if (!arr.some((t) => now - t < 60000)) hits.delete(ip);
}, 30000).unref();

loadStats();
loadJobs();
if (require.main === module) server.listen(PORT, () => console.log(`Orbit360 Relay v4 on :${PORT} (${S3_ENABLED ? 'S3/R2/B2' : 'local'} storage)`));
module.exports = server;
