'use strict';
// Orbit360 Relay v10 - zero dependencies (Node 18+).
// v13: LIVE lane (/api/live/*, /api/stitcher/live/*): real-time select + fill, one held-open request per tap, no polling, nothing on disk.
// v12: SAM_SELECT job type (the Client has no AI inside any more: smart selection and erase both run on the Stitcher through the relay), interactive like CROP_ERASE.
// v11: worker registry + ?only= for every job type, so laptops / second phones share the work. v10: CROP_ERASE jobs (a ~200 KB crop + mask instead of a whole panorama) jump the queue; workers can poll with ?only=CROP_ERASE.
// v8: timed 360 share links (/v/<id>): a browser viewer, auto-deleted after 5 min .. 24 h, revocable by the sender.
// v7: owner admin API (/api/stitcher/admin/*) for the Stitcher dashboard: live overview, job control, runtime settings, APK publishing.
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
let SENDER_KEY = process.env.SENDER_KEY || '';               // optional: if set, senders must send x-sender-key
let MAX_FILE_MB = parseInt(process.env.MAX_FILE_MB || '300', 10);
let MAX_FILES = parseInt(process.env.MAX_FILES || '400', 10);
let KEEP_AFTER_DOWNLOAD_MIN = parseInt(process.env.KEEP_AFTER_DOWNLOAD_MIN || '10', 10);
const UPLOAD_STALE_MIN = parseInt(process.env.UPLOAD_STALE_MIN || '90', 10);
let MAX_QUEUE = parseInt(process.env.MAX_QUEUE || '50', 10);
let TTL_HOURS = parseInt(process.env.TTL_HOURS || '12', 10);
let LEASE_MIN = parseInt(process.env.LEASE_MIN || '10', 10);
let RATE_PER_MIN = parseInt(process.env.RATE_PER_MIN || '30', 10);
let MAX_SHARES = parseInt(process.env.MAX_SHARES || '40', 10);          // 360 links alive at the same time
let MAX_SHARE_MB = parseInt(process.env.MAX_SHARE_MB || '60', 10);      // size of one shared picture (the app sends a web-sized copy)
const SHARE_TTLS_MIN = [5, 10, 30, 60, 180, 360, 480, 720, 1440];       // the only lifetimes a sender may pick (max 24 h)
const SHARE_UPLOAD_MIN = 30;                                            // a link whose picture never arrived is dropped after this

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

// ---------- Owner-adjustable settings (persist in DATA/config.json; env vars are the defaults) ----------
let ACCEPT_JOBS = true;
const CONFIG_FILE = path.join(DATA, 'config.json');
const NUM_LIMITS = {            // key -> [min, max]
  maxQueue: [1, 500], maxFileMB: [1, 2000], maxFiles: [1, 2000],
  ttlHours: [1, 168], keepAfterDownloadMin: [1, 1440], leaseMin: [2, 240], ratePerMin: [1, 600],
  maxShares: [1, 500], maxShareMB: [1, 300],
};
function getConfig() {
  return { acceptJobs: ACCEPT_JOBS, senderKey: SENDER_KEY, maxQueue: MAX_QUEUE, maxFileMB: MAX_FILE_MB, maxFiles: MAX_FILES,
    ttlHours: TTL_HOURS, keepAfterDownloadMin: KEEP_AFTER_DOWNLOAD_MIN, leaseMin: LEASE_MIN, ratePerMin: RATE_PER_MIN,
    maxShares: MAX_SHARES, maxShareMB: MAX_SHARE_MB };
}
function applyConfig(c) {
  if (typeof c.acceptJobs === 'boolean') ACCEPT_JOBS = c.acceptJobs;
  if (typeof c.senderKey === 'string') SENDER_KEY = c.senderKey.trim().slice(0, 120);
  for (const [k, [lo, hi]] of Object.entries(NUM_LIMITS)) {
    const n = parseInt(c[k], 10);
    if (!Number.isFinite(n)) continue;
    const v = Math.max(lo, Math.min(hi, n));
    if (k === 'maxQueue') MAX_QUEUE = v; else if (k === 'maxFileMB') MAX_FILE_MB = v; else if (k === 'maxFiles') MAX_FILES = v;
    else if (k === 'ttlHours') TTL_HOURS = v; else if (k === 'keepAfterDownloadMin') KEEP_AFTER_DOWNLOAD_MIN = v;
    else if (k === 'leaseMin') LEASE_MIN = v; else if (k === 'ratePerMin') RATE_PER_MIN = v;
    else if (k === 'maxShares') MAX_SHARES = v; else if (k === 'maxShareMB') MAX_SHARE_MB = v;
  }
}
function loadConfig() { try { applyConfig(JSON.parse(fs.readFileSync(CONFIG_FILE, 'utf8'))); } catch (_) { /* defaults */ } }
function saveConfig() { fs.writeFileSync(CONFIG_FILE, JSON.stringify(getConfig())); }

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
    if (id === 'stats.json' || id === 'config.json' || id === 'updates.json' || id === 'apk' || id === 'shares') continue;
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


// ---------- App updates: "Check for update" in the Client and Stitcher apps ----------
// Edit updates.json (in DATA_DIR, which survives redeploys, or public/updates.json) whenever you publish a new APK.
// Either give a full "apkUrl" (e.g. a GitHub release asset) or drop the APK into DATA_DIR/apk (or public/apk) and set
// "apkFile": the relay then serves it (with resume support) and fills in the SHA-256 for you.
const UPDATE_FILES = [path.join(DATA, 'updates.json'), path.join(__dirname, 'public', 'updates.json')];
const APK_DIRS = [path.join(DATA, 'apk'), path.join(__dirname, 'public', 'apk')];
const shaCache = new Map();   // file -> { mtimeMs, size, sha }
function findApk(name) {
  if (!/^[A-Za-z0-9._-]+\.apk$/.test(name || '')) return null;
  for (const d of APK_DIRS) { const f = path.join(d, name); if (fs.existsSync(f)) return f; }
  return null;
}
function apkSha(file) {
  const st = fs.statSync(file); const c = shaCache.get(file);
  if (c && c.mtimeMs === st.mtimeMs && c.size === st.size) return c.sha;
  const sha = crypto.createHash('sha256').update(fs.readFileSync(file)).digest('hex');
  shaCache.set(file, { mtimeMs: st.mtimeMs, size: st.size, sha });
  return sha;
}
function updateInfo(req) {
  let raw = {};
  for (const f of UPDATE_FILES) { try { raw = JSON.parse(fs.readFileSync(f, 'utf8')); break; } catch (_) { /* next */ } }
  const proto = String(req.headers['x-forwarded-proto'] || 'https').split(',')[0].trim();
  const origin = `${proto}://${req.headers.host}`;
  const out = {};
  for (const app of ['client', 'stitcher']) {
    const r = raw[app] || {};
    const e = {
      versionCode: parseInt(r.versionCode, 10) || 0,
      versionName: String(r.versionName || ''),
      apkUrl: String(r.apkUrl || ''),
      sha256: String(r.sha256 || '').toLowerCase(),
      notes: String(r.notes || '').slice(0, 600),
    };
    if (!e.apkUrl && r.apkFile) {
      const f = findApk(String(r.apkFile));
      if (f) { e.apkUrl = `${origin}/apk/${encodeURIComponent(String(r.apkFile))}`; if (!e.sha256) e.sha256 = apkSha(f); }
    }
    if (e.apkUrl.startsWith('/')) e.apkUrl = origin + e.apkUrl;
    if (!/^https?:\/\//.test(e.apkUrl)) e.apkUrl = '';
    out[app] = e;
  }
  return out;
}


// ---------- Timed 360 share links (v8) ----------
// A sender (the Client app) creates a link, uploads ONE web-sized picture, and anyone with the link can look around in a browser
// until it expires (5 min .. 24 h) or the sender stops it. The picture is deleted from disk at that moment. No accounts, no IPs
// stored, no logs. The link id is 96 random bits, so it cannot be guessed.
const SHARE_DIR = path.join(DATA, 'shares');
const shares = new Map();   // id -> { id, secret, state:'uploading'|'live', ttlMin, createdAt, expiresAt, bytes, mime, hfov, vfov, title, views }
fs.mkdirSync(SHARE_DIR, { recursive: true });
const shareDir = (id) => path.join(SHARE_DIR, id);
const shareImg = (id) => path.join(SHARE_DIR, id, 'image.bin');
function saveShare(sh) { try { fs.writeFileSync(path.join(shareDir(sh.id), 'meta.json'), JSON.stringify(sh)); } catch (_) {} }
function dropShare(sh) { shares.delete(sh.id); try { fs.rmSync(shareDir(sh.id), { recursive: true, force: true }); } catch (_) {} }   // synchronous: when this returns the picture is gone
function loadShares() {
  let names = []; try { names = fs.readdirSync(SHARE_DIR); } catch (_) {}
  for (const id of names) {
    try {
      const sh = JSON.parse(fs.readFileSync(path.join(SHARE_DIR, id, 'meta.json'), 'utf8'));
      if (sh.state !== 'live' || sh.expiresAt <= Date.now() || !fs.existsSync(shareImg(id))) { fs.rmSync(shareDir(id), { recursive: true, force: true }); continue; }
      shares.set(id, sh);
    } catch (_) { try { fs.rmSync(shareDir(id), { recursive: true, force: true }); } catch (_) {} }
  }
}
function sweepShares(now) {
  for (const sh of [...shares.values()]) {
    if (sh.state === 'live' && now >= sh.expiresAt) dropShare(sh);
    else if (sh.state === 'uploading' && now - sh.createdAt > SHARE_UPLOAD_MIN * 60000) dropShare(sh);
  }
}
const shareFor = (req, id) => { const sh = shares.get(id); return sh && safeEq(req.headers['x-share-secret'] || '', sh.secret) ? sh : null; };
const shareLive = (id) => { const sh = shares.get(id); return sh && sh.state === 'live' && sh.expiresAt > Date.now() ? sh : null; };
function shareOrigin(req) { return `${String(req.headers['x-forwarded-proto'] || 'https').split(',')[0].trim()}://${req.headers.host}`; }
function shareView(sh, req) {
  return { id: sh.id, state: sh.state, ttlMin: sh.ttlMin, expiresAt: sh.expiresAt || 0, secondsLeft: sh.expiresAt ? Math.max(0, Math.round((sh.expiresAt - Date.now()) / 1000)) : 0,
    views: sh.views || 0, bytes: sh.bytes || 0, url: `${shareOrigin(req)}/v/${sh.id}` };
}
const PAGE_HEADERS = {
  'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store', 'Referrer-Policy': 'no-referrer', 'X-Content-Type-Options': 'nosniff',
  'X-Robots-Tag': 'noindex, nofollow, noarchive',
  'Content-Security-Policy': "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src 'self' blob: data:; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'",
};
const GONE_HTML = `<!doctype html><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1"><meta name=robots content="noindex"><title>Link expired</title>
<body style="margin:0;min-height:100vh;display:grid;place-items:center;background:#0b0c10;color:#e8eaed;font:16px system-ui,sans-serif;text-align:center;padding:24px">
<div><div style="font-size:44px">⏱</div><h2 style="margin:.4em 0">This 360° link has expired</h2><p style="opacity:.7;max-width:30em">Shared views are deleted automatically when their time is up, or when the sender stops sharing. Ask the sender for a new link.</p></div>`;
let viewerTpl = '';
function viewerHtml(sh) {
  if (!viewerTpl) viewerTpl = fs.readFileSync(path.join(__dirname, 'public', 'viewer.html'), 'utf8');
  const cfg = JSON.stringify({ expiresAt: sh.expiresAt, hfov: sh.hfov, vfov: sh.vfov, title: sh.title, now: Date.now() }).replace(/</g, '\\u003c');
  return viewerTpl.replace('/*__CFG__*/null', cfg);
}
async function shareRoute(req, res, p, url) {
  let m;
  if (req.method === 'POST' && p === '/api/shares') {
    if (!senderAuthed(req)) return send(res, 401, { error: 'bad sender key' });
    if (!ACCEPT_JOBS) return send(res, 503, { error: 'sharing is paused by the owner, try later' });
    if (limited(ipOf(req))) return send(res, 429, { error: 'slow down' });
    const b = await readJson(req).catch(() => ({}));
    const ttlMin = parseInt(b.ttlMin, 10);
    if (!SHARE_TTLS_MIN.includes(ttlMin)) return send(res, 400, { error: 'ttlMin must be one of ' + SHARE_TTLS_MIN.join(', ') });
    if (shares.size >= MAX_SHARES) return send(res, 503, { error: 'too many shared links right now, try again in a few minutes' });
    const num = (v, lo, hi, d) => { const n = Number(v); return Number.isFinite(n) ? Math.max(lo, Math.min(hi, n)) : d; };
    const id = rid(12), secret = rid(16);
    fs.mkdirSync(shareDir(id), { recursive: true });
    const sh = { id, secret, state: 'uploading', ttlMin, createdAt: Date.now(), expiresAt: 0, bytes: 0, mime: '', views: 0,
      hfov: num(b.hfov, 30, 360, 360), vfov: num(b.vfov, 20, 180, 180), title: String(b.title || '').replace(/[\u0000-\u001f<>]/g, '').slice(0, 60) };
    shares.set(id, sh); saveShare(sh);
    return send(res, 201, { id, secret, maxMB: MAX_SHARE_MB, ttlMin, url: `${shareOrigin(req)}/v/${id}` });
  }
  if ((m = p.match(/^\/api\/shares\/([a-f0-9]+)\/image$/)) && req.method === 'PUT') {
    const sh = shareFor(req, m[1]);
    if (!sh) return send(res, 404, { error: 'no such share' });
    if (sh.state !== 'uploading') return send(res, 409, { error: 'picture already uploaded' });
    let info;
    try { info = await saveStream(req, shareImg(sh.id), MAX_SHARE_MB * 1024 * 1024, req.headers['x-content-sha256']); }
    catch (e) { return send(res, e.code === 'BAD_HASH' ? 422 : 413, { error: e.message }); }
    const head = Buffer.alloc(12); const fd = fs.openSync(shareImg(sh.id), 'r'); fs.readSync(fd, head, 0, 12, 0); fs.closeSync(fd);
    const mime = head[0] === 0xff && head[1] === 0xd8 ? 'image/jpeg' : head.slice(1, 4).toString() === 'PNG' ? 'image/png'
      : head.slice(0, 4).toString() === 'RIFF' && head.slice(8, 12).toString() === 'WEBP' ? 'image/webp' : '';
    if (!mime) { dropShare(sh); return send(res, 415, { error: 'only JPEG, PNG or WebP pictures can be shared' }); }
    sh.mime = mime; sh.bytes = info.bytes; sh.state = 'live'; sh.expiresAt = Date.now() + sh.ttlMin * 60000;   // the clock starts when the picture is in
    saveShare(sh);
    return send(res, 200, shareView(sh, req));
  }
  if ((m = p.match(/^\/api\/shares\/([a-f0-9]+)$/))) {
    const sh = shareFor(req, m[1]);
    if (!sh) return send(res, 404, { error: 'no such share (expired or stopped)' });
    if (req.method === 'GET') return send(res, 200, shareView(sh, req));
    if (req.method === 'DELETE') { dropShare(sh); return send(res, 200, { ok: true }); }
  }
  // ----- the public viewer: whoever has the link
  if (req.method === 'GET' && (m = p.match(/^\/v\/([a-f0-9]+)$/))) {
    const sh = shareLive(m[1]);
    if (!sh) { res.writeHead(404, PAGE_HEADERS); return res.end(GONE_HTML); }
    sh.views = (sh.views || 0) + 1;
    res.writeHead(200, PAGE_HEADERS); return res.end(viewerHtml(sh));
  }
  if (req.method === 'GET' && (m = p.match(/^\/v\/([a-f0-9]+)\/image$/))) {
    const sh = shareLive(m[1]);
    if (!sh) return send(res, 404, { error: 'expired' });
    return streamFile(req, res, shareImg(sh.id), sh.mime || 'image/jpeg', 'view', { 'Content-Disposition': 'inline', 'X-Robots-Tag': 'noindex' });
  }
  return null;
}


// ---------- Owner admin API (token-protected, used by the Stitcher app's Owner Dashboard) ----------
const authFails = new Map();
const APK_RE = /^[A-Za-z0-9._-]{1,80}\.apk$/;
// v9: tells the owner dashboard whether DATA_DIR survives a restart. On Render without a disk, uploaded APKs and the
// published update (updates.json) vanish at every restart/redeploy, and phones then silently see "no update".
function storageInfo() {
  let persistent = null;
  try {
    const real = fs.realpathSync(DATA);
    let best = null;
    for (const line of fs.readFileSync('/proc/mounts', 'utf8').split('\n')) {
      const a = line.split(' ');
      if (a.length < 3) continue;
      const mp = a[1].replace(/\\040/g, ' ');
      const inside = real === mp || real.startsWith(mp.endsWith('/') ? mp : mp + '/');
      if (inside && (!best || mp.length > best.mp.length)) best = { mp, type: a[2] };
    }
    if (best) persistent = best.mp !== '/' && !['overlay', 'tmpfs', 'shm', 'aufs'].includes(best.type);
  } catch (_) { /* not Linux: unknown */ }
  return { dir: DATA, persistent };
}
let diskCache = { at: 0, jobsBytes: 0, apkBytes: 0 };
function dirBytes(d) {
  let n = 0;
  try {
    for (const e of fs.readdirSync(d, { withFileTypes: true })) {
      const f = path.join(d, e.name);
      if (e.isDirectory()) n += dirBytes(f); else { try { n += fs.statSync(f).size; } catch (_) {} }
    }
  } catch (_) {}
  return n;
}
function diskUsage() {
  if (Date.now() - diskCache.at < 15000) return diskCache;
  let jobsBytes = 0;
  for (const j of jobs.values()) jobsBytes += dirBytes(dir(j.id));
  diskCache = { at: Date.now(), jobsBytes, apkBytes: dirBytes(path.join(DATA, 'apk')) };
  return diskCache;
}
function listApks() {
  const out = [];
  for (const d of APK_DIRS) {
    try {
      for (const n of fs.readdirSync(d)) {
        if (!APK_RE.test(n) || out.some((x) => x.name === n)) continue;
        const st = fs.statSync(path.join(d, n));
        out.push({ name: n, bytes: st.size, modified: st.mtimeMs, sha256: apkSha(path.join(d, n)), inData: d === APK_DIRS[0] });
      }
    } catch (_) { /* dir missing */ }
  }
  return out.sort((a, b) => b.modified - a.modified);
}
function readRawUpdates() {
  for (const f of UPDATE_FILES) { try { return JSON.parse(fs.readFileSync(f, 'utf8')); } catch (_) { /* next */ } }
  return {};
}
function dropJob(j) {
  jobs.delete(j.id); s3CleanupJob(j);
  fs.rm(dir(j.id), { recursive: true, force: true }, () => {});
  diskCache.at = 0;
}
function adminJobView(j) {
  const now = Date.now();
  return {
    id: j.id, state: j.state, progress: j.progress || 0, files: (j.files || []).length, error: j.error || null,
    ageSec: Math.round((now - j.createdAt) / 1000),
    waitSec: j.state === 'queued' && j.submittedAt ? Math.round((now - j.submittedAt) / 1000) : 0,
    runSec: j.state === 'processing' && j.startedAt ? Math.round((now - j.startedAt) / 1000) : 0,
    beatSec: j.state === 'processing' ? Math.round((now - (j.lastBeat || now)) / 1000) : 0,
    resultBytes: j.resultBytes || 0, downloaded: !!j.downloadedAt,
    kind: String((j.options && (j.options.type || j.options.kind || j.options.job)) || 'stitch').slice(0, 20),
    storage: j.storage || 'local',
  };
}
// ---------- v11: workers ----------
// Any device that can reach the relay may be a worker: a Stitcher phone, a second phone, a laptop/PC (Orbit360 Worker). Each one long-polls
// /api/stitcher/next with ?worker=<id>&name=<label>&kind=phone|laptop|gpu&only=<types>. The relay hands every job to exactly one of them
// (claiming is atomic), so N workers = N jobs at the same time: 8 flaws of a Fix all are filled by 8 workers in parallel, a laptop can take
// the big stitches while the phones take the small crop fills, and so on. Nothing is stored about a worker except this in-memory table.
const JOB_TYPES = ['STITCH', 'ENHANCE', 'REPAIR', 'CROP_ERASE', 'SAM_SELECT'];   // v12: SAM_SELECT = smart tap/circle selection (a 1024 px picture + the prompt points in options, a mask comes back)
const jobTypeOf = (j) => { const t = String((j.options && j.options.type) || 'STITCH').toUpperCase(); return JOB_TYPES.includes(t) ? t : 'STITCH'; };
const workers = new Map();
const cleanLabel = (v, n) => String(v || '').replace(/[^\p{L}\p{N} ._-]/gu, '').trim().slice(0, n);
function touchWorker(url) {
  const id = cleanLabel(url.searchParams.get('worker'), 40).replace(/ /g, '');
  if (!id) return null;
  const kind = ['phone', 'laptop', 'gpu'].includes(url.searchParams.get('kind')) ? url.searchParams.get('kind') : 'other';
  const caps = String(url.searchParams.get('only') || '').toUpperCase().split(',').filter((t) => JOB_TYPES.includes(t));
  let w = workers.get(id);
  if (!w) { w = { id, name: id, kind, caps: [], firstSeen: Date.now(), jobsDone: 0, current: null, busyMs: 0 }; workers.set(id, w); }
  w.name = cleanLabel(url.searchParams.get('name'), 40) || w.name; w.kind = kind; w.caps = caps.length ? caps : JOB_TYPES.slice(); w.lastSeen = Date.now();
  return w;
}
function workerFinished(j, ok) {
  const w = j.workerId && workers.get(j.workerId); if (!w) return;
  if (w.current && w.current.id === j.id) { w.busyMs += Date.now() - w.current.since; w.current = null; if (ok) w.jobsDone++; }
}
function workerList() {
  const now = Date.now();
  for (const [id, w] of workers) if (now - w.lastSeen > 30 * 60000) workers.delete(id);
  return [...workers.values()].map((w) => {
    const cj = w.current && jobs.get(w.current.id);
    return { id: w.id, name: w.name, kind: w.kind, caps: w.caps, online: now - w.lastSeen < 45000, lastSeenSec: Math.round((now - w.lastSeen) / 1000),
             jobsDone: w.jobsDone, current: cj ? { id: cj.id, type: jobTypeOf(cj), progress: cj.progress || 0 } : null };
  }).sort((a, b) => (b.online - a.online) || a.name.localeCompare(b.name));
}

async function adminRoute(req, res, p, url) {
  const sub = p.slice('/api/stitcher/admin/'.length);
  let m;
  if (req.method === 'GET' && sub === 'overview') {
    const c = { queued: 0, processing: 0, done: 0, failed: 0, uploading: 0 };
    for (const j of jobs.values()) c[j.state] = (c[j.state] || 0) + 1;
    const d = diskUsage();
    const list = [...jobs.values()].sort((a, b) => b.createdAt - a.createdAt).slice(0, 100).map(adminJobView);
    const mem = process.memoryUsage();
    return send(res, 200, {
      version: 13, serverTime: Date.now(), counts: c, workers: workerList(), totalStitched, avgJobSec: avgStitchSec(),
      storage: S3_ENABLED ? 's3' : 'local', uptimeSec: Math.round(process.uptime()),
      config: getConfig(), disk: { jobsBytes: d.jobsBytes, apkBytes: d.apkBytes },
      memory: { rssMB: Math.round(mem.rss / 1048576), heapMB: Math.round(mem.heapUsed / 1048576) },
      jobs: list, apks: listApks(), updates: { raw: readRawUpdates() }, dataStore: storageInfo(),
      shares: { live: [...shares.values()].filter((x) => x.state === 'live').length, bytes: [...shares.values()].reduce((a, x) => a + (x.bytes || 0), 0) },
    });
  }
  if (sub === 'config') {
    if (req.method === 'GET') return send(res, 200, getConfig());
    if (req.method === 'POST') {
      const b = await readJson(req);
      applyConfig(b); saveConfig();
      return send(res, 200, getConfig());
    }
  }
  if (req.method === 'POST' && (m = sub.match(/^jobs\/([a-f0-9]+)\/(cancel|requeue)$/))) {
    const j = jobs.get(m[1]); if (!j) return send(res, 404, { error: 'no such job' });
    if (m[2] === 'cancel') { dropJob(j); return send(res, 200, { ok: true }); }
    if (!['failed', 'processing'].includes(j.state) || !fs.existsSync(path.join(dir(j.id), 'in')) || !(j.files || []).length)
      return send(res, 409, { error: 'cannot requeue: inputs are gone or job is not failed/running' });
    j.state = 'queued'; j.error = null; j.progress = 0; j.submittedAt = Date.now(); save(j);
    return send(res, 200, { ok: true });
  }
  if (req.method === 'POST' && sub === 'purge') {
    const b = await readJson(req).catch(() => ({}));
    const scope = String(b.scope || '');
    const now = Date.now(); let n = 0;
    for (const j of [...jobs.values()]) {
      const hit = scope === 'all' ? true
        : scope === 'failed' ? j.state === 'failed'
        : scope === 'done' ? j.state === 'done'
        : scope === 'uploading' ? j.state === 'uploading'
        : scope === 'queued' ? j.state === 'queued'
        : scope === 'stuck' ? (j.state === 'processing' && now - (j.lastBeat || 0) > 3 * 60000)
        : false;
      if (hit) { dropJob(j); n++; }
    }
    if (scope === 'shares' || scope === 'all') for (const sh of [...shares.values()]) { dropShare(sh); n++; }
    if (!['shares', 'all', 'failed', 'done', 'uploading', 'queued', 'stuck'].includes(scope)) return send(res, 400, { error: 'bad scope' });
    return send(res, 200, { ok: true, removed: n });
  }
  if (req.method === 'GET' && sub === 'apks') return send(res, 200, { apks: listApks() });
  if ((m = sub.match(/^apk\/([A-Za-z0-9._-]+\.apk)$/)) && APK_RE.test(m[1])) {
    const apkDir = APK_DIRS[0]; const dest = path.join(apkDir, m[1]);
    if (req.method === 'PUT') {
      fs.mkdirSync(apkDir, { recursive: true });
      let info;
      try { info = await saveStream(req, dest, 600 * 1024 * 1024, req.headers['x-content-sha256']); }
      catch (e) { return send(res, e.code === 'BAD_HASH' ? 422 : 500, { error: e.message }); }
      diskCache.at = 0;
      return send(res, 200, { ok: true, name: m[1], bytes: info.bytes, sha256: info.sha256 });
    }
    if (req.method === 'DELETE') {
      if (!fs.existsSync(dest)) return send(res, 404, { error: 'not found (only uploaded APKs can be deleted)' });
      fs.unlinkSync(dest); shaCache.delete(dest); diskCache.at = 0;
      return send(res, 200, { ok: true });
    }
  }
  if (sub === 'updates') {
    if (req.method === 'GET') return send(res, 200, { raw: readRawUpdates(), effective: updateInfo(req), apks: listApks() });
    if (req.method === 'POST') {
      const b = await readJson(req, 128 * 1024);
      const cur = readRawUpdates();
      for (const app of ['client', 'stitcher']) {
        if (!b[app] || typeof b[app] !== 'object') continue;
        const i = b[app], o = Object.assign({}, cur[app] || {});
        if (i.versionCode !== undefined) {
          const n = parseInt(i.versionCode, 10);
          if (!Number.isFinite(n) || n < 0 || n > 2000000000) return send(res, 400, { error: app + ': bad versionCode' });
          o.versionCode = n;
        }
        if (i.versionName !== undefined) o.versionName = String(i.versionName).slice(0, 40);
        if (i.notes !== undefined) o.notes = String(i.notes).slice(0, 600);
        if (i.sha256 !== undefined) {
          const h = String(i.sha256).trim().toLowerCase();
          if (h && !/^[a-f0-9]{64}$/.test(h)) return send(res, 400, { error: app + ': sha256 must be 64 hex characters' });
          o.sha256 = h;
        }
        if (i.apkUrl !== undefined) {
          const u = String(i.apkUrl).trim();
          if (u && !/^https?:\/\//.test(u)) return send(res, 400, { error: app + ': apkUrl must start with http(s)://' });
          o.apkUrl = u;
        }
        if (i.apkFile !== undefined) {
          const f = String(i.apkFile).trim();
          if (f && (!APK_RE.test(f) || !findApk(f))) return send(res, 400, { error: app + ': apk file not found on the relay: ' + f });
          o.apkFile = f;
        }
        if ((i.apkFile !== undefined || i.apkUrl !== undefined) && i.sha256 === undefined) o.sha256 = '';   // a new file must not inherit the old checksum
        cur[app] = o;
      }
      fs.writeFileSync(UPDATE_FILES[0] + '.tmp', JSON.stringify(cur, null, 2));
      fs.renameSync(UPDATE_FILES[0] + '.tmp', UPDATE_FILES[0]);
      return send(res, 200, { raw: cur, effective: updateInfo(req) });
    }
  }
  return send(res, 404, { error: 'not found' });
}


// ---------- v13: LIVE lane (real-time edit calls, in memory only) ----------
// The old way: every tap = a job (create, upload, submit, poll, download, ack: ~7 round trips, plus a 400 ms sleep inside the worker's poll).
// The live lane: ONE request from the phone that the relay holds open, handed to the Stitcher the instant it arrives (event-driven, no polling
// sleep) and answered by ONE reply. Pictures for smart-select are uploaded once per view (and the Stitcher starts embedding at once), so a tap
// is only a few hundred bytes. Nothing touches the disk, nothing is stored after the answer.
const LIVE_MAX_IN = 3 * 1024 * 1024, LIVE_MAX_OUT = 4 * 1024 * 1024, LIVE_PIC_TTL = 10 * 60000, LIVE_PER_MIN = 900;
const live = { queue: [], waiters: [], pend: new Map(), pics: new Map(), lastSeen: 0 };
const liveHits = new Map();
function liveLimited(ip) {
  const now = Date.now(); const arr = (liveHits.get(ip) || []).filter((t) => now - t < 60000); arr.push(now); liveHits.set(ip, arr);
  return arr.length > LIVE_PER_MIN;
}
function readBody(req, limit) {
  return new Promise((resolve, reject) => {
    let n = 0; const chunks = [];
    req.on('data', (c) => { n += c.length; if (n > limit) { reject(new Error('too large')); req.destroy(); } else chunks.push(c); });
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
  });
}
const liveKey = (k) => /^[A-Za-z0-9._|:-]{1,160}$/.test(k || '') ? k : null;
function liveGive(item) {
  while (live.waiters.length) { const w = live.waiters.shift(); if (w.dead) continue; clearTimeout(w.t); w.give(item); return; }
  live.queue.push(item);
}
function livePurge() {
  const now = Date.now();
  for (const [k, v] of live.pics) if (now - v.t > LIVE_PIC_TTL) live.pics.delete(k);
  live.queue = live.queue.filter((it) => !it.dead);
}
setInterval(livePurge, 30000).unref();
function liveHdrs(extra) {
  return { 'Access-Control-Allow-Origin': '*', 'Access-Control-Expose-Headers': '*', 'Cache-Control': 'no-store', 'X-Content-Type-Options': 'nosniff', ...extra };
}
// phone side
async function liveClientRoute(req, res, p, url) {
  if (!senderAuthed(req)) return send(res, 401, { error: 'bad sender key' });
  if (liveLimited(ipOf(req))) return send(res, 429, { error: 'slow down' });
  let m;
  if (req.method === 'PUT' && (m = p.match(/^\/api\/live\/pic\/(.+)$/))) {
    const key = liveKey(decodeURIComponent(m[1])); if (!key) return send(res, 400, { error: 'bad key' });
    const buf = await readBody(req, LIVE_MAX_IN);
    live.pics.set(key, { buf, t: Date.now() });
    while (live.pics.size > 16) live.pics.delete(live.pics.keys().next().value);
    if (url.searchParams.get('embed') !== '0') liveGive({ id: crypto.randomBytes(6).toString('hex'), meta: { type: 'embed', key }, body: buf, noreply: true, t: Date.now() });   // the Stitcher starts embedding NOW, before the first tap
    return send(res, 200, { ok: true, stitcherSeenSec: live.lastSeen ? Math.round((Date.now() - live.lastSeen) / 1000) : -1 });
  }
  if (req.method === 'POST' && p === '/api/live/rpc') {
    let meta; try { meta = JSON.parse(decodeURIComponent(String(req.headers['x-live-meta'] || '{}'))); } catch (_) { return send(res, 400, { error: 'bad meta' }); }
    if (!meta || !['select', 'fill'].includes(meta.type)) return send(res, 400, { error: 'bad type' });
    if (meta.key && !liveKey(meta.key)) return send(res, 400, { error: 'bad key' });
    const body = await readBody(req, LIVE_MAX_IN);
    if (!live.lastSeen || Date.now() - live.lastSeen > 70000) return send(res, 503, { error: 'the Stitcher is offline (no live lane connected)' });
    const timeout = Math.max(2, Math.min(60, parseInt(url.searchParams.get('timeout') || '25', 10) || 25)) * 1000;
    const item = { id: crypto.randomBytes(8).toString('hex'), meta, body, t: Date.now() };
    return await new Promise((resolve) => {
      let done = false;
      const finish = (code, buf, hdr) => { if (done) return; done = true; clearTimeout(tm); live.pend.delete(item.id); item.dead = true; res.writeHead(code, liveHdrs({ 'Content-Type': 'application/octet-stream', 'Content-Length': buf.length, ...hdr })); res.end(buf); resolve(); };
      const tm = setTimeout(() => finish(504, Buffer.from('the Stitcher did not answer in time'), {}), timeout);
      item.finish = finish; live.pend.set(item.id, item);
      req.on('close', () => { if (!done) { done = true; clearTimeout(tm); live.pend.delete(item.id); item.dead = true; resolve(); } });   // phone gave up: drop the work
      liveGive(item);
    });
  }
  return send(res, 404, { error: 'not found' });
}
// Stitcher side
async function liveWorkerRoute(req, res, p, url) {
  let m;
  if (req.method === 'GET' && p === '/api/stitcher/live/next') {
    touchWorker(url); live.lastSeen = Date.now();
    const waitMs = Math.max(0, Math.min(30, parseInt(url.searchParams.get('wait') || '0', 10) || 0)) * 1000;
    const out = (it) => { res.writeHead(200, liveHdrs({ 'Content-Type': 'application/octet-stream', 'Content-Length': it.body.length, 'x-live-id': it.id, 'x-live-meta': encodeURIComponent(JSON.stringify(it.meta)), 'x-live-noreply': it.noreply ? '1' : '0' })); res.end(it.body); };
    while (live.queue.length) { const it = live.queue.shift(); if (!it.dead) { return out(it); } }
    if (!waitMs) return send(res, 204, '');
    return await new Promise((resolve) => {
      const w = { dead: false, give: (it) => { w.dead = true; out(it); resolve(); } };
      w.t = setTimeout(() => { w.dead = true; live.lastSeen = Date.now(); res.writeHead(204, liveHdrs({})); res.end(); resolve(); }, waitMs);
      req.on('close', () => { w.dead = true; clearTimeout(w.t); resolve(); });
      live.waiters.push(w);
    });
  }
  if (req.method === 'GET' && (m = p.match(/^\/api\/stitcher\/live\/pic\/(.+)$/))) {
    const e = live.pics.get(decodeURIComponent(m[1])); if (!e) return send(res, 404, { error: 'picture expired' });
    res.writeHead(200, liveHdrs({ 'Content-Type': 'application/octet-stream', 'Content-Length': e.buf.length })); return res.end(e.buf);
  }
  if (req.method === 'POST' && (m = p.match(/^\/api\/stitcher\/live\/([a-f0-9]+)\/reply$/))) {
    const it = live.pend.get(m[1]); const buf = await readBody(req, LIVE_MAX_OUT);
    if (!it) return send(res, 404, { error: 'caller gone' });
    const ok = req.headers['x-live-ok'] === '1';
    it.finish(ok ? 200 : 502, buf, { 'x-live-ms': String(req.headers['x-live-ms'] || '') });
    return send(res, 200, { ok: true });
  }
  return send(res, 404, { error: 'not found' });
}

const server = http.createServer(async (req, res) => {
  try {
    const url = new URL(req.url, 'http://x');
    const p = url.pathname;
    if (req.method === 'OPTIONS') return send(res, 204, '');
    if (req.method === 'GET' && (p === '/' || p === '/index.html'))
      return send(res, 200, fs.readFileSync(path.join(__dirname, 'public', 'index.html'), 'utf8'));
    if (req.method === 'GET' && p === '/health')
      return send(res, 200, { ok: true, version: 9, needsKey: !!SENDER_KEY, storage: S3_ENABLED ? 's3' : 'local', avgJobSec: avgStitchSec() });

    let m;
    if (req.method === 'GET' && p === '/api/update') return send(res, 200, updateInfo(req));
    if (req.method === 'GET' && (m = p.match(/^\/apk\/([A-Za-z0-9._-]+\.apk)$/))) {
      const f = findApk(m[1]);
      return f ? streamFile(req, res, f, 'application/vnd.android.package-archive', m[1]) : send(res, 404, { error: 'not found' });
    }
    if (p === '/v' || p.startsWith('/v/') || p === '/api/shares' || p.startsWith('/api/shares/')) {
      const r = await shareRoute(req, res, p, url);
      if (r !== null) return r;
    }
    if (p.startsWith('/api/live/')) return await liveClientRoute(req, res, p, url);   // v13
    // ---------- sender side ----------
    if (req.method === 'POST' && p === '/api/jobs') {
      if (!senderAuthed(req)) return send(res, 401, { error: 'bad sender key' });
      if (!ACCEPT_JOBS) return send(res, 503, { error: 'the stitching service is paused by its owner, try later' });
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
      if (!stitcherAuthed(req)) {
        const k = ipOf(req); const now = Date.now();
        const arr = (authFails.get(k) || []).filter((t) => now - t < 60000); arr.push(now); authFails.set(k, arr);
        return send(res, arr.length > 15 ? 429 : 401, { error: arr.length > 15 ? 'too many bad tokens, wait a minute' : 'bad stitcher token' });
      }
      if (p.startsWith('/api/stitcher/admin/')) return await adminRoute(req, res, p, url);
      if (p.startsWith('/api/stitcher/live/')) return await liveWorkerRoute(req, res, p, url);   // v13
      if (req.method === 'GET' && p === '/api/stitcher/next') {
        const waitMs = Math.max(0, Math.min(30, parseInt(url.searchParams.get('wait') || '0', 10) || 0)) * 1000;
        const until = Date.now() + waitMs;
        let gone = false; req.on('close', () => { gone = true; });
        for (;;) {
          // v10: tiny interactive jobs (CROP_ERASE: a person is waiting with the editor open) jump ahead of long stitches.
          // A worker may ask for only those with ?only=CROP_ERASE (a PC/GPU worker does), the phone Stitcher asks for everything.
          // v11: ?only= takes any of STITCH, ENHANCE, REPAIR, CROP_ERASE (comma separated), so a laptop can say "everything" and a weak phone
          // "only crops". ?worker=&name=&kind= put the device on the workers list (GET /api/stitcher/workers).
          const only = String(url.searchParams.get('only') || '').toUpperCase().replace(/[^A-Z_,]/g, '').split(',').filter((t) => JOB_TYPES.includes(t));
          const isCrop = (j) => jobTypeOf(j) === 'CROP_ERASE' || jobTypeOf(j) === 'SAM_SELECT';      // interactive: a person is waiting
          const me = touchWorker(url);
          const q = [...jobs.values()].filter((j) => j.state === 'queued' && (!only.length || only.includes(jobTypeOf(j))))
            .sort((a, b) => (isCrop(b) - isCrop(a)) || (a.submittedAt - b.submittedAt));
          if (q.length) {
            const j = q[0]; j.state = 'processing'; j.startedAt = Date.now(); j.lastBeat = Date.now(); j.progress = 0; j.workerId = me ? me.id : null; save(j);
            if (me) me.current = { id: j.id, since: Date.now() };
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
      if (req.method === 'GET' && p === '/api/stitcher/workers') return send(res, 200, { workers: workerList() });
      if (req.method === 'GET' && p === '/api/stitcher/stats') {
        const c = { queued: 0, processing: 0, done: 0, failed: 0, uploading: 0 };
        for (const j of jobs.values()) c[j.state] = (c[j.state] || 0) + 1;
        return send(res, 200, { ...c, workersOnline: workerList().filter((w) => w.online).length, totalStitched, avgJobSec: avgStitchSec(), storage: S3_ENABLED ? 's3' : 'local', uptimeSec: Math.round(process.uptime()) });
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
        j.state = 'done'; j.progress = 100; j.doneAt = Date.now(); totalStitched++; workerFinished(j, true);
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
        j.state = 'done'; j.progress = 100; j.doneAt = Date.now(); totalStitched++; workerFinished(j, true);
        if (j.startedAt) recordDuration(j.doneAt - j.startedAt);
        save(j); saveStats();
        fs.rm(path.join(dir(j.id), 'in'), { recursive: true, force: true }, () => {});
        return send(res, 200, { ok: true });
      }
      if ((m = p.match(/^\/api\/stitcher\/jobs\/([a-f0-9]+)\/fail$/)) && req.method === 'POST') {
        const j = jobs.get(m[1]); if (!j) return send(res, 404, { error: 'no such job' });
        const b = await readJson(req);
        j.state = 'failed'; j.error = String(b.error || 'stitch failed').slice(0, 300); workerFinished(j, false); save(j);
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
    if (j.state === 'processing' && now - j.lastBeat > LEASE_MIN * 60000) { workerFinished(j, false); j.state = 'queued'; save(j); }
    const age = now - (j.doneAt || j.createdAt);
    if (j.state === 'uploading' && now - j.createdAt > UPLOAD_STALE_MIN * 60000) { jobs.delete(j.id); s3CleanupJob(j); fs.rm(dir(j.id), { recursive: true, force: true }, () => {}); continue; }
    if (j.downloadedAt && now - j.downloadedAt > KEEP_AFTER_DOWNLOAD_MIN * 60000) { jobs.delete(j.id); s3CleanupJob(j); fs.rm(dir(j.id), { recursive: true, force: true }, () => {}); continue; }
    if (age > TTL_HOURS * 3600000) { jobs.delete(j.id); s3CleanupJob(j); fs.rm(dir(j.id), { recursive: true, force: true }, () => {}); }
  }
  sweepShares(now);
  for (const [ip, arr] of hits) if (!arr.some((t) => now - t < 60000)) hits.delete(ip);
  for (const [ip, arr] of authFails) if (!arr.some((t) => now - t < 60000)) authFails.delete(ip);
}, 30000).unref();

loadStats();
loadConfig();
loadJobs();
loadShares();
server.requestTimeout = 30 * 60 * 1000;   // v9: default is 300 s, which cut off slow mobile uploads of big APKs
server.headersTimeout = 65 * 1000;
if (require.main === module) server.listen(PORT, () => console.log(`Orbit360 Relay v11 on :${PORT} (${S3_ENABLED ? 'S3/R2/B2' : 'local'} storage)`));
module.exports = server;
