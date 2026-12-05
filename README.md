# Orbit360 Relay v9 (CHANGES_v9.md: upload timeout + storage warning; CHANGES_v8.md: timed 360 share links; CHANGES_v7.md: owner admin API; CHANGES_v6.md: update server)

    Client app / browser --HTTPS--> RELAY (Render) <--HTTPS long-poll-- your Stitcher phone (24/7)

Your Stitcher phone never needs an open port; it connects outbound to the relay. Anyone in the world can send.

## Deploy on Render
1. Push this folder to a GitHub repo.
2. Render > New > Blueprint > select the repo (uses `render.yaml`). Or New > Web Service > Docker.
3. After deploy, open the service > Environment and copy `STITCHER_TOKEN` (auto-generated).
4. Optional: set `SENDER_KEY` to restrict who can send. Leave unset for a public service.
5. Your URL looks like `https://orbit360-relay.onrender.com`. Test: open it in a browser.

Render notes: a persistent disk needs a paid instance. On the free plan remove the `disk` block and set `DATA_DIR=/tmp/data`;
jobs in flight are lost on restart, and the service sleeps when idle (your Stitcher's long-poll keeps it awake while it's connected).

## Connect the apps
- Stitcher app > side menu > RELAY SETTINGS: tick "Accept jobs", enter the Render URL + `STITCHER_TOKEN`.
- Client app: set the URL once in `client/app/src/main/res/values/strings.xml` (`default_relay_url`) before building, so users need nothing.

## Privacy
No request logging, no IPs on disk (rate limiting uses salted hashes in RAM, reset on every restart), no labels or user IDs.
Shared 360 links: one web-sized picture per link, deleted when the chosen time (5 min..24 h) ends or the sender stops it.
Photos are deleted when the panorama is uploaded; the panorama is deleted `KEEP_AFTER_DOWNLOAD_MIN` (10) minutes after download;
everything expires after `TTL_HOURS` (12). Job IDs and secrets are random. Note: Render itself keeps its own platform logs.

## Settings (env)
STITCHER_TOKEN (required), SENDER_KEY, MAX_FILE_MB=300, MAX_FILES=400, MAX_QUEUE=50, TTL_HOURS=12, LEASE_MIN=10,
RATE_PER_MIN=30, KEEP_AFTER_DOWNLOAD_MIN=10, UPLOAD_STALE_MIN=90.

## API additions in v2
`GET /api/stitcher/next?wait=25` long-poll · `DELETE /api/jobs/:id` cancel · `GET /api/stitcher/stats` (token) · `/health` is minimal.
Run `node test.js` to self-test.

## v4 (lossless delivery)
- Sender uploads may carry `x-content-sha256`; a mismatch is rejected with HTTP 422.
- The relay stores the panorama's size + SHA-256 and returns them as `resultBytes` / `resultSha256` in job status.
- `GET /api/jobs/:id/result` supports HTTP `Range` (resume).
- Clients that send `x-client-acks: 1` get the result kept until they call `POST /api/jobs/:id/ack` (then it is deleted after KEEP_AFTER_DOWNLOAD_MIN). Older clients: timer starts when a download completes.

## v5
- Default per-frame upload limit raised from 40 MB to 300 MB (`MAX_FILE_MB`), so full-sensor (up to ~50 MP) q100 shots are accepted. A shot over the limit would otherwise be rejected with HTTP 413.
- Nothing else changed. The relay never resizes or re-encodes frames or the finished panorama.
- Large sweeps can be several GB: use a Render plan with enough disk and set `DATA_DIR` to a persistent disk.

## v6
Adds `GET /api/update` and `GET /apk/<file>` so the Client and Stitcher apps can check for and download updates. See CHANGES_v6.md.

## v7
Owner admin API for the Stitcher app's Owner Dashboard: live overview, job cancel/requeue/purge, runtime settings (pause intake, sender key, limits), APK upload and one-tap update publishing. See CHANGES_v7.md.

## v8
Timed 360° share links: `https://<relay>/v/<id>` opens a browser viewer for 5 min to 24 h, then the picture is deleted. New env: `MAX_SHARES=40`, `MAX_SHARE_MB=60`. See CHANGES_v8.md.
