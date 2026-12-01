# Relay v7: owner admin API

Use with **Stitcher v14** (the Owner Dashboard). Client v16 and Stitcher v13 keep working unchanged. Self-tested with `node test.js` (all checks pass).

All endpoints live under `/api/stitcher/admin/` and need the same `Authorization: Bearer <STITCHER_TOKEN>` as the stitcher. Job secrets are never returned. More than 15 wrong tokens per minute from one sender get HTTP 429.

| Endpoint | What it does |
|---|---|
| `GET overview` | counts, totals, avg stitch time, uptime, memory, disk use, newest 100 jobs (state, progress, ages, heartbeat, errors), settings, APK library, published updates |
| `GET/POST config` | change at runtime: `acceptJobs`, `senderKey`, `maxQueue`, `maxFileMB`, `maxFiles`, `ratePerMin`, `ttlHours`, `keepAfterDownloadMin`, `leaseMin` (clamped to safe ranges, saved to `DATA_DIR/config.json`, env vars stay the defaults) |
| `POST jobs/:id/cancel` · `POST jobs/:id/requeue` | remove a job, or put a failed/stuck job back in the queue (only while its photos still exist) |
| `POST purge` `{scope}` | `failed`, `done`, `stuck`, `uploading`, `queued`, `all` |
| `PUT apk/:name.apk` · `DELETE apk/:name.apk` · `GET apks` | upload an APK (optional `x-content-sha256`, a mismatch is rejected with 422, max 600 MB), delete one, list them |
| `GET/POST updates` | read or change `updates.json` (validated: version code, name, notes, `apkFile` must exist, `apkUrl` must be http(s), sha256 64 hex). A new file never inherits the old checksum |

- **Pause intake**: with `acceptJobs` off, new sweeps get HTTP 503 "paused". Apps treat it like "queue full" and retry later. Jobs already queued continue.
- `/health` is unchanged (still minimal and public).
- Settings changed here survive restarts only if `DATA_DIR` is on a persistent disk (same as updates.json and uploaded APKs).
- Deploy: push the folder and redeploy on Render. No new env vars, no new dependencies.
