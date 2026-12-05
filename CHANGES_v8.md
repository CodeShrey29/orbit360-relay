# Relay v8: timed 360° share links
Use with **Client v23**. Stitcher v22-v24 and older clients keep working unchanged. `node test.js` passes (all v4-v7 checks plus the new v8 ones).

## What it does
The Client app asks for a link, uploads ONE web-sized picture, and anyone with the link can look around in a normal phone or desktop browser until the time is up. Then the picture is deleted from the relay.

`https://<your-relay>/v/<id>`  (the id is 96 random bits, it cannot be guessed)

Lifetimes the relay accepts (anything else gets HTTP 400, nothing is ever kept longer than 24 h):
5 min, 10 min, 30 min, 1 h, 3 h, 6 h, 8 h, 12 h, 24 h. The clock starts when the upload finishes, not when the link is created.

## Viewer page (`public/viewer.html`, no libraries, no external requests)
- Drag to look, pinch / scroll / double-tap to zoom, auto-rotate, full screen, phone-motion (gyro) button on phones.
- Live countdown (uses the relay's clock, so a wrong phone clock does not matter). Turns red in the last minute; at zero the picture is dropped from the page and an "expired" message is shown.
- WebGL2 with mipmaps (no shimmer, no seam line at the wrap), WebGL1 fallback, and a plain sideways-scrolling picture if the browser has no WebGL at all.
- Partial panoramas: the Client sends the covered angle, the viewer shows dark outside it.
- Privacy headers: `noindex`, `no-store`, `Referrer-Policy: no-referrer`, a strict Content-Security-Policy (the page can only talk to this relay), image served inline (not as a download).

## API (sender side, same `x-sender-key` as jobs if you set SENDER_KEY)
| Call | What |
|---|---|
| `POST /api/shares` `{ttlMin, hfov?, vfov?, title?}` | create; returns `{id, secret, url}`. Link is dead until the picture is in |
| `PUT /api/shares/:id/image` (`x-share-secret`, optional `x-content-sha256`) | upload JPEG / PNG / WebP (checked by its first bytes, max `MAX_SHARE_MB`); starts the clock |
| `GET /api/shares/:id` (`x-share-secret`) | status: seconds left, views |
| `DELETE /api/shares/:id` (`x-share-secret`) | stop sharing now; the picture is deleted before the call returns |
| `GET /v/:id`, `GET /v/:id/image` | public viewer and its picture (Range supported) |

Expired, stopped and never-existed links all give the same 404 "expired" page.

## Limits and privacy
- `MAX_SHARES` (default 40 live links) and `MAX_SHARE_MB` (default 60 per picture) in env, also changeable at runtime in the owner config. The Client sends a web copy (max 8192 px wide, normally 3-8 MB), so 40 links is roughly 100-300 MB of disk.
- Pausing intake in the Owner Dashboard (`acceptJobs` off) also pauses new share links. Purge scope `shares` (or `all`) deletes every live link. Owner overview now has `shares: {live, bytes}`.
- No IPs, no logs. The only counter is "views" per link, kept with the link and deleted with it.
- A restart of the relay keeps live links if `DATA_DIR` is on a persistent disk, otherwise they are gone (on Render free plan `/tmp/data` is wiped on restart, which is fine for privacy).
- Every view downloads the picture once (3-8 MB). Watch your hosting bandwidth if you share links widely.

## Not tested
The viewer page was syntax-checked and its server side is covered by `node test.js`, but it was NOT opened in a real browser here (no browser in my sandbox). Please open one link on your phone and tell me what you see.
