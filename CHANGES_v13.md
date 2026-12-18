# Relay v13: LIVE lane (real-time edits)
Use with Client v42 and Stitcher v35. Old Client / Stitcher keep working (job path unchanged).
- New: /api/live/pic/:key (PUT, phone uploads the view picture once; the Stitcher is told to embed it at once), /api/live/rpc (POST, ONE held-open request per tap / fill, answered on the same request), /api/stitcher/live/next (long-poll, woken the instant something arrives: event driven, the job queue's 400 ms sleep is not involved), /api/stitcher/live/pic/:key, /api/stitcher/live/:id/reply.
- In memory only: nothing on disk, pictures forgotten after 10 min, at most 16 kept. Own rate limit (900 / min / IP), the job limit (30 / min) does not apply to taps.
- If the Stitcher's live lane has not been seen for 70 s the call fails at once with 503 (the phone then shows "Stitcher offline" instead of waiting).
- `node test_v13_live.js`: wake-up under 150 ms, round trip under 300 ms on loopback, errors reach the phone, timeouts, bad keys. `node test.js` and `node test_v30_lanes.js` still pass.
- Render tip: a sleeping instance takes 30-60 s to wake; render.yaml already uses plan "starter" (always on). Pick the region closest to you (Singapore for India): every tap crosses the relay twice.
