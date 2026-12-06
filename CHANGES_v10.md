# Relay v10
- Jobs with `options.type = CROP_ERASE` (a small crop + mask from the phone's Magic Eraser) are served before any queued stitch.
- `GET /api/stitcher/next?only=CROP_ERASE` lets a worker take only those (the GPU/PC worker does this, so it never competes with stitching).
- Tests added (node test.js): priority order and the `only` filter. All previous tests still pass.
