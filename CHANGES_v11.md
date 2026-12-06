# Relay v11
- Worker registry: GET /api/stitcher/next?worker=&name=&kind=&only= ; GET /api/stitcher/workers ; overview and stats include workers
- ?only= now takes any of STITCH, ENHANCE, REPAIR, CROP_ERASE (comma list); each job goes to exactly one worker, N workers = N jobs at once
- Tests: node test.js (new: 3 workers share the queue, filters, list, sanitising)
