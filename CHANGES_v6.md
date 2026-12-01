# Relay v6: update server for "Check for update"

- `GET /api/update` returns `{client:{versionCode,versionName,apkUrl,sha256,notes}, stitcher:{...}}`. Both apps call it.
- `GET /apk/<file>.apk` serves APKs you put in `DATA_DIR/apk` (or `public/apk`), with HTTP Range so downloads resume.
- `/health` and every job endpoint are unchanged, so Client v15 and Stitcher v12 still work.

## Publishing a new version
1. Build and sign the APK (same keystore every time).
2. Either upload it somewhere public (for example a GitHub release asset) and put the link in `apkUrl`, **or** copy it into `DATA_DIR/apk/` and set `"apkFile": "Orbit360-Client-16.apk"` (the relay builds the link and the SHA-256 for you).
3. Edit `DATA_DIR/updates.json` (persists across redeploys; if absent, `public/updates.json` baked into the image is used) and raise `versionCode` (must match the APK's `versionCode`):

```json
{
  "client":   { "versionCode": 16, "versionName": "16.0", "apkFile": "Orbit360-Client-16.apk", "notes": "What is new" },
  "stitcher": { "versionCode": 5,  "versionName": "2.3",  "apkUrl": "https://github.com/you/repo/releases/download/v13/Orbit360-Stitcher.apk" }
}
```
Phones see the update within 12 h or immediately via Menu > Check for update. Leave `apkUrl`/`apkFile` empty to announce nothing.
