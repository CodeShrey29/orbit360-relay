# Relay v9: upload/update reliability
Use with Client v25 + Stitcher v25 (v8 clients/stitchers keep working). `node test.js` passes.
- **Upload timeout**: Node's default 300 s request limit cut off slow phone uploads of big APKs/panoramas; now 30 min.
- **Owner overview** carries `dataStore: { dir, persistent }`. `persistent:false` (no mounted disk) makes the Owner Dashboard show a warning, because on such a relay uploaded APKs and `updates.json` are wiped at every restart and phones silently see "no update".
- `public/updates.json` baked into the image now lists the current versions (still announces nothing until an APK is published).
- Free-plan trick: put the APK into `public/apk/` BEFORE building the image and set `apkFile` in `public/updates.json`: it then survives restarts.
