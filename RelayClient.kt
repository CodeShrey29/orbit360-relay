package com.orbit360.relay

// Drop this file into BOTH apps (any package; adjust the line above).
// Uses only java.net + org.json (both ship with Android). Call from a background thread / coroutine (Dispatchers.IO).
// Needs <uses-permission android:name="android.permission.INTERNET"/> in the manifest.

import org.json.JSONArray
import org.json.JSONObject
import java.io.File
import java.io.FileOutputStream
import java.net.HttpURLConnection
import java.net.URL
import java.net.URLEncoder

private fun http(base: String, path: String, method: String, headers: Map<String, String>): HttpURLConnection {
    val c = URL(base.trimEnd('/') + path).openConnection() as HttpURLConnection
    c.requestMethod = method
    c.connectTimeout = 20_000
    c.readTimeout = 60_000
    headers.forEach { (k, v) -> c.setRequestProperty(k, v) }
    return c
}

private fun HttpURLConnection.body(): String =
    (if (responseCode in 200..299) inputStream else errorStream)?.bufferedReader()?.use { it.readText() } ?: ""

private fun HttpURLConnection.check(): String {
    val b = body()
    if (responseCode !in 200..299) {
        val msg = try { JSONObject(b).optString("error", b) } catch (_: Exception) { b }
        throw RuntimeException("HTTP $responseCode: $msg")
    }
    return b
}

private fun HttpURLConnection.putFile(f: File) {
    doOutput = true
    setFixedLengthStreamingMode(f.length())
    outputStream.use { out -> f.inputStream().use { it.copyTo(out, 64 * 1024) } }
}

data class RelayJob(val id: String, val secret: String)
data class RelayStatus(val state: String, val progress: Int, val queuePosition: Int, val error: String?)

/** Used by the Client app (or any sender). */
class RelaySender(private val baseUrl: String, private val senderKey: String? = null) {

    private fun keyHdr(): Map<String, String> = senderKey?.let { mapOf("x-sender-key" to it) } ?: emptyMap()

    fun createJob(label: String = "", options: JSONObject = JSONObject()): RelayJob {
        val c = http(baseUrl, "/api/jobs", "POST", keyHdr() + ("Content-Type" to "application/json"))
        c.doOutput = true
        c.outputStream.use { it.write(JSONObject().put("label", label).put("options", options).toString().toByteArray()) }
        val j = JSONObject(c.check())
        return RelayJob(j.getString("id"), j.getString("secret"))
    }

    /** Uploads files in the given order (names are prefixed with the index so order is preserved). */
    fun upload(job: RelayJob, files: List<File>, onProgress: (done: Int, total: Int) -> Unit = { _, _ -> }) {
        files.forEachIndexed { i, f ->
            val safe = f.name.replace(Regex("[^A-Za-z0-9._-]"), "_").take(60)
            val name = URLEncoder.encode("%03d_%s".format(i, safe), "UTF-8")
            val c = http(baseUrl, "/api/jobs/${job.id}/files/$name", "PUT",
                mapOf("x-job-secret" to job.secret, "Content-Type" to "application/octet-stream"))
            c.putFile(f)
            c.check()
            onProgress(i + 1, files.size)
        }
    }

    fun submit(job: RelayJob) {
        val c = http(baseUrl, "/api/jobs/${job.id}/submit", "POST", mapOf("x-job-secret" to job.secret))
        c.check()
    }

    fun status(job: RelayJob): RelayStatus {
        val c = http(baseUrl, "/api/jobs/${job.id}", "GET", mapOf("x-job-secret" to job.secret))
        val j = JSONObject(c.check())
        return RelayStatus(j.getString("state"), j.optInt("progress"), j.optInt("queuePosition"),
            if (j.isNull("error")) null else j.optString("error"))
    }

    /**
     * Polls until done/failed and returns the downloaded panorama JPEG.
     * Tolerates short network drops (up to maxErrors polls in a row) and gives up after maxWaitMs.
     */
    fun waitAndDownload(job: RelayJob, dest: File, pollMs: Long = 3000,
                        maxWaitMs: Long = 6L * 3600_000L, maxErrors: Int = 40,
                        onStatus: (RelayStatus) -> Unit = {}): File {
        val start = System.currentTimeMillis()
        var errors = 0
        while (true) {
            if (System.currentTimeMillis() - start > maxWaitMs) throw RuntimeException("Timed out waiting for the stitcher")
            try {
                val s = status(job)
                errors = 0
                onStatus(s)
                if (s.state == "failed") throw RelayJobFailed(s.error ?: "stitching failed")
                if (s.state == "done") break
            } catch (e: RelayJobFailed) {
                throw e
            } catch (e: Exception) {
                if (e.message?.contains("HTTP 404") == true) throw RelayJobFailed("Job no longer exists on the relay")
                if (++errors > maxErrors) throw e
            }
            Thread.sleep(pollMs)
        }
        val c = http(baseUrl, "/api/jobs/${job.id}/result", "GET", mapOf("x-job-secret" to job.secret))
        c.readTimeout = 300_000
        if (c.responseCode !in 200..299) c.check()
        c.inputStream.use { i -> FileOutputStream(dest).use { o -> i.copyTo(o, 64 * 1024) } }
        return dest
    }
}

/** Thrown when the relay reports the job failed or vanished (do not retry). */
class RelayJobFailed(msg: String) : RuntimeException(msg)

/**
 * Used by the Stitcher app. Call [runOnce] in a loop (e.g. every 5 s while the "Serve remote jobs" switch is on).
 * [stitch] is YOUR existing stitching entry point: given the input photos (sorted by name) return the
 * finished panorama JPEG. Report progress with the callback (0..100).
 */
class RelayWorker(private val baseUrl: String, private val token: String) {

    private val auth get() = mapOf("Authorization" to "Bearer $token")

    /** @return true if a job was processed, false if the queue was empty. */
    fun runOnce(
        workDir: File,
        stitch: (inputs: List<File>, options: JSONObject, progress: (Int) -> Unit) -> File,
    ): Boolean {
        val c = http(baseUrl, "/api/stitcher/next", "GET", auth)
        if (c.responseCode == 204) return false
        val job = JSONObject(c.check())
        val id = job.getString("id")
        val names: JSONArray = job.getJSONArray("files")
        val dir = File(workDir, "relay_$id").apply { mkdirs() }
        try {
            val inputs = (0 until names.length()).map { names.getString(it) }.sorted().map { n ->
                val f = File(dir, n)
                val d = http(baseUrl, "/api/stitcher/jobs/$id/files/${URLEncoder.encode(n, "UTF-8")}", "GET", auth)
                d.readTimeout = 120_000
                if (d.responseCode !in 200..299) d.check()
                d.inputStream.use { i -> FileOutputStream(f).use { o -> i.copyTo(o, 64 * 1024) } }
                f
            }
            var last = -1
            val result = stitch(inputs, job.optJSONObject("options") ?: JSONObject()) { pct ->
                if (pct != last) {
                    last = pct
                    try {
                        val p = http(baseUrl, "/api/stitcher/jobs/$id/progress", "POST", auth + ("Content-Type" to "application/json"))
                        p.doOutput = true
                        p.outputStream.use { it.write("""{"pct":$pct}""".toByteArray()) }
                        p.check()
                    } catch (_: Exception) { /* progress is best effort */ }
                }
            }
            val up = http(baseUrl, "/api/stitcher/jobs/$id/result", "PUT", auth + ("Content-Type" to "image/jpeg"))
            up.readTimeout = 300_000
            up.putFile(result)
            up.check()
        } catch (e: Exception) {
            try {
                val f = http(baseUrl, "/api/stitcher/jobs/$id/fail", "POST", auth + ("Content-Type" to "application/json"))
                f.doOutput = true
                f.outputStream.use { it.write(JSONObject().put("error", e.message ?: "error").toString().toByteArray()) }
                f.check()
            } catch (_: Exception) { }
        } finally {
            dir.deleteRecursively()
        }
        return true
    }
}
