package net.mkg20001.libp2p_rtc

import android.content.Context
import android.os.Build
import java.io.File
import java.io.IOException
import java.security.DigestInputStream
import java.security.MessageDigest
import java.util.zip.GZIPInputStream
import okhttp3.Request

private const val RELEASE = "https://github.com/free-network/libp2p-rtc/releases/download/nightly"

/** The sum `SHA256SUMS` (sha256sum's format) lists for `asset`, or null. */
fun expectedSum(sums: String, asset: String): String? =
    sums.lineSequence()
        .map { it.trim().split(Regex("\\s+\\*?"), limit = 2) }
        .firstOrNull { it.size == 2 && it[1] == asset }
        ?.get(0)?.lowercase()

/**
 * rtc-node as a library, from the rolling `nightly` release, like the CLI's self-update
 * (src/bin/rtc-node/update.rs): the release's `SHA256SUMS` names the build, and a new one runs on
 * trial. If it dies within [TRIAL_MS] of starting twice, the previous library comes back and that
 * release is skipped. Trust rests on GitHub and TLS; there's no signature.
 */
class Updater(private val context: Context) {
    private val dir = File(Node.dir(context), "lib").apply { mkdirs() }
    val lib = File(dir, "librtc_node.so")
    private val prev = File(dir, "librtc_node.so.prev")
    private val sum = File(dir, "sum")
    private val prevSum = File(dir, "sum.prev")
    private val skip = File(dir, "skip")
    /** The new library's sum, then a `started` line per start until it passes. */
    private val trial = File(dir, "trial")

    val asset: String = when (Build.SUPPORTED_ABIS.firstOrNull { it == "arm64-v8a" || it == "x86_64" }) {
        "arm64-v8a" -> "rtc-node-android-aarch64.so.gz"
        "x86_64" -> "rtc-node-android-x86_64.so.gz"
        else -> throw IOException("no rtc-node build for ${Build.SUPPORTED_ABIS.joinToString()}")
    }

    private fun get(name: String) =
        Node.http.newCall(Request.Builder().url("$RELEASE/$name").build()).execute().also {
            if (!it.isSuccessful) {
                it.close()
                throw IOException("$name: HTTP ${it.code}")
            }
        }

    fun latestSum(): String {
        val sums = get("SHA256SUMS").use { it.body.string() }
        return expectedSum(sums, asset) ?: throw IOException("$asset isn't in SHA256SUMS")
    }

    /** Downloads the library with `want` as its sum, unpacked, to a staging file. */
    fun download(want: String): File {
        val staged = File(dir, "librtc_node.so.new")
        val digest = MessageDigest.getInstance("SHA-256")
        get(asset).use { response ->
            GZIPInputStream(DigestInputStream(response.body.byteStream(), digest)).use { input ->
                staged.outputStream().use { input.copyTo(it) }
            }
        }
        val got = digest.digest().joinToString("") { "%02x".format(it) }
        if (got != want) {
            staged.delete()
            throw IOException("$asset doesn't match SHA256SUMS (release being replaced?)")
        }
        return staged
    }

    /** The first library: no trial, there's nothing to go back to. */
    fun ensure(onDownload: () -> Unit) {
        if (lib.exists()) return
        onDownload()
        val want = latestSum()
        install(download(want), want, onTrial = false)
    }

    /** A newer library than the installed one, staged; null if there's none (or it's skipped). */
    fun stageUpdate(): Pair<File, String>? {
        val want = latestSum()
        if (want == sum.takeIf { it.exists() }?.readText() || want == skip.takeIf { it.exists() }?.readText()) return null
        return download(want) to want
    }

    /** Swaps `staged` in. Only between runs: the running process has the old one loaded. */
    fun install(staged: File, want: String, onTrial: Boolean = true) {
        if (onTrial && lib.exists()) {
            prev.delete()
            lib.renameTo(prev)
            sum.renameTo(prevSum)
            trial.writeText("$want\n")
        }
        // Android 14+ loads code only from files the app can't write.
        staged.setReadOnly()
        if (!staged.renameTo(lib)) throw IOException("couldn't install $lib")
        sum.writeText(want)
    }

    /**
     * Call before loading the library: rolls back a new one that didn't survive its trial, and
     * says so.
     */
    fun beginRun(): String? {
        if (!trial.exists()) return null
        val lines = trial.readLines()
        if ("started" !in lines) {
            trial.appendText("started\n")
            return null
        }
        // Started before and never passed or stopped cleanly: it crashed or was killed.
        lib.delete()
        prev.renameTo(lib)
        prevSum.renameTo(sum)
        skip.writeText(lines.first())
        trial.delete()
        return "the new rtc-node (${lines.first()}) died on trial: rolled back to the previous one, skipping that release"
    }

    /** The library ran [TRIAL_MS]: keep it. */
    fun passTrial() {
        if (trial.delete()) {
            prev.delete()
            prevSum.delete()
        }
    }

    /** A clean stop doesn't count against the trial. */
    fun pauseTrial() {
        if (trial.exists()) trial.writeText(trial.readLines().first() + "\n")
    }

    companion object {
        const val TRIAL_MS = 10 * 60 * 1000L
        const val CHECK_EVERY_MS = 60 * 60 * 1000L
        /** A staged update waits for open channels to close, but restarts after this regardless. */
        const val RESTART_WITHIN_MS = 24 * 60 * 60 * 1000L
    }
}
