package net.mkg20001.libp2p_rtc

import android.content.Context
import android.content.Intent
import java.io.File
import java.io.IOException
import java.security.SecureRandom
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import org.json.JSONObject

/**
 * The node as both processes see it: the app's (UI, [ControlService], [BootReceiver]) and the
 * node's own (`:node`, [NodeService]). State they share lives in files, which both read fresh;
 * SharedPreferences cache per process.
 */
object Node {
    /** rtc-node's default `ws-listen`: client protocol, admin API and dashboard. */
    const val BASE = "http://127.0.0.1:7700"

    val http = OkHttpClient()

    fun dir(context: Context): File = context.noBackupFilesDir
    fun stateDir(context: Context) = File(dir(context), "state")
    fun logFile(context: Context) = File(dir(context), "node.log")

    /** Whether the user (or an app they allowed) wants the node running; survives reboots. */
    fun wanted(context: Context) = File(dir(context), "wanted").exists()

    fun setWanted(context: Context, on: Boolean) {
        val file = File(dir(context), "wanted")
        if (on) file.createNewFile() else file.delete()
        File(dir(context), "configured").createNewFile()
    }

    /** False until the user (or an app) first starts or stops the node. */
    fun configured(context: Context) = File(dir(context), "configured").exists()

    /** What [NodeService] is doing: `stopped`, `downloading`, `starting`, `running`, `error: …`. */
    fun status(context: Context): String =
        File(dir(context), "status").takeIf { it.exists() }?.readText() ?: "stopped"

    fun setStatus(context: Context, status: String) {
        val tmp = File(dir(context), "status.tmp")
        tmp.writeText(status)
        tmp.renameTo(File(dir(context), "status"))
    }

    /**
     * The node's admin token: without one, any app on the device could use the admin API over
     * loopback, around [ControlService]'s consent.
     */
    @Synchronized
    fun adminToken(context: Context): String {
        val file = File(dir(context), "admin-token")
        if (!file.exists()) {
            val bytes = ByteArray(32).also { SecureRandom().nextBytes(it) }
            val tmp = File(dir(context), "admin-token.tmp")
            tmp.writeText(bytes.joinToString("") { "%02x".format(it) })
            tmp.renameTo(file)
        }
        return file.readText()
    }

    fun dashboardUrl(context: Context) = "$BASE/?token=${adminToken(context)}"

    /** `GET /admin`; throws if the node doesn't answer. */
    fun admin(context: Context): JSONObject {
        val request = Request.Builder().url("$BASE/admin").header("Authorization", "Bearer ${adminToken(context)}").build()
        http.newCall(request).execute().use { response ->
            if (!response.isSuccessful) throw IOException("GET /admin: ${response.code}")
            return JSONObject(response.body.string())
        }
    }

    /** `PATCH /admin/config`: saves the settings, and the node restarts with them. */
    fun patchConfig(context: Context, settings: JSONObject) {
        val request = Request.Builder()
            .url("$BASE/admin/config")
            .header("Authorization", "Bearer ${adminToken(context)}")
            .patch(settings.toString().toRequestBody("application/json".toMediaType()))
            .build()
        http.newCall(request).execute().use { response ->
            if (!response.isSuccessful) throw IOException("PATCH /admin/config: ${response.code} ${response.body.string()}")
        }
    }

    /** Throws ForegroundServiceStartNotAllowedException when Android won't let us start it now. */
    fun start(context: Context) {
        setWanted(context, true)
        context.startForegroundService(Intent(context, NodeService::class.java))
    }

    fun stop(context: Context) {
        setWanted(context, false)
        if (status(context) != "stopped") {
            context.startForegroundService(Intent(context, NodeService::class.java).setAction(NodeService.ACTION_STOP))
        }
    }
}
