package net.mkg20001.libp2p_rtc

import android.app.Activity
import android.app.AlertDialog
import android.app.Service
import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import android.os.Bundle
import android.os.Handler
import android.os.IBinder
import android.os.Looper
import android.os.Message
import android.os.Messenger
import android.util.Log
import androidx.core.content.edit
import java.security.MessageDigest

/**
 * Other apps' access to start and stop the node. An app needs
 * `net.mkg20001.libp2p_rtc.permission.CONTROL_NODE` in its manifest, and the user's yes for it here
 * ([RequestAccessActivity]); then it sends [ControlService] messages. See android/README.md.
 */
object Control {
    const val ACTION_CONTROL = "net.mkg20001.libp2p_rtc.action.CONTROL"
    const val ACTION_REQUEST = "net.mkg20001.libp2p_rtc.action.REQUEST_CONTROL"

    const val MSG_START = 1
    const val MSG_STOP = 2
    const val MSG_STATUS = 3

    /** In the reply's `arg1`; `arg2` is 1 while the node runs, `data` has `status`. */
    const val RESULT_OK = 0
    const val RESULT_NOT_GRANTED = 1
    const val RESULT_FAILED = 2
}

/**
 * Apps the user allowed, by package name and signing certificates: an app installed later under
 * the same name by someone else isn't allowed.
 */
object Grants {
    private fun prefs(context: Context) = context.getSharedPreferences("grants", Context.MODE_PRIVATE)

    fun signers(context: Context, pkg: String): String? = try {
        val info = context.packageManager.getPackageInfo(pkg, PackageManager.GET_SIGNING_CERTIFICATES)
        info.signingInfo?.apkContentsSigners
            ?.map { MessageDigest.getInstance("SHA-256").digest(it.toByteArray()).joinToString("") { b -> "%02x".format(b) } }
            ?.sorted()?.joinToString(",")
    } catch (_: PackageManager.NameNotFoundException) {
        null
    }

    fun grant(context: Context, pkg: String) {
        val signers = signers(context, pkg) ?: return
        prefs(context).edit { putString(pkg, signers) }
    }

    fun revoke(context: Context, pkg: String) = prefs(context).edit { remove(pkg) }

    fun granted(context: Context): List<String> = prefs(context).all.keys.sorted()

    fun allowed(context: Context, pkg: String): Boolean =
        prefs(context).getString(pkg, null)?.let { it == signers(context, pkg) } == true

    fun allowedUid(context: Context, uid: Int): Boolean =
        context.packageManager.getPackagesForUid(uid)?.any { allowed(context, it) } == true

    fun label(context: Context, pkg: String): String = try {
        context.packageManager.getApplicationLabel(context.packageManager.getApplicationInfo(pkg, 0)).toString()
    } catch (_: PackageManager.NameNotFoundException) {
        pkg
    }
}

/** Start, stop and status for allowed apps, over a Messenger: it tells us who sent each message. */
class ControlService : Service() {
    private val messenger = Messenger(Handler(Looper.getMainLooper()) { msg ->
        handle(msg)
        true
    })

    override fun onBind(intent: Intent?): IBinder = messenger.binder

    private fun handle(msg: Message) {
        val reply = Message.obtain(null, msg.what)
        reply.arg1 = if (!Grants.allowedUid(this, msg.sendingUid)) {
            Control.RESULT_NOT_GRANTED
        } else try {
            when (msg.what) {
                Control.MSG_START -> Node.start(this)
                Control.MSG_STOP -> Node.stop(this)
            }
            Control.RESULT_OK
        } catch (e: IllegalStateException) {
            // Without the battery-optimization exemption Android may refuse while we're in the background.
            Log.w("rtc-node", "uid ${msg.sendingUid}: $e")
            Control.RESULT_FAILED
        }
        val status = Node.status(this)
        reply.arg2 = if (status == "running") 1 else 0
        reply.data = Bundle().apply { putString("status", status) }
        msg.replyTo?.send(reply)
    }
}

/**
 * Asks the user whether the calling app may start and stop the node. Start it with
 * startActivityForResult (Android names the caller only then); RESULT_OK means allowed.
 */
class RequestAccessActivity : Activity() {
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        val caller = callingPackage
        if (caller == null || caller == packageName) {
            finish()
            return
        }
        if (Grants.allowed(this, caller)) {
            setResult(RESULT_OK)
            finish()
            return
        }
        val label = Grants.label(this, caller)
        val dialog = AlertDialog.Builder(this)
            .setTitle(getString(R.string.request_title, label))
            .setMessage(getString(R.string.request_message, label, caller))
            .setPositiveButton(R.string.allow) { _, _ ->
                Grants.grant(this, caller)
                setResult(RESULT_OK)
                finish()
            }
            .setNegativeButton(R.string.deny) { _, _ -> finish() }
            .setOnCancelListener { finish() }
            .show()
        // No clicking "Allow" through an overlay.
        dialog.window?.decorView?.filterTouchesWhenObscured = true
    }
}

/** Starts the node after a reboot or an app update if it was running. */
class BootReceiver : BroadcastReceiver() {
    override fun onReceive(context: Context, intent: Intent) {
        if (intent.action != Intent.ACTION_BOOT_COMPLETED && intent.action != Intent.ACTION_MY_PACKAGE_REPLACED) return
        if (!Node.wanted(context)) return
        try {
            Node.start(context)
        } catch (e: IllegalStateException) {
            Log.e("rtc-node", "couldn't start the node after ${intent.action}: $e")
        }
    }
}
