package net.mkg20001.libp2p_rtc

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Context
import android.content.Intent
import android.content.pm.ServiceInfo
import android.net.ConnectivityManager
import android.net.LinkProperties
import android.net.Network
import android.net.wifi.WifiManager
import android.os.Build
import android.os.IBinder
import android.os.Process
import android.system.ErrnoException
import android.system.Os
import android.system.OsConstants
import android.util.Log
import java.io.File
import java.io.IOException
import java.net.Inet6Address
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import org.json.JSONArray
import org.json.JSONObject

/** rtc-node's library (src/bin/rtc-node/jni.rs). */
object NodeLib {
    /** `context`: the application's; Rust's resolver asks it for the network's DNS servers. */
    @JvmStatic external fun run(context: Context): Int
    @JvmStatic external fun stop()
}

/**
 * Runs the node in the `:node` process, in the foreground. A loaded library can't be unloaded,
 * so every restart (crash, update, the Restart action) ends this process; START_STICKY makes
 * Android start the service again in a new one, with its own backoff. Only a stop asked for
 * (stopSelf first) ends it for good.
 */
class NodeService : Service() {
    @Volatile private var started = false
    @Volatile private var loaded = false
    /** Why the node is stopping: null while it should run. */
    @Volatile private var ending: Ending? = null
    @Volatile private var staged: Pair<File, String>? = null
    private lateinit var updater: Updater
    private var multicast: WifiManager.MulticastLock? = null

    private enum class Ending { STOP, RESTART }

    override fun onBind(intent: Intent?): IBinder? = null

    override fun onCreate() {
        super.onCreate()
        updater = Updater(this)
        val channel = NotificationChannel(CHANNEL, getString(R.string.channel_name), NotificationManager.IMPORTANCE_LOW)
        channel.setShowBadge(false)
        getSystemService(NotificationManager::class.java).createNotificationChannel(channel)
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        // Within 5 s of startForegroundService, whatever the action.
        val notification = notification(Node.status(this))
        // Before 34 there's no such type, and an unknown one is refused.
        if (Build.VERSION.SDK_INT >= 34) startForeground(NOTIFICATION, notification, ServiceInfo.FOREGROUND_SERVICE_TYPE_SPECIAL_USE)
        else startForeground(NOTIFICATION, notification)
        when (intent?.action) {
            ACTION_STOP -> {
                Node.setWanted(this, false)
                end(Ending.STOP)
            }
            ACTION_RESTART -> end(Ending.RESTART)
            else -> if (!started) {
                started = true
                Thread(::runNode, "rtc-node").start()
            }
        }
        return START_STICKY
    }

    private fun end(how: Ending) {
        ending = how
        if (loaded) NodeLib.stop() else if (!started) finish(0)
        // Still preparing (downloading): runNode sees `ending` and finishes.
    }

    private fun runNode() {
        // Once per process: each start counts against a new library's trial.
        updater.beginRun()?.let { log(it) }
        var prepared = false
        while (ending == null) {
            try {
                if (!networkAllowed()) throw IOException(NO_NETWORK_PERMISSION)
                updater.ensure { status("downloading") }
                if (ending != null) break
                status("starting")
                if (!prepared) prepare()
                prepared = true
                // Downloaded and checked by Updater; the point of this app.
                @Suppress("UnsafeDynamicallyLoadedCode")
                System.load(updater.lib.absolutePath)
                loaded = true
                Thread(::watch, "rtc-node-watch").apply { isDaemon = true }.start()
                val code = NodeLib.run(applicationContext)
                log("rtc-node exited with $code")
                finish(code)
                return
            } catch (e: Exception) {
                // Before the node ran: offline, GitHub down, a bad download. Try again shortly.
                log("rtc-node didn't start: $e")
                status("error: ${e.message ?: e}")
                Thread.sleep(RETRY_MS)
            }
        }
        finish(0)
    }

    /**
     * Some Androids (GrapheneOS) let the user switch INTERNET off per app, and still report it
     * granted: only creating a socket tells.
     */
    private fun networkAllowed(): Boolean = try {
        Os.close(Os.socket(OsConstants.AF_INET, OsConstants.SOCK_DGRAM, 0))
        true
    } catch (e: ErrnoException) {
        if (e.errno != OsConstants.EPERM && e.errno != OsConstants.EACCES) throw e
        false
    }

    /** Environment and config for the library; see jni.rs. */
    private fun prepare() {
        val state = Node.stateDir(this).apply { mkdirs() }
        val log = Node.logFile(this)
        if (log.length() > LOG_MAX) log.renameTo(File(log.path + ".1"))
        Os.setenv("RTC_NODE_ARGS", JSONArray(listOf("--state-dir", state.path, "--admin-token", Node.adminToken(this))).toString(), true)
        Os.setenv("RTC_NODE_LOG", log.path, true)
        // A file, not a terminal: no colour codes.
        Os.setenv("NO_COLOR", "1", true)
        Os.setenv("HOME", filesDir.path, true)
        Os.setenv("TMPDIR", cacheDir.path, true)
        multicast = getSystemService(WifiManager::class.java).createMulticastLock("rtc-node mdns").apply {
            setReferenceCounted(false)
            acquire()
        }
        // Wait for the first network: until our foreground state reaches the network policy,
        // Android reports none, and the node would start without a resolver.
        val online = CountDownLatch(1)
        getSystemService(ConnectivityManager::class.java).registerDefaultNetworkCallback(object : ConnectivityManager.NetworkCallback() {
            override fun onLinkPropertiesChanged(network: Network, properties: LinkProperties) {
                val servers = servers(properties)
                if (online.count > 0) {
                    log("DNS servers: ${servers ?: "none (keeping the configured ones)"}")
                    servers?.let(::writeDnsServers)
                    online.countDown()
                    return
                }
                if (servers == null || servers == configuredDns()) return
                Thread {
                    try {
                        // The node restarts with them; Tor stays up.
                        Node.patchConfig(this@NodeService, JSONObject().put("dns-server", JSONArray(servers)))
                        log("DNS servers now $servers")
                    } catch (e: Exception) {
                        log("couldn't set the DNS servers $servers: $e")
                    }
                }.start()
            }
        })
        if (!online.await(NETWORK_WAIT_S, TimeUnit.SECONDS)) log("no network after ${NETWORK_WAIT_S}s, starting anyway")
    }

    private fun configFile() = File(Node.stateDir(this), "config.json")

    private fun config() = configFile().takeIf { it.exists() }?.let { JSONObject(it.readText()) } ?: JSONObject()

    private fun configuredDns(): List<String>? =
        config().optJSONArray("dns-server")?.let { a -> List(a.length()) { a.getString(it) } }

    /** Android has no /etc/resolv.conf: hand the node the network's resolvers (`dns-server`). */
    private fun writeDnsServers(servers: List<String>) {
        if (servers == configuredDns()) return
        configFile().writeText(config().put("dns-server", JSONArray(servers)).toString(2))
    }

    /** Null without any: keep the last ones rather than leave the node no resolver. */
    private fun servers(properties: LinkProperties): List<String>? =
        properties.dnsServers
            // A link-local server needs its interface, which a plain IP setting can't carry.
            .filterNot { it is Inet6Address && it.isLinkLocalAddress }
            .mapNotNull { it.hostAddress }
            .takeIf { it.isNotEmpty() }

    /**
     * While the node runs: the notification's figures, the trial, and hourly update checks. A
     * staged update waits for open channels to close (at most a day), then restarts into it.
     */
    private fun watch() {
        val began = System.currentTimeMillis()
        var lastCheck = 0L
        var stagedAt = 0L
        while (ending == null) {
            val now = System.currentTimeMillis()
            var channels = -1
            try {
                val admin = Node.admin(this)
                channels = admin.optInt("channels")
                val connections = admin.optJSONObject("status")?.optJSONArray("connections")?.length() ?: 0
                status("running")
                notify("$connections connections · $channels channels")
            } catch (_: Exception) {
                // Not up yet, or restarting with new settings.
                status("starting")
            }
            if (now - began > Updater.TRIAL_MS) updater.passTrial()
            if (staged == null && now - lastCheck > Updater.CHECK_EVERY_MS) {
                lastCheck = now
                try {
                    staged = updater.stageUpdate()?.also {
                        stagedAt = now
                        log("update ${it.second} staged; restarting once no channel is open")
                    }
                } catch (e: Exception) {
                    log("update check failed: $e")
                }
            }
            if (staged != null && (channels == 0 || now - stagedAt > Updater.RESTART_WITHIN_MS)) {
                end(Ending.RESTART)
                return
            }
            Thread.sleep(WATCH_MS)
        }
    }

    private fun finish(code: Int) {
        val how = ending
        multicast?.release()
        staged?.let { (file, sum) ->
            try {
                updater.install(file, sum)
                log("installed update $sum")
            } catch (e: Exception) {
                log("installing update $sum failed: $e")
            }
        }
        if (how == Ending.STOP) {
            updater.pauseTrial()
            status("stopped")
            stopForeground(STOP_FOREGROUND_REMOVE)
            stopSelf()
        } else {
            if (how == null) status("error: rtc-node exited ($code), restarting")
            else updater.pauseTrial()
            // Not stopped: Android starts the service again, in a fresh process.
        }
        Process.killProcess(Process.myPid())
    }

    private fun status(status: String) {
        if (status == Node.status(this)) return
        Node.setStatus(this, status)
        if (status != "running") notify(status)
    }

    private fun notify(text: String) {
        getSystemService(NotificationManager::class.java).notify(NOTIFICATION, notification(text))
    }

    private fun notification(text: String): Notification {
        fun action(action: String, request: Int) =
            PendingIntent.getForegroundService(this, request, Intent(this, NodeService::class.java).setAction(action), PendingIntent.FLAG_IMMUTABLE)
        val open = PendingIntent.getActivity(this, 0, Intent(this, MainActivity::class.java), PendingIntent.FLAG_IMMUTABLE)
        return Notification.Builder(this, CHANNEL)
            .setSmallIcon(R.drawable.ic_mark)
            .setContentTitle(getString(R.string.app_name))
            .setContentText(text)
            .setContentIntent(open)
            .setOngoing(true)
            // Re-posted every few seconds: alert once, and keep it off watches and notification syncers.
            .setOnlyAlertOnce(true)
            .setCategory(Notification.CATEGORY_SERVICE)
            .setShowWhen(false)
            .setLocalOnly(true)
            .addAction(Notification.Action.Builder(null, getString(R.string.stop), action(ACTION_STOP, 1)).build())
            .addAction(Notification.Action.Builder(null, getString(R.string.restart), action(ACTION_RESTART, 2)).build())
            .build()
    }

    private fun log(line: String) {
        Log.i("rtc-node", line)
        Node.logFile(this).appendText("[app] $line\n")
    }

    companion object {
        const val ACTION_STOP = "net.mkg20001.libp2p_rtc.action.STOP"
        const val ACTION_RESTART = "net.mkg20001.libp2p_rtc.action.RESTART"
        const val NO_NETWORK_PERMISSION = "the Network permission is off"
        private const val CHANNEL = "node"
        private const val NOTIFICATION = 1
        private const val RETRY_MS = 60_000L
        private const val WATCH_MS = 10_000L
        private const val LOG_MAX = 4L * 1024 * 1024
        private const val NETWORK_WAIT_S = 30L

        fun restart(context: Context) {
            context.startForegroundService(Intent(context, NodeService::class.java).setAction(ACTION_RESTART))
        }
    }
}
