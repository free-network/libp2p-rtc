package net.mkg20001.libp2p_rtc

import android.Manifest
import android.annotation.SuppressLint
import android.content.Intent
import android.content.pm.PackageManager
import android.os.Build
import android.os.Bundle
import android.os.PowerManager
import android.provider.Settings
import android.webkit.WebResourceRequest
import android.webkit.WebView
import android.webkit.WebViewClient
import androidx.activity.ComponentActivity
import androidx.activity.compose.BackHandler
import androidx.activity.compose.setContent
import androidx.activity.enableEdgeToEdge
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.lazy.rememberLazyListState
import androidx.compose.foundation.text.selection.SelectionContainer
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.DropdownMenu
import androidx.compose.material3.DropdownMenuItem
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Scaffold
import androidx.compose.material3.Switch
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.material3.TopAppBar
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateListOf
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.res.painterResource
import androidx.compose.ui.res.stringResource
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.unit.dp
import androidx.compose.ui.viewinterop.AndroidView
import androidx.core.net.toUri
import java.io.File
import java.io.RandomAccessFile
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.withContext
import net.mkg20001.libp2p_rtc.ui.theme.Libp2prtcTheme

class MainActivity : ComponentActivity() {
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        enableEdgeToEdge()
        // The notification, and (Android 17+) peers on the local network.
        val wanted = buildList {
            if (Build.VERSION.SDK_INT >= 33) add(Manifest.permission.POST_NOTIFICATIONS)
            if (Build.VERSION.SDK_INT >= 37) add(Manifest.permission.ACCESS_LOCAL_NETWORK)
        }.filter { checkSelfPermission(it) != PackageManager.PERMISSION_GRANTED }
        if (wanted.isNotEmpty()) requestPermissions(wanted.toTypedArray(), 0)
        // First launch: fetch the node and start it; from then on it's the user's switch.
        if (!Node.configured(this)) {
            askBatteryExemption()
            Node.start(this)
        } else if (Node.wanted(this)) {
            // Back if something (a force stop) ended it; a no-op while it runs.
            Node.start(this)
        }
        setContent { Libp2prtcTheme { Screen(::askBatteryExemption) } }
    }

    /** Doze would otherwise cut the node off the network while the screen is off. */
    @SuppressLint("BatteryLife")
    private fun askBatteryExemption() {
        if (getSystemService(PowerManager::class.java).isIgnoringBatteryOptimizations(packageName)) return
        startActivity(Intent(Settings.ACTION_REQUEST_IGNORE_BATTERY_OPTIMIZATIONS, "package:$packageName".toUri()))
    }
}

@OptIn(ExperimentalMaterial3Api::class)
@Composable
private fun Screen(askBatteryExemption: () -> Unit) {
    val context = LocalContext.current
    var status by remember { mutableStateOf(Node.status(context)) }
    var wanted by remember { mutableStateOf(Node.wanted(context)) }
    var menu by remember { mutableStateOf(false) }
    var showAccess by remember { mutableStateOf(false) }
    var showLog by remember { mutableStateOf(false) }
    var webView by remember { mutableStateOf<WebView?>(null) }
    LaunchedEffect(Unit) {
        while (true) {
            status = withContext(Dispatchers.IO) { Node.status(context) }
            wanted = Node.wanted(context)
            delay(1000)
        }
    }
    Scaffold(
        modifier = Modifier.fillMaxSize(),
        topBar = {
            TopAppBar(
                title = {
                    Row(verticalAlignment = Alignment.CenterVertically, horizontalArrangement = Arrangement.spacedBy(10.dp)) {
                        Icon(painterResource(R.drawable.ic_mark), contentDescription = null, modifier = Modifier.size(28.dp))
                        Text(stringResource(R.string.app_name))
                    }
                },
                actions = {
                    Switch(
                        checked = wanted,
                        onCheckedChange = { on ->
                            if (on) Node.start(context) else Node.stop(context)
                            wanted = on
                        },
                    )
                    IconButton(onClick = { menu = true }) { Text("⋮", style = MaterialTheme.typography.titleLarge) }
                    DropdownMenu(expanded = menu, onDismissRequest = { menu = false }) {
                        DropdownMenuItem(text = { Text(stringResource(R.string.reload)) }, onClick = { menu = false; webView?.reload() })
                        DropdownMenuItem(text = { Text(stringResource(R.string.restart)) }, onClick = { menu = false; NodeService.restart(context) })
                        DropdownMenuItem(text = { Text(stringResource(R.string.apps_with_access)) }, onClick = { menu = false; showAccess = true })
                        DropdownMenuItem(text = { Text(stringResource(R.string.battery)) }, onClick = { menu = false; askBatteryExemption() })
                        DropdownMenuItem(text = { Text(stringResource(if (showLog) R.string.dashboard else R.string.log)) }, onClick = { menu = false; showLog = !showLog })
                    }
                },
            )
        },
    ) { padding ->
        val modifier = Modifier.padding(padding).fillMaxSize()
        if (showLog) {
            BackHandler { showLog = false }
            LiveLog(modifier.padding(horizontal = 8.dp))
        } else if (status == "running") {
            Dashboard(modifier) { webView = it }
        } else {
            webView = null
            Column(modifier.padding(16.dp), verticalArrangement = Arrangement.spacedBy(12.dp)) {
                Text(status, style = MaterialTheme.typography.titleMedium)
                if (status.endsWith(NodeService.NO_NETWORK_PERMISSION)) {
                    TextButton(onClick = {
                        context.startActivity(Intent(Settings.ACTION_APPLICATION_DETAILS_SETTINGS, "package:${context.packageName}".toUri()))
                    }) { Text(stringResource(R.string.open_permissions)) }
                }
                LiveLog(Modifier.fillMaxWidth().weight(1f))
            }
        }
    }
    if (showAccess) AccessDialog { showAccess = false }
}

/** rtc-node's admin UI, logged in with the node's admin token. */
@SuppressLint("SetJavaScriptEnabled")
@Composable
private fun Dashboard(modifier: Modifier, onWebView: (WebView) -> Unit) {
    val context = LocalContext.current
    var view by remember { mutableStateOf<WebView?>(null) }
    BackHandler(enabled = view?.canGoBack() == true) { view?.goBack() }
    AndroidView(
        modifier = modifier,
        factory = {
            WebView(it).apply {
                settings.javaScriptEnabled = true
                // The UI keeps the token in sessionStorage.
                settings.domStorageEnabled = true
                webViewClient = object : WebViewClient() {
                    // The node's pages here, links elsewhere in the browser.
                    override fun shouldOverrideUrlLoading(view: WebView, request: WebResourceRequest): Boolean {
                        if (request.url.toString().startsWith(Node.BASE + "/")) return false
                        context.startActivity(Intent(Intent.ACTION_VIEW, request.url))
                        return true
                    }
                }
                loadUrl(Node.dashboardUrl(context))
                view = this
                onWebView(this)
            }
        },
    )
}

/**
 * The node's log as it's written: new lines every half second, followed while scrolled to the
 * bottom. Starts with the file's last [LOG_TAIL_BYTES].
 */
@Composable
private fun LiveLog(modifier: Modifier) {
    val context = LocalContext.current
    val lines = remember { mutableStateListOf<String>() }
    val list = rememberLazyListState()
    LaunchedEffect(Unit) {
        val file = Node.logFile(context)
        var offset = maxOf(0L, file.length() - LOG_TAIL_BYTES)
        // Mid-file, the first line is cut: drop it.
        var partial: String? = if (offset > 0) null else ""
        while (true) {
            val (end, text) = withContext(Dispatchers.IO) { readFrom(file, offset) }
            if (end < offset) {
                // Rotated (NodeService) or emptied: the new file from its start.
                lines.add("── log restarted ──")
                partial = ""
            }
            offset = end
            if (text.isNotEmpty()) {
                val following = !list.canScrollForward
                val parts = ((partial ?: "") + text).split('\n')
                val complete = parts.dropLast(1).let { if (partial == null) it.drop(1) else it }
                partial = parts.last()
                lines.addAll(complete)
                if (lines.size > LOG_LINES) lines.removeRange(0, lines.size - LOG_LINES)
                if (following && lines.isNotEmpty()) list.scrollToItem(lines.lastIndex)
            }
            delay(500)
        }
    }
    SelectionContainer(modifier) {
        LazyColumn(state = list) {
            items(lines) { Text(it, fontFamily = FontFamily.Monospace, style = MaterialTheme.typography.bodySmall) }
        }
    }
}

private const val LOG_TAIL_BYTES = 64L * 1024
private const val LOG_LINES = 2000

/** The bytes after `offset` and the new end; from the start if the file got shorter. */
private fun readFrom(file: File, offset: Long): Pair<Long, String> {
    val length = file.length()
    val from = if (length < offset) 0L else offset
    if (length == from) return length to ""
    RandomAccessFile(file, "r").use {
        it.seek(from)
        // ponytail: at most 1 MiB a tick; the rest comes on the next ones.
        val bytes = ByteArray(minOf(length - from, 1L shl 20).toInt())
        it.readFully(bytes)
        return from + bytes.size to String(bytes)
    }
}

@Composable
private fun AccessDialog(onDismiss: () -> Unit) {
    val context = LocalContext.current
    var granted by remember { mutableStateOf(Grants.granted(context)) }
    AlertDialog(
        onDismissRequest = onDismiss,
        confirmButton = { TextButton(onClick = onDismiss) { Text(stringResource(R.string.close)) } },
        title = { Text(stringResource(R.string.apps_with_access)) },
        text = {
            Column(verticalArrangement = Arrangement.spacedBy(8.dp)) {
                if (granted.isEmpty()) Text(stringResource(R.string.no_apps))
                for (pkg in granted) {
                    Row(Modifier.fillMaxWidth(), verticalAlignment = Alignment.CenterVertically) {
                        Column(Modifier.weight(1f)) {
                            Text(Grants.label(context, pkg))
                            Text(pkg, style = MaterialTheme.typography.bodySmall)
                        }
                        TextButton(onClick = {
                            Grants.revoke(context, pkg)
                            granted = Grants.granted(context)
                        }) { Text(stringResource(R.string.revoke)) }
                    }
                }
            }
        },
    )
}
