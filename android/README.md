# libp2p-rtc for Android

Runs an rtc-node on the phone, in the background. The app's screen is the node's dashboard.

- **The node:** on first start, the app downloads rtc-node for this device from the
  [nightly release](https://github.com/free-network/libp2p-rtc/releases/tag/nightly)
  (`rtc-node-android-<arch>.so.gz`, checked against `SHA256SUMS`). After that it checks for a new
  one every hour. It runs in a foreground service with Stop and Restart in its notification. It
  starts again after a reboot or an app update if it was running. Apps and browsers on the phone
  reach it like any rtc-node, on `127.0.0.1:7700` ([PROTOCOL.md](../PROTOCOL.md)).
- **Background:** on first launch the app asks to be exempt from battery optimization. Without
  that, Doze cuts the node off the network while the screen is off. The exemption is also in the
  menu: ⋮ → Run in the background.

See [DESIGN.md](../DESIGN.md), "The Android app", for how it works.

## Build

```sh
./gradlew assembleDebug    # app/build/outputs/apk/debug/app-debug.apk
```

The node library is built separately; CI publishes it. To build it locally, run from the
repository root:

```sh
nix develop .#android -c cargo ndk -t arm64-v8a -P 29 build --release --example rtc-node-jni --features jni
```

## Starting and stopping the node from another app

Your app needs the user's permission, which it asks for once:

1. Declare the permission in your manifest. Android 11+ also needs the `<queries>` entry to see
   the node app:

   ```xml
   <uses-permission android:name="net.mkg20001.libp2p_rtc.permission.CONTROL_NODE" />
   <queries><package android:name="net.mkg20001.libp2p_rtc" /></queries>
   ```

2. Ask the user. This must be started *for result*, because the node app learns who is asking
   only that way:

   ```kotlin
   startActivityForResult(Intent("net.mkg20001.libp2p_rtc.action.REQUEST_CONTROL").setPackage("net.mkg20001.libp2p_rtc"), REQUEST)
   // RESULT_OK: allowed (or already was)
   ```

3. Bind the control service and send it messages:

   ```kotlin
   val intent = Intent("net.mkg20001.libp2p_rtc.action.CONTROL").setPackage("net.mkg20001.libp2p_rtc")
   bindService(intent, connection, Context.BIND_AUTO_CREATE)
   // in onServiceConnected(name, binder):
   Messenger(binder).send(Message.obtain(null, 1 /* START */).apply { replyTo = myMessenger })
   ```

| `what` | does |
|---|---|
| 1 | start the node |
| 2 | stop the node |
| 3 | status only |

Each message gets a reply with the same `what`:

| field | value |
|---|---|
| `arg1` | `0` done, `1` not allowed (ask first, step 2), `2` Android refused to start the service now |
| `arg2` | `1` while the node runs |
| `data` | `status` (`stopped`, `downloading`, `starting`, `running`, `error: …`) |

The user can revoke access under ⋮ → Apps with access. An app reinstalled with a different
signing key has to ask again.
