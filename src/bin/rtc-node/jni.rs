//! rtc-node inside the Android app (`android/`), loaded with `System.load` by
//! `net.mkg20001.libp2p_rtc.NodeLib`. The app passes what a command line would through the
//! environment, so the exports need no JNI calls:
//!
//! - `RTC_NODE_ARGS`: the flags, as a JSON array of strings;
//! - `RTC_NODE_LOG`: a file the log (stdout and stderr) is appended to; Android discards both.
//!
//! `run(context)` takes the app's Context: hickory (libp2p's resolver) asks Android for the
//! network's DNS servers through it. It blocks until `stop` or an error. One run per process: the app starts a fresh process for
//! the next, the only way to load a newer library. The app updates the library itself, so
//! rtc-node's own auto-update is off.

include!("node.rs");

use std::ffi::c_void;
use std::os::fd::AsRawFd;

#[unsafe(no_mangle)]
pub extern "system" fn Java_net_mkg20001_libp2p_1rtc_NodeLib_run(env: *mut c_void, _class: *mut c_void, context: *mut c_void) -> i32 {
    if let Err(e) = redirect_log() {
        // Nowhere to report it but the exit code's caller.
        return e.raw_os_error().unwrap_or(-1).max(2);
    }
    #[cfg(target_os = "android")]
    if let Err(e) = init_android_context(env, context) {
        eprintln!("rtc-node: {e}");
        return 3;
    }
    #[cfg(not(target_os = "android"))]
    let _ = (env, context);
    let cli = match parse() {
        Ok(cli) => cli,
        Err(e) => {
            eprintln!("rtc-node: {e}");
            return 2;
        }
    };
    let _reports = report::init(&cli);
    let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build().expect("a tokio runtime");
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| runtime.block_on(run(cli))))
        .unwrap_or_else(|_| Err("panicked".into()));
    match result {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("rtc-node: {e}");
            sentry::capture_message(&format!("rtc-node: {e}"), sentry::Level::Error);
            1
        }
    }
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_net_mkg20001_libp2p_1rtc_NodeLib_stop(_env: *mut c_void, _class: *mut c_void) {
    // A permit if `run` isn't waiting yet: a stop right after the start still counts.
    STOP.notify_one();
}

/// Hands ndk-context the JVM and a global reference to the app's Context. Once per process
/// (jni.rs runs once per process).
#[cfg(target_os = "android")]
fn init_android_context(env: *mut c_void, context: *mut c_void) -> Result<(), &'static str> {
    let env = env.cast::<jni_sys::JNIEnv>();
    let mut vm: *mut jni_sys::JavaVM = std::ptr::null_mut();
    // SAFETY: `env` is the JNIEnv of this native call and `context` a live local reference; the
    // global reference keeps the Context for the rest of the process, as ndk-context needs.
    unsafe {
        let functions = &**env;
        if (functions.v1_1.GetJavaVM)(env, &mut vm) != 0 {
            return Err("GetJavaVM failed");
        }
        let context = (functions.v1_1.NewGlobalRef)(env, context.cast());
        if context.is_null() {
            return Err("NewGlobalRef(context) failed");
        }
        ndk_context::initialize_android_context(vm.cast(), context.cast());
    }
    Ok(())
}

fn parse() -> Result<Settings, crate::Fail> {
    let args: Vec<String> = serde_json::from_str(&std::env::var("RTC_NODE_ARGS").unwrap_or_else(|_| "[]".into()))?;
    let mut cli = Settings::try_parse_from(std::iter::once("rtc-node".to_string()).chain(args))?;
    cli.auto_update = Some(false);
    Ok(cli)
}

fn redirect_log() -> std::io::Result<()> {
    let Ok(path) = std::env::var("RTC_NODE_LOG") else { return Ok(()) };
    let file = std::fs::OpenOptions::new().create(true).append(true).open(path)?;
    for fd in [1, 2] {
        // SAFETY: dup2 on a file we hold open onto the standard descriptors.
        if unsafe { libc::dup2(file.as_raw_fd(), fd) } < 0 {
            return Err(std::io::Error::last_os_error());
        }
    }
    Ok(())
}
