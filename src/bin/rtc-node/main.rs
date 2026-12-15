//! rtc-node: a standalone libp2p-rtc node that apps drive over a WebSocket (PROTOCOL.md), with an
//! admin API on the same port. With `--is-relay` it also relays for other peers.
//!
//!   rtc-node [--state-dir DIR] [--ws-listen 127.0.0.1:7700] [--is-relay --port 4001 --external-ip IP] …
//!
//! Every option is also a key in `<state-dir>/config.json`; flags override the file. `rtc-node
//! --help` lists them. The state dir holds `identity.key`, `family.key` (optional: a relay
//! operator's family), `ledger.json`, `relays.json`, `trust.json`,
//! `peers.json` (peers we were connected to), and for nodes with public addresses `addrs`: their
//! dialable addresses, one per line.

include!("node.rs");

use std::process::ExitCode;

fn main() -> ExitCode {
    let cli = Settings::parse();
    // Before the runtime, so its threads report to this client (Sentry's docs).
    let _reports = report::init(&cli);
    // Before any update: once replaced, Linux reports the running binary as "… (deleted)".
    let exe = std::env::current_exe();
    let recover = cli.command.is_none() && settings::effective_or_flags(&cli).auto_update.unwrap_or(true);
    if let (true, Some(_), Ok(exe)) = (recover, update::ASSET, &exe) {
        check_trial(exe);
    }
    let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build().expect("a tokio runtime");
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        runtime.block_on(async {
            match cli.command {
                Some(settings::Command::Update) => update_now().await,
                None => run(cli).await,
            }
        })
    }))
    // The panic hook printed it, and Sentry has it.
    .unwrap_or_else(|_| Err("panicked".into()));
    let Err(e) = result else {
        if let Ok(exe) = &exe {
            update::pause_trial(exe);
        }
        return ExitCode::SUCCESS;
    };
    eprintln!("rtc-node: {e}");
    sentry::capture_message(&format!("rtc-node: {e}"), sentry::Level::Error);
    match (recover, &exe) {
        (true, Ok(exe)) if update::on_trial() => roll_back(exe, "crashed"),
        (true, Ok(exe)) => runtime.block_on(update_after_crash(exe)),
        _ => {}
    }
    ExitCode::FAILURE
}

/// A binary an update just installed that already started once without stopping cleanly (killed,
/// segfault, OOM) goes back to its predecessor.
fn check_trial(exe: &Path) {
    match update::begin_trial(exe) {
        Ok(update::Trial::Failed) => roll_back(exe, "died"),
        Ok(update::Trial::Running) => tracing::info!(within = ?update::TRIAL, "auto-update: new binary on trial"),
        Ok(update::Trial::None) => {}
        Err(e) => tracing::warn!(error = %e, "auto-update: checking the trial failed"),
    }
}

/// Puts the previous binary back and restarts into it; returns only if that fails.
fn roll_back(exe: &Path, how: &str) {
    tracing::error!("auto-update: the new binary {how} on trial, rolling back to the previous one");
    if let Err(e) = update::roll_back(exe) {
        tracing::error!(error = %e, "rolling back failed");
        return;
    }
    if let Some(client) = sentry::Hub::current().client() {
        client.flush(Some(Duration::from_secs(2)));
    }
    tracing::error!(error = %update::restart(exe), "restarting the previous binary failed");
}

/// A crash may be fixed in the nightly release: if there's a newer one, restart into it. Once we
/// run the latest, a crash just exits, so a release that crashes too can't loop.
async fn update_after_crash(exe: &Path) {
    if update::ASSET.is_none() {
        return;
    }
    tracing::info!("crashed: checking for a newer nightly release");
    let outcome = update::update(exe).await;
    // The hourly check may have replaced the binary already, then found nothing left to do.
    if update::replaced() {
        tracing::info!("restarting into the newer nightly release");
        if let Some(client) = sentry::Hub::current().client() {
            client.flush(Some(Duration::from_secs(2)));
        }
        tracing::error!(error = %update::restart(exe), "restarting the new binary failed");
        return;
    }
    match outcome {
        Ok(_) => tracing::info!("already the nightly release"),
        Err(e) => tracing::warn!(error = %e, "updating after the crash failed"),
    }
}

async fn update_now() -> Result<(), Fail> {
    let exe = std::env::current_exe()?;
    update::unskip(&exe);
    if update::update(&exe).await? {
        println!("updated to the nightly release");
    } else {
        println!("already the nightly release");
    }
    Ok(())
}
