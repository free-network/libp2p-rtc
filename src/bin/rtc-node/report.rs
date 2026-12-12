//! Crash and error reports to Sentry: panics, our `ERROR` events and the error rtc-node exits
//! with, plus our `WARN` and above as logs and our spans as traces.

use sentry::integrations::tracing::{ErrorLayer, LogLayer, SpanLayer};
use tracing_subscriber::filter::{LevelFilter, Targets};
use tracing_subscriber::prelude::*;

use crate::settings::{self, Settings};
use crate::update;

/// The rtc-node project. Not a secret: it only lets clients send events.
const DSN: &str = "https://749d73a5293e6144a23d37057116e34d@o4512554033414144.ingest.de.sentry.io/4512577768456272";

/// Starts reporting if it's on (see `Settings::crash_reports`), and logging either way. Call it
/// before the runtime starts, so every thread reports to the same client. Keep the guard: it
/// flushes pending events when dropped.
pub fn init(cli: &Settings) -> Option<sentry::ClientInitGuard> {
    let effective = settings::effective_or_flags(cli);
    let release = update::ASSET.is_some();
    let dsn = std::env::var("SENTRY_DSN")
        .ok()
        .filter(|d| !d.is_empty())
        .or_else(|| release.then(|| DSN.to_owned()));
    let onion_only = effective.onion_only.unwrap_or(false);
    let on = effective.crash_reports.unwrap_or(true) && !onion_only;
    let dsn = dsn
        .filter(|_| on)
        .and_then(|dsn| match dsn.parse::<sentry::types::Dsn>() {
            Ok(dsn) => Some(dsn),
            Err(e) => {
                eprintln!("rtc-node: not reporting crashes: SENTRY_DSN is invalid: {e}");
                None
            }
        });
    let guard = dsn.map(|dsn| {
        let mut options = sentry::ClientOptions::new()
            .release(release_name())
            .environment(if release { "production" } else { "development" })
            // Every trace while developing; a tenth of them from release builds.
            .traces_sample_rate(if release { 0.1 } else { 1.0 })
            // The default is the host name, which says more about a user's machine than we need.
            .server_name("rtc-node");
        options.dsn = Some(dsn);
        sentry::init(options)
    });
    let ours = |level| {
        Targets::new()
            .with_target("rtc_node", level)
            .with_target("libp2p_rtc", level)
    };
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::fmt::layer().with_filter(
                tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| {
                    tracing_subscriber::EnvFilter::new("info,libp2p_rtc=debug")
                }),
            ),
        )
        .with(SpanLayer::new().with_filter(ours(LevelFilter::INFO)))
        // Ours only: libp2p logs some errors over and over (mDNS on interfaces it can't send on).
        .with(LogLayer::new().with_filter(ours(LevelFilter::WARN)))
        .with(ErrorLayer::new().with_filter(ours(LevelFilter::ERROR)))
        .init();
    if guard.is_some() {
        tracing::info!("crash reports on (--crash-reports false turns them off)");
    }
    guard
}

/// The crate version, plus the commit in CI builds, where every nightly has the same version.
pub fn version() -> &'static str {
    static VERSION: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    VERSION.get_or_init(|| {
        let version = env!("CARGO_PKG_VERSION");
        match option_env!("GITHUB_SHA") {
            Some(sha) => format!("{version}+{}", &sha[..sha.len().min(12)]),
            None => version.to_owned(),
        }
    })
}

fn release_name() -> String {
    format!("rtc-node@{}", version())
}
