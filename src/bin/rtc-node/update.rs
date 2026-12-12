//! Self-update from the rolling `nightly` release: when the release's binary for this build
//! differs from the running one (by SHA-256, from the release's SHA256SUMS), download it, check
//! it against that sum, and swap it in. Trust rests on GitHub and TLS; there's no signature.
//!
//! An update keeps the binary it replaces as `.rtc-node.prev` next to it, and the new binary
//! starts on trial (`.rtc-node.trial`: its sum, then `started` once it runs). If it crashes, or
//! starts a second time without having stopped cleanly (killed, segfault), within [`TRIAL`], we
//! swap the previous binary back and skip that release (`.rtc-node.skip`) until the next one.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use data_encoding::HEXLOWER;
use sha2::{Digest, Sha256};

use crate::Fail;

const RELEASE: &str = "https://github.com/free-network/libp2p-rtc/releases/download/nightly";
pub const CHECK_EVERY: Duration = Duration::from_secs(3600);
/// A staged update waits for open channels to close, but restarts after this regardless.
pub const RESTART_WITHIN: Duration = Duration::from_secs(24 * 3600);
/// How long a freshly updated binary must run before its predecessor is dropped.
pub const TRIAL: Duration = Duration::from_secs(10 * 60);

/// This build's asset in the release, set by CI. Other builds (cargo, Nix) never update themselves.
pub const ASSET: Option<&str> = option_env!("RTC_NODE_ASSET");

/// One update at a time: the hourly check and the one after a crash can overlap.
static UPDATING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
static REPLACED: AtomicBool = AtomicBool::new(false);
static ON_TRIAL: AtomicBool = AtomicBool::new(false);

/// Whether this process replaced its binary, so the code on disk is newer than what runs.
pub fn replaced() -> bool {
    REPLACED.load(Ordering::Relaxed)
}

/// Replaces `exe` with the nightly if that differs; true if it did.
pub async fn update(exe: &Path) -> Result<bool, Fail> {
    let _one = UPDATING.lock().await;
    let asset = ASSET.ok_or("this build isn't from a release; update it the way it was installed")?;
    let client = reqwest::Client::builder().timeout(Duration::from_secs(600)).build()?;
    let sums = String::from_utf8(get(&client, "SHA256SUMS").await?)?;
    let want = expected_sum(&sums, asset).ok_or_else(|| format!("{asset} isn't in SHA256SUMS"))?;
    let current = std::fs::read(exe)?;
    if sha256(&current) == want {
        return Ok(false);
    }
    if std::fs::read_to_string(side(exe, "skip")?).is_ok_and(|s| s.trim() == want) {
        tracing::debug!("auto-update: skipping the nightly release we rolled back from");
        return Ok(false);
    }
    let new = get(&client, asset).await?;
    if sha256(&new) != want {
        return Err(format!("{asset} doesn't match SHA256SUMS (release being replaced?)").into());
    }
    let dir = exe.parent().ok_or("executable has no directory")?;
    let staged = dir.join(format!(".{asset}.new"));
    std::fs::write(&staged, &new)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&staged, std::fs::Permissions::from_mode(0o755))?;
    }
    std::fs::write(side(exe, "prev")?, &current)?;
    let replaced = self_replace::self_replace(&staged);
    let _ = std::fs::remove_file(&staged);
    replaced?;
    std::fs::write(side(exe, "trial")?, format!("{want}\n"))?;
    REPLACED.store(true, Ordering::Relaxed);
    Ok(true)
}

/// Lets [`update`] install the release a rollback skipped: `rtc-node update` asks for it.
pub fn unskip(exe: &Path) {
    let _ = std::fs::remove_file(side(exe, "skip").unwrap_or_default());
}

/// `.rtc-node.<ext>` next to `exe`.
fn side(exe: &Path, ext: &str) -> Result<PathBuf, Fail> {
    Ok(exe.parent().ok_or("executable has no directory")?.join(format!(".rtc-node.{ext}")))
}

/// At startup: whether this binary is on trial, and whether it already failed it.
#[derive(Debug, PartialEq)]
pub enum Trial {
    None,
    Running,
    Failed,
}

/// Starts this binary's trial if an update just installed it; `Failed` if it started before
/// without stopping cleanly.
pub fn begin_trial(exe: &Path) -> Result<Trial, Fail> {
    let path = side(exe, "trial")?;
    let Ok(text) = std::fs::read_to_string(&path) else { return Ok(Trial::None) };
    let mut lines = text.lines();
    let sum = lines.next().unwrap_or_default().to_owned();
    if sha256(&std::fs::read(exe)?) != sum {
        // Not the binary the update installed (replaced by hand since): no trial.
        std::fs::remove_file(&path)?;
        return Ok(Trial::None);
    }
    if lines.next() == Some("started") {
        return Ok(Trial::Failed);
    }
    std::fs::write(&path, format!("{sum}\nstarted\n"))?;
    ON_TRIAL.store(true, Ordering::Relaxed);
    Ok(Trial::Running)
}

pub fn on_trial() -> bool {
    ON_TRIAL.load(Ordering::Relaxed)
}

/// Ran for [`TRIAL`]: keep this binary, drop the previous one.
pub fn pass_trial(exe: &Path) {
    if ON_TRIAL.swap(false, Ordering::Relaxed) {
        let _ = std::fs::remove_file(side(exe, "trial").unwrap_or_default());
        let _ = std::fs::remove_file(side(exe, "prev").unwrap_or_default());
        tracing::info!("auto-update: the new binary passed its trial");
    }
}

/// Stopped cleanly while on trial: the next start begins the trial afresh.
pub fn pause_trial(exe: &Path) {
    if ON_TRIAL.swap(false, Ordering::Relaxed)
        && let Ok(path) = side(exe, "trial")
        && let Ok(text) = std::fs::read_to_string(&path)
    {
        let _ = std::fs::write(&path, format!("{}\n", text.lines().next().unwrap_or_default()));
    }
}

/// Failed its trial: put the previous binary back and skip this release. Restart afterwards.
pub fn roll_back(exe: &Path) -> Result<(), Fail> {
    let trial = side(exe, "trial")?;
    let prev = side(exe, "prev")?;
    let sum = std::fs::read_to_string(&trial)?.lines().next().unwrap_or_default().to_owned();
    std::fs::write(side(exe, "skip")?, format!("{sum}\n"))?;
    self_replace::self_replace(&prev)?;
    std::fs::remove_file(&prev)?;
    std::fs::remove_file(&trial)?;
    ON_TRIAL.store(false, Ordering::Relaxed);
    Ok(())
}

/// Starts `exe` again with our arguments: in place on Unix (same PID, so supervisors don't notice),
/// as a new process on Windows, where this one then exits.
pub fn restart(exe: &Path) -> Fail {
    let mut command = std::process::Command::new(exe);
    command.args(std::env::args_os().skip(1));
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.exec().into()
    }
    #[cfg(not(unix))]
    match command.spawn() {
        Ok(_) => std::process::exit(0),
        Err(e) => e.into(),
    }
}

async fn get(client: &reqwest::Client, name: &str) -> Result<Vec<u8>, Fail> {
    let fetch = async { client.get(format!("{RELEASE}/{name}")).send().await?.error_for_status()?.bytes().await };
    fetch.await.map(|b| b.to_vec()).map_err(|e| {
        // reqwest's message alone is "error sending request"; the reason is in its sources.
        let mut message = e.to_string();
        let mut source = std::error::Error::source(&e);
        while let Some(cause) = source {
            message += &format!(": {cause}");
            source = cause.source();
        }
        message.into()
    })
}

/// The sum for `asset` in `sha256sum` output (`<hex>  <name>`, or `<hex> *<name>` in binary mode).
fn expected_sum(sums: &str, asset: &str) -> Option<String> {
    sums.lines().find_map(|line| {
        let (sum, name) = line.split_once(' ')?;
        (name.trim_start_matches([' ', '*']) == asset).then(|| sum.to_ascii_lowercase())
    })
}

fn sha256(bytes: &[u8]) -> String {
    HEXLOWER.encode(&Sha256::digest(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_the_sum_for_our_asset_only() {
        let sums = "AB12  rtc-node-linux-x86_64\ncd34 *rtc-node-windows-x86_64.exe\n";
        assert_eq!(expected_sum(sums, "rtc-node-linux-x86_64").as_deref(), Some("ab12"));
        assert_eq!(expected_sum(sums, "rtc-node-windows-x86_64.exe").as_deref(), Some("cd34"));
        assert_eq!(expected_sum(sums, "rtc-node-linux"), None);
        assert_eq!(sha256(b"abc"), "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
    }

    #[test]
    fn a_second_start_without_a_clean_stop_fails_the_trial() {
        let dir = std::env::temp_dir().join(format!("rtc-node-trial-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let exe = dir.join("rtc-node");
        std::fs::write(&exe, b"new binary").unwrap();
        let trial = dir.join(".rtc-node.trial");

        assert_eq!(begin_trial(&exe).unwrap(), Trial::None);
        std::fs::write(&trial, format!("{}\n", sha256(b"new binary"))).unwrap();
        assert_eq!(begin_trial(&exe).unwrap(), Trial::Running);
        pause_trial(&exe); // stopped cleanly
        assert_eq!(begin_trial(&exe).unwrap(), Trial::Running);
        assert_eq!(begin_trial(&exe).unwrap(), Trial::Failed); // killed, then started again

        // Replaced by hand since the update: not on trial, and the marker goes.
        std::fs::write(&exe, b"other binary").unwrap();
        assert_eq!(begin_trial(&exe).unwrap(), Trial::None);
        assert!(!trial.exists());
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
