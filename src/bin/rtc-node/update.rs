//! Self-update from the rolling `nightly` release: when the release's binary for this build
//! differs from the running one (by SHA-256, from the release's SHA256SUMS), download it, check
//! it against that sum, and swap it in. Trust rests on GitHub and TLS; there's no signature.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use data_encoding::HEXLOWER;
use sha2::{Digest, Sha256};

use crate::Fail;

const RELEASE: &str = "https://github.com/free-network/libp2p-rtc/releases/download/nightly";
pub const CHECK_EVERY: Duration = Duration::from_secs(3600);
/// A staged update waits for open channels to close, but restarts after this regardless.
pub const RESTART_WITHIN: Duration = Duration::from_secs(24 * 3600);

/// This build's asset in the release, set by CI. Other builds (cargo, Nix) never update themselves.
pub const ASSET: Option<&str> = option_env!("RTC_NODE_ASSET");

/// One update at a time: the hourly check and the one after a crash can overlap.
static UPDATING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
static REPLACED: AtomicBool = AtomicBool::new(false);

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
    if sha256(&std::fs::read(exe)?) == want {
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
    let replaced = self_replace::self_replace(&staged);
    let _ = std::fs::remove_file(&staged);
    replaced?;
    REPLACED.store(true, Ordering::Relaxed);
    Ok(true)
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
}
