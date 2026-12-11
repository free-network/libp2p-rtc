//! Reports in SQLite: every probe for [`KEEP_RAW_HOURS`], and hourly figures per dimension for
//! good. The schema changes only through [`MIGRATIONS`] (`PRAGMA user_version` counts them).

use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::sync::Mutex;

use libp2p_rtc::probe::{Path as ProbePath, Report};
use rusqlite::{params, Connection};
use serde::Serialize;

/// Raw probes are kept this long; the hourly figures stay.
pub const KEEP_RAW_HOURS: u32 = 30 * 24;
/// Hours still taking reports (nodes send for two days), so recomputed on every roll-up.
pub const OPEN_HOURS: u32 = 49;

/// Applied in order, once each; append only.
const MIGRATIONS: &[&str] = &[
    "CREATE TABLE reports (digest BLOB PRIMARY KEY, hour INTEGER NOT NULL, reporter BLOB NOT NULL,
        version TEXT NOT NULL, nat TEXT NOT NULL, received INTEGER NOT NULL);
     CREATE INDEX reports_hour ON reports(hour);
     CREATE TABLE probes (digest BLOB NOT NULL, hour INTEGER NOT NULL, reporter BLOB NOT NULL,
        version TEXT NOT NULL, nat TEXT NOT NULL, path TEXT, relay TEXT, connect_ms REAL,
        rtt_median_ms REAL, rtt_p90_ms REAL, loss REAL, throughput_kbps REAL, error TEXT);
     CREATE INDEX probes_hour ON probes(hour);
     CREATE TABLE hourly (hour INTEGER NOT NULL, dim TEXT NOT NULL, key TEXT NOT NULL,
        probes INTEGER NOT NULL, failures INTEGER NOT NULL, reporters INTEGER NOT NULL,
        connect_med REAL, connect_p90 REAL, rtt_med REAL, rtt_p90 REAL, loss REAL, kbps_med REAL,
        punched INTEGER NOT NULL, relayed INTEGER NOT NULL, PRIMARY KEY (hour, dim, key));",
];

/// Dimensions the hourly figures are split by; `all` has the one key "".
pub const DIMS: &[&str] = &["all", "path", "relay", "version", "nat"];

pub struct Store {
    db: Mutex<Connection>,
}

/// One hour of one dimension's key.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct Hourly {
    pub hour: u32,
    pub dim: String,
    pub key: String,
    pub probes: u32,
    pub failures: u32,
    /// Distinct reporters: versions seen from fewer than [`MIN_REPORTERS`] aren't shown.
    pub reporters: u32,
    pub connect_med: Option<f64>,
    pub connect_p90: Option<f64>,
    pub rtt_med: Option<f64>,
    pub rtt_p90: Option<f64>,
    pub loss: Option<f64>,
    pub kbps_med: Option<f64>,
    pub punched: u32,
    pub relayed: u32,
}

/// A build is only shown for hours at least this many reporters ran it.
pub const MIN_REPORTERS: u32 = 3;

pub enum Insert {
    Stored,
    Duplicate,
}

fn path_name(path: Option<ProbePath>) -> Option<&'static str> {
    path.map(|p| match p {
        ProbePath::Direct => "direct",
        ProbePath::Relayed => "relayed",
        ProbePath::Punched => "punched",
        ProbePath::Tor => "tor",
    })
}

fn json_name<T: Serialize>(value: &T) -> String {
    serde_json::to_value(value).ok().and_then(|v| v.as_str().map(str::to_owned)).unwrap_or_default()
}

impl Store {
    pub fn open(path: &Path) -> rusqlite::Result<Self> {
        let mut db = Connection::open(path)?;
        db.pragma_update(None, "journal_mode", "WAL")?;
        let applied: i64 = db.pragma_query_value(None, "user_version", |r| r.get(0))?;
        for (i, sql) in MIGRATIONS.iter().enumerate().skip(applied as usize) {
            let tx = db.transaction()?;
            tx.execute_batch(sql)?;
            tx.pragma_update(None, "user_version", i as i64 + 1)?;
            tx.commit()?;
        }
        Ok(Store { db: Mutex::new(db) })
    }

    fn db(&self) -> std::sync::MutexGuard<'_, Connection> {
        self.db.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn insert(&self, report: &Report, digest: &[u8; 32], received: u64) -> rusqlite::Result<Insert> {
        let mut db = self.db();
        let tx = db.transaction()?;
        let nat = json_name(&report.nat);
        let fresh = tx.execute(
            "INSERT OR IGNORE INTO reports (digest, hour, reporter, version, nat, received) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![&digest[..], report.hour, &report.reporter[..], report.version, nat, received as i64],
        )?;
        if fresh == 0 {
            return Ok(Insert::Duplicate);
        }
        for p in &report.probes {
            tx.execute(
                "INSERT INTO probes (digest, hour, reporter, version, nat, path, relay, connect_ms, rtt_median_ms, rtt_p90_ms, loss, throughput_kbps, error)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
                params![
                    &digest[..],
                    report.hour,
                    &report.reporter[..],
                    report.version,
                    nat,
                    path_name(p.path),
                    p.relay,
                    p.connect_ms,
                    p.rtt_median_ms,
                    p.rtt_p90_ms,
                    p.loss,
                    p.throughput_kbps,
                    p.error.as_ref().map(json_name),
                ],
            )?;
        }
        tx.commit()?;
        Ok(Insert::Stored)
    }

    /// Recomputes the hourly figures of the hours still taking reports, and drops raw probes
    /// older than [`KEEP_RAW_HOURS`].
    pub fn roll_up(&self, now_hour: u32) -> rusqlite::Result<()> {
        let from = now_hour.saturating_sub(OPEN_HOURS);
        let mut db = self.db();
        let tx = db.transaction()?;
        let rows: Vec<Row> = {
            let mut q = tx.prepare(
                "SELECT hour, reporter, version, nat, path, relay, connect_ms, rtt_median_ms, rtt_p90_ms, loss, throughput_kbps, error
                 FROM probes WHERE hour >= ?1",
            )?;
            q.query_map([from], |r| {
                Ok(Row {
                    hour: r.get(0)?,
                    reporter: r.get(1)?,
                    version: r.get(2)?,
                    nat: r.get(3)?,
                    path: r.get(4)?,
                    relay: r.get(5)?,
                    connect: r.get(6)?,
                    rtt_med: r.get(7)?,
                    rtt_p90: r.get(8)?,
                    loss: r.get(9)?,
                    kbps: r.get(10)?,
                    failed: r.get::<_, Option<String>>(11)?.is_some(),
                })
            })?
            .collect::<rusqlite::Result<_>>()?
        };
        tx.execute("DELETE FROM hourly WHERE hour >= ?1", [from])?;
        let mut groups: BTreeMap<(u32, &str, String), Vec<&Row>> = BTreeMap::new();
        for row in &rows {
            for dim in DIMS {
                let key = match *dim {
                    "all" => Some(String::new()),
                    "path" => Some(if row.failed { "failed".into() } else { row.path.clone().unwrap_or_default() }),
                    "relay" => row.relay.clone(),
                    "version" => Some(row.version.clone()),
                    _ => Some(row.nat.clone()),
                };
                if let Some(key) = key {
                    groups.entry((row.hour, dim, key)).or_default().push(row);
                }
            }
        }
        for ((hour, dim, key), rows) in groups {
            let h = figures(hour, dim, &key, &rows);
            tx.execute(
                "INSERT INTO hourly VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
                params![h.hour, h.dim, h.key, h.probes, h.failures, h.reporters, h.connect_med, h.connect_p90, h.rtt_med, h.rtt_p90, h.loss, h.kbps_med, h.punched, h.relayed],
            )?;
        }
        let old = now_hour.saturating_sub(KEEP_RAW_HOURS);
        tx.execute("DELETE FROM probes WHERE hour < ?1", [old])?;
        tx.execute("DELETE FROM reports WHERE hour < ?1", [old])?;
        tx.commit()
    }

    /// Hourly figures of `dim` from `from` on, oldest first.
    pub fn hourly(&self, dim: &str, from: u32) -> rusqlite::Result<Vec<Hourly>> {
        let db = self.db();
        let mut q = db.prepare("SELECT * FROM hourly WHERE dim = ?1 AND hour >= ?2 ORDER BY hour, key")?;
        let rows = q.query_map(params![dim, from], |r| {
            Ok(Hourly {
                hour: r.get(0)?,
                dim: r.get(1)?,
                key: r.get(2)?,
                probes: r.get(3)?,
                failures: r.get(4)?,
                reporters: r.get(5)?,
                connect_med: r.get(6)?,
                connect_p90: r.get(7)?,
                rtt_med: r.get(8)?,
                rtt_p90: r.get(9)?,
                loss: r.get(10)?,
                kbps_med: r.get(11)?,
                punched: r.get(12)?,
                relayed: r.get(13)?,
            })
        })?;
        let rows: Vec<Hourly> = rows.collect::<rusqlite::Result<_>>()?;
        // A build few nodes run would point at them.
        Ok(rows.into_iter().filter(|h| h.dim != "version" || h.reporters >= MIN_REPORTERS).collect())
    }

    /// Reports received since `since` (Unix seconds).
    pub fn reports_since(&self, since: u64) -> rusqlite::Result<u64> {
        self.db().query_row("SELECT COUNT(*) FROM reports WHERE received >= ?1", [since as i64], |r| r.get::<_, i64>(0)).map(|n| n as u64)
    }

    #[cfg(test)]
    pub fn has_report(&self, digest: &[u8; 32]) -> bool {
        self.db().query_row("SELECT 1 FROM reports WHERE digest = ?1", [&digest[..]], |_| Ok(())).is_ok()
    }
}

struct Row {
    hour: u32,
    reporter: Vec<u8>,
    version: String,
    nat: String,
    path: Option<String>,
    relay: Option<String>,
    connect: Option<f64>,
    rtt_med: Option<f64>,
    rtt_p90: Option<f64>,
    loss: Option<f64>,
    kbps: Option<f64>,
    failed: bool,
}

/// The `q` quantile (nearest rank) of the values present.
fn quantile(values: impl Iterator<Item = Option<f64>>, q: f64) -> Option<f64> {
    let mut v: Vec<f64> = values.flatten().collect();
    if v.is_empty() {
        return None;
    }
    v.sort_by(f64::total_cmp);
    Some(v[((v.len() - 1) as f64 * q).round() as usize])
}

fn figures(hour: u32, dim: &str, key: &str, rows: &[&Row]) -> Hourly {
    let ok: Vec<&&Row> = rows.iter().filter(|r| !r.failed).collect();
    let losses: Vec<f64> = ok.iter().filter_map(|r| r.loss).collect();
    Hourly {
        hour,
        dim: dim.into(),
        key: key.into(),
        probes: rows.len() as u32,
        failures: rows.iter().filter(|r| r.failed).count() as u32,
        reporters: rows.iter().map(|r| &r.reporter).collect::<HashSet<_>>().len() as u32,
        connect_med: quantile(ok.iter().map(|r| r.connect), 0.5),
        connect_p90: quantile(ok.iter().map(|r| r.connect), 0.9),
        rtt_med: quantile(ok.iter().map(|r| r.rtt_med), 0.5),
        // The p90 of the probes' own p90s: how bad the worse paths get.
        rtt_p90: quantile(ok.iter().map(|r| r.rtt_p90), 0.9),
        loss: (!losses.is_empty()).then(|| losses.iter().sum::<f64>() / losses.len() as f64),
        kbps_med: quantile(ok.iter().map(|r| r.kbps), 0.5),
        punched: ok.iter().filter(|r| r.path.as_deref() == Some("punched")).count() as u32,
        relayed: ok.iter().filter(|r| r.path.as_deref() == Some("relayed")).count() as u32,
    }
}
