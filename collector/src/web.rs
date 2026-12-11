//! Dashboards: static pages with SVG charts drawn here, and `/api/hourly` as JSON.

use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::Arc;

use axum::extract::{Query, State};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde::Deserialize;

use crate::store::Hourly;
use crate::{now_secs, App};

pub fn router(app: Arc<App>) -> Router {
    Router::new()
        .route("/", get(overview))
        .route("/relays", get(relays))
        .route("/versions", get(versions))
        .route("/api/hourly", get(api))
        .with_state(app)
}

#[derive(Deserialize)]
pub struct Range {
    /// How many days back [default: 7, at most 365].
    days: Option<u32>,
    dim: Option<String>,
}

impl Range {
    fn days(&self) -> u32 {
        self.days.unwrap_or(7).clamp(1, 365)
    }

    fn first_hour(&self) -> u32 {
        ((now_secs() / 3600) as u32).saturating_sub(self.days() * 24)
    }
}

fn error(e: rusqlite::Error) -> Response {
    tracing::error!(error = %e, "query failed");
    (axum::http::StatusCode::INTERNAL_SERVER_ERROR, "query failed").into_response()
}

async fn api(State(app): State<Arc<App>>, Query(range): Query<Range>) -> Response {
    let dim = range.dim.clone().unwrap_or_else(|| "all".into());
    if !crate::store::DIMS.contains(&dim.as_str()) {
        return (axum::http::StatusCode::BAD_REQUEST, format!("dim is one of {:?}", crate::store::DIMS)).into_response();
    }
    match app.store.hourly(&dim, range.first_hour()) {
        Ok(rows) => Json(rows).into_response(),
        Err(e) => error(e),
    }
}

fn escape(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&quot;")
}

const COLORS: &[&str] = &["#34d399", "#60a5fa", "#fbbf24", "#f472b6", "#a78bfa", "#fb7185", "#2dd4bf", "#e5e5e5"];

/// A line chart: one line per series of (hour, value), x from `from` to now.
fn chart(title: &str, unit: &str, from: u32, series: &[(String, Vec<(u32, f64)>)]) -> String {
    let (w, h, left, bottom, top) = (900.0, 220.0, 56.0, 24.0, 12.0);
    let to = (now_secs() / 3600) as u32;
    let max = series.iter().flat_map(|(_, s)| s.iter().map(|(_, v)| *v)).fold(0.0_f64, f64::max);
    let mut svg = format!("<figure><figcaption>{}</figcaption>", escape(title));
    if max <= 0.0 {
        svg += "<p class=empty>No data yet.</p></figure>";
        return svg;
    }
    let max = max * 1.1;
    let x = |hour: u32| left + (w - left - 8.0) * f64::from(hour.saturating_sub(from)) / f64::from((to - from).max(1));
    let y = |v: f64| top + (h - top - bottom) * (1.0 - v / max);
    let _ = write!(svg, "<svg viewBox='0 0 {w} {h}' role=img aria-label='{}'>", escape(title));
    for i in 0..=4 {
        let v = max * f64::from(i) / 4.0;
        let _ = write!(svg, "<line x1={left} x2={} y1={y} y2={y} class=grid /><text x={} y={} class=axis text-anchor=end>{}{}</text>", w - 8.0, left - 6.0, y(v) + 4.0, fmt(v), unit, y = y(v));
    }
    let days = (to - from) / 24;
    for d in 0..=days {
        let hour = from + d * 24;
        let _ = write!(svg, "<text x={} y={} class=axis text-anchor=middle>{}</text>", x(hour), h - 6.0, day_label(hour));
    }
    for (i, (_, points)) in series.iter().enumerate() {
        let color = COLORS[i % COLORS.len()];
        // A gap of more than two hours breaks the line.
        let mut d = String::new();
        let mut last: Option<u32> = None;
        for (hour, v) in points {
            let cmd = if last.is_some_and(|l| hour - l <= 2) { 'L' } else { 'M' };
            let _ = write!(d, "{cmd}{:.1},{:.1}", x(*hour), y(*v));
            last = Some(*hour);
        }
        let _ = write!(svg, "<path d='{d}' stroke='{color}' fill=none stroke-width=1.5 />");
        if points.len() == 1 {
            let (hour, v) = points[0];
            let _ = write!(svg, "<circle cx={:.1} cy={:.1} r=2.5 fill='{color}' />", x(hour), y(v));
        }
    }
    svg += "</svg><div class=legend>";
    for (i, (name, _)) in series.iter().enumerate() {
        let _ = write!(svg, "<span><i style='background:{}'></i>{}</span>", COLORS[i % COLORS.len()], escape(name));
    }
    svg += "</div></figure>";
    svg
}

fn fmt(v: f64) -> String {
    if v >= 10.0 { format!("{v:.0}") } else { format!("{v:.1}") }
}

fn day_label(hour: u32) -> String {
    // Days since the epoch → a calendar date (UTC), without a date library.
    let (_, m, d) = civil(i64::from(hour / 24));
    format!("{d:02}.{m:02}.")
}

/// Howard Hinnant's days-to-civil.
fn civil(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

/// One series per key of `rows`, of `value`.
fn series_by_key(rows: &[Hourly], value: impl Fn(&Hourly) -> Option<f64>) -> Vec<(String, Vec<(u32, f64)>)> {
    let mut by: BTreeMap<String, Vec<(u32, f64)>> = BTreeMap::new();
    for r in rows {
        if let Some(v) = value(r) {
            by.entry(if r.key.is_empty() { "all".into() } else { r.key.clone() }).or_default().push((r.hour, v));
        }
    }
    by.into_iter().collect()
}

fn page(title: &str, body: &str, days: u32, onion: Option<&str>) -> Html<String> {
    let nav = ["/", "/relays", "/versions"]
        .iter()
        .zip(["Overview", "Relays", "Builds"])
        .map(|(href, name)| format!("<a href='{href}?days={days}'>{name}</a>"))
        .collect::<Vec<_>>()
        .join(" · ");
    let ranges = [1, 7, 30, 90].iter().map(|d| format!("<a href='?days={d}'{}>{d} d</a>", if *d == days { " class=on" } else { "" })).collect::<Vec<_>>().join(" ");
    let onion = onion.map(|o| format!("<p class=muted>Reports go to <code>{}</code>, port 7701.</p>", escape(o))).unwrap_or_default();
    Html(format!(
        "<!DOCTYPE html><html lang=en><head><meta charset=utf-8><meta name=viewport content='width=device-width, initial-scale=1'>\
<title>{title} · libp2p-rtc lag</title><style>{CSS}</style></head><body><header><h1>libp2p-rtc lag</h1><nav>{nav}</nav><span class=ranges>{ranges}</span></header><main>\
<p class=muted>Every node probes two random peers every 15 minutes and reports hourly, anonymously, over Tor: no peer ids, no addresses, times by the hour \
(<a href='https://free-network.github.io/libp2p-rtc/protocol.html#lag-reports'>what is sent</a>). Times are UTC.</p>{body}{onion}</main></body></html>",
        title = escape(title)
    ))
}

const CSS: &str = "body{margin:0;background:#0a0a0a;color:#d4d4d4;font:14px system-ui,sans-serif}header{display:flex;flex-wrap:wrap;gap:.5rem 1.5rem;align-items:baseline;padding:1rem 1.5rem;border-bottom:1px solid #262626}\
h1{font-size:16px;margin:0}a{color:#60a5fa}.ranges a{margin-left:.4rem;color:#a3a3a3}.ranges a.on{color:#f5f5f5;font-weight:600}main{max-width:960px;padding:1rem 1.5rem 3rem}\
.muted{color:#737373;font-size:12px}.cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:.75rem;margin:1rem 0}.card{border:1px solid #262626;border-radius:6px;padding:.75rem}\
.card b{display:block;font-size:20px;color:#f5f5f5;font-weight:500}figure{margin:1.5rem 0}figcaption{font-size:12px;text-transform:uppercase;letter-spacing:.05em;color:#a3a3a3;margin-bottom:.4rem}\
svg{width:100%;height:auto;border:1px solid #262626;border-radius:6px}.grid{stroke:#262626}.axis{fill:#737373;font-size:11px}.legend{font-size:12px;margin-top:.3rem}\
.legend span{margin-right:1rem}.legend i{display:inline-block;width:10px;height:10px;border-radius:2px;margin-right:.3rem}.empty{color:#737373}table{width:100%;border-collapse:collapse;margin:1rem 0}\
th,td{text-align:left;padding:.35rem .5rem;border-bottom:1px solid #262626}th{color:#a3a3a3;font-weight:500;font-size:12px}code{font-size:12px}";

fn ms(v: Option<f64>) -> String {
    v.map_or("–".into(), |v| format!("{v:.0} ms"))
}

fn pct(part: u32, whole: u32) -> String {
    if whole == 0 { "–".into() } else { format!("{:.0} %", 100.0 * f64::from(part) / f64::from(whole)) }
}

/// Figures over many hours: sums, and medians averaged weighted by probes (an approximation).
struct Totals {
    probes: u32,
    failures: u32,
    punched: u32,
    relayed: u32,
    connect: Option<f64>,
    rtt: Option<f64>,
    rtt_p90: Option<f64>,
}

fn totals<'a>(rows: impl Iterator<Item = &'a Hourly>) -> Totals {
    let rows: Vec<&Hourly> = rows.collect();
    let weighted = |f: fn(&Hourly) -> Option<f64>| {
        let (sum, n) = rows.iter().filter_map(|r| f(r).map(|v| (v * f64::from(r.probes - r.failures), r.probes - r.failures))).fold((0.0, 0), |(s, n), (v, k)| (s + v, n + k));
        (n > 0).then(|| sum / f64::from(n))
    };
    Totals {
        probes: rows.iter().map(|r| r.probes).sum(),
        failures: rows.iter().map(|r| r.failures).sum(),
        punched: rows.iter().map(|r| r.punched).sum(),
        relayed: rows.iter().map(|r| r.relayed).sum(),
        connect: weighted(|r| r.connect_med),
        rtt: weighted(|r| r.rtt_med),
        rtt_p90: weighted(|r| r.rtt_p90),
    }
}

async fn overview(State(app): State<Arc<App>>, Query(range): Query<Range>) -> Response {
    let from = range.first_hour();
    let (all, paths) = match (app.store.hourly("all", from), app.store.hourly("path", from)) {
        (Ok(a), Ok(p)) => (a, p),
        (Err(e), _) | (_, Err(e)) => return error(e),
    };
    let day = ((now_secs() / 3600) as u32).saturating_sub(24);
    let t = totals(all.iter().filter(|r| r.hour >= day));
    let reports = app.store.reports_since(now_secs() - 86_400).unwrap_or(0);
    let refused: u64 = app.refused.lock().unwrap_or_else(|e| e.into_inner()).values().sum();
    let mut body = format!(
        "<div class=cards><div class=card>Reports, 24 h<b>{reports}</b></div><div class=card>Probes, 24 h<b>{}</b></div>\
<div class=card>Failed<b>{}</b></div><div class=card>Hole punching worked<b>{}</b></div><div class=card>RTT (median)<b>{}</b></div>\
<div class=card>Refused reports<b>{refused}</b></div></div>",
        t.probes,
        pct(t.failures, t.probes),
        pct(t.punched, t.punched + t.relayed),
        ms(t.rtt)
    );
    let measured: Vec<Hourly> = paths.iter().filter(|r| r.key != "failed").cloned().collect();
    body += &chart("Round-trip time by path (median)", " ms", from, &series_by_key(&measured, |r| r.rtt_med));
    body += &chart("Round-trip time by path (p90)", " ms", from, &series_by_key(&measured, |r| r.rtt_p90));
    body += &chart("Connect time by path (median)", " ms", from, &series_by_key(&measured, |r| r.connect_med));
    let punch: Vec<(u32, f64)> = all.iter().filter(|r| r.punched + r.relayed > 0).map(|r| (r.hour, 100.0 * f64::from(r.punched) / f64::from(r.punched + r.relayed))).collect();
    body += &chart("Hole punching worked (of relayed starts)", " %", from, &[("punched".into(), punch)]);
    body += &chart("Probes per hour by outcome", "", from, &series_by_key(&paths, |r| Some(f64::from(r.probes))));
    page("Overview", &body, range.days(), app.onion.as_deref()).into_response()
}

fn table(title: &str, key_name: &str, rows: &[Hourly]) -> String {
    let mut by: BTreeMap<&str, Vec<&Hourly>> = BTreeMap::new();
    for r in rows {
        by.entry(&r.key).or_default().push(r);
    }
    if by.is_empty() {
        return format!("<h2>{}</h2><p class=empty>No data yet.</p>", escape(title));
    }
    let mut ranked: Vec<(&str, Totals)> = by.into_iter().map(|(k, rs)| (k, totals(rs.into_iter()))).collect();
    ranked.sort_by_key(|(_, t)| std::cmp::Reverse(t.probes));
    let mut html = format!("<table><thead><tr><th>{key_name}</th><th>Probes</th><th>Failed</th><th>Punched</th><th>Connect</th><th>RTT</th><th>RTT p90</th></tr></thead><tbody>");
    for (key, t) in ranked {
        let _ = write!(
            html,
            "<tr><td><code>{}</code></td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>",
            escape(key),
            t.probes,
            pct(t.failures, t.probes),
            pct(t.punched, t.punched + t.relayed),
            ms(t.connect),
            ms(t.rtt),
            ms(t.rtt_p90)
        );
    }
    html + "</tbody></table>"
}

async fn relays(State(app): State<Arc<App>>, Query(range): Query<Range>) -> Response {
    let from = range.first_hour();
    let rows = match app.store.hourly("relay", from) {
        Ok(rows) => rows,
        Err(e) => return error(e),
    };
    let mut body = "<p class=muted>Probes that started through a relay, by relay. \"Punched\": hole punching then found a direct path.</p>".to_owned();
    body += &table("Relays", "Relay", &rows);
    body += &chart("Round-trip time through each relay (median)", " ms", from, &series_by_key(&rows, |r| r.rtt_med));
    page("Relays", &body, range.days(), app.onion.as_deref()).into_response()
}

async fn versions(State(app): State<Arc<App>>, Query(range): Query<Range>) -> Response {
    let from = range.first_hour();
    let (rows, nats) = match (app.store.hourly("version", from), app.store.hourly("nat", from)) {
        (Ok(v), Ok(n)) => (v, n),
        (Err(e), _) | (_, Err(e)) => return error(e),
    };
    let mut body = format!("<p class=muted>By the reporting node's build (only hours where at least {} nodes ran it), and by its NAT.</p>", crate::store::MIN_REPORTERS);
    body += &table("Builds", "Build", &rows);
    body += &chart("Round-trip time by build (median)", " ms", from, &series_by_key(&rows, |r| r.rtt_med));
    body += &table("NAT", "Reporter's NAT", &nats);
    page("Builds", &body, range.days(), app.onion.as_deref()).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dates_and_empty_charts() {
        assert_eq!(civil(0), (1970, 1, 1));
        assert_eq!(civil(20_433), (2025, 12, 11));
        assert!(chart("x", " ms", 0, &[]).contains("No data yet"));
        let drawn = chart("x", " ms", 100, &[("direct".into(), vec![(100, 20.0), (101, 30.0)])]);
        assert!(drawn.contains("<path d='M") && drawn.contains("direct"));
    }
}
