//! The report a run leaves behind: `index.html` (one self-contained page), `report.json`, and
//! one paste-ready `findings/<signature>.md` per bug.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;

use serde_json::{Value, json};

use crate::check::{Finding, NodeInfo, Timeline};

/// Instances shown in full per finding; the rest are listed.
const DETAILED: usize = 3;
/// Journal lines around an instance, per node.
const JOURNAL_LINES: usize = 40;

pub fn replay_command(timeline: &Timeline) -> String {
    let mut cmd = format!("CHAOS_SEED={} nix run .#chaos", timeline.seed);
    if let Some(s) = &timeline.scenario {
        let _ = write!(cmd, " -- --scenario {s}");
    }
    if let Some(only) = &timeline.only {
        let _ = write!(cmd, "{} --only {}", if timeline.scenario.is_some() { "" } else { " --" }, only.join(","));
    }
    cmd
}

#[allow(clippy::too_many_arguments)]
pub fn write(out: &Path, dir: &Path, timeline: &Timeline, nodes: &BTreeMap<String, NodeInfo>, findings: &[Finding], health: &serde_json::Map<String, Value>, regressions: &[String]) -> Result<(), String> {
    std::fs::create_dir_all(out.join("findings")).map_err(|e| e.to_string())?;
    let verdict = if findings.is_empty() { "pass" } else { "fail" };
    let replay = replay_command(timeline);
    let report = json!({
        "verdict": verdict,
        "replay": replay,
        "timeline": timeline,
        "nodes": nodes,
        "findings": findings,
        "health": health,
        "regressions": regressions,
    });
    std::fs::write(out.join("report.json"), serde_json::to_vec_pretty(&report).unwrap()).map_err(|e| e.to_string())?;
    let records = Records::load(dir);
    for f in findings {
        std::fs::write(out.join("findings").join(format!("{}.md", f.signature)), markdown(f, timeline, nodes, &replay)).map_err(|e| e.to_string())?;
    }
    std::fs::write(out.join("index.html"), html(dir, timeline, nodes, findings, health, regressions, &replay, verdict, &records)).map_err(|e| e.to_string())?;
    // A line for CI's step summary.
    std::fs::write(out.join("summary.md"), summary(findings, regressions, verdict, &replay)).map_err(|e| e.to_string())?;
    Ok(())
}

fn class(nodes: &BTreeMap<String, NodeInfo>, n: &str) -> String {
    nodes.get(n).map_or_else(|| "?".to_owned(), |i| if i.browser { format!("browser, {}", i.class) } else { i.class.clone() })
}

fn faults_of<'a>(timeline: &'a Timeline, ids: &[String]) -> Vec<&'a crate::check::Fault> {
    timeline.faults.iter().filter(|f| ids.contains(&f.id)).collect()
}

fn summary(findings: &[Finding], regressions: &[String], verdict: &str, replay: &str) -> String {
    let mut s = format!("## Chaos lab: {verdict}\n\nReplay: `{replay}`\n\n");
    for f in findings {
        let repro = f.repro.as_ref().and_then(|r| r["reproduced"].as_str()).unwrap_or("not rerun");
        let _ = writeln!(s, "- **{}** ({}; {} instance(s), {repro}): `{}`", f.title, f.invariant, f.instances.len(), f.signature);
    }
    if !regressions.is_empty() {
        let _ = writeln!(s, "\nHealth regressions against the previous run:");
        for r in regressions {
            let _ = writeln!(s, "- {r}");
        }
    }
    s
}

fn markdown(f: &Finding, timeline: &Timeline, nodes: &BTreeMap<String, NodeInfo>, replay: &str) -> String {
    let mut s = format!("# Chaos lab: {}\n\n", f.title);
    let _ = writeln!(s, "- Invariant: `{}`", f.invariant);
    let _ = writeln!(s, "- Signature: `{}`", f.signature);
    let _ = writeln!(s, "- Faults around it: {}", if f.fault_kinds.is_empty() { "none".to_owned() } else { f.fault_kinds.join(", ") });
    let _ = writeln!(s, "- Instances: {}", f.instances.len());
    let _ = writeln!(s, "- Commit: `{}`, seed `{}`", timeline.commit, timeline.seed);
    if let Some(repro) = &f.repro {
        let _ = writeln!(s, "- Reproduced: {}", repro["reproduced"].as_str().unwrap_or("?"));
        if let Some(only) = repro["only"].as_array() {
            let ids: Vec<&str> = only.iter().filter_map(Value::as_str).collect();
            let _ = writeln!(s, "- Shrunk to faults: {}", if ids.is_empty() { "none (it happens without faults)".to_owned() } else { ids.join(", ") });
        }
    }
    let _ = writeln!(s, "\nReplay:\n\n```sh\n{replay}\n```\n\n## Instances\n");
    for i in f.instances.iter().take(20) {
        let who: Vec<String> = i.nodes.iter().map(|n| format!("{n} ({})", class(nodes, n))).collect();
        let _ = writeln!(s, "- +{} s, {}: {}", (i.at.saturating_sub(timeline.started)) / 1000, who.join(" → "), i.detail);
        for fault in faults_of(timeline, &i.faults) {
            let _ = writeln!(s, "  - fault `{}` {} on {} from +{} s to +{} s {}", fault.id, fault.kind, fault.targets.join(","), (fault.start.saturating_sub(timeline.started)) / 1000, (fault.end.saturating_sub(timeline.started)) / 1000, fault.note);
        }
    }
    if f.instances.len() > 20 {
        let _ = writeln!(s, "- … and {} more (report.json)", f.instances.len() - 20);
    }
    if let Some(scenario) = f.repro.as_ref().and_then(|r| r.get("scenario")) {
        let _ = writeln!(s, "\n## Shrunk scenario\n\nSave as `nix/chaos/scenarios/<name>.json` to keep it as a regression test:\n\n```json\n{}\n```", serde_json::to_string_pretty(scenario).unwrap());
    }
    s
}

/// (time, seq).
type Point = (u64, u64);

/// Every agent's records, for the charts.
struct Records(BTreeMap<String, Vec<Value>>);

impl Records {
    fn load(dir: &Path) -> Records {
        let mut all = BTreeMap::new();
        if let Ok(entries) = std::fs::read_dir(dir.join("agents")) {
            for e in entries.flatten() {
                let path = e.path();
                let name = path.file_stem().and_then(|s| s.to_str()).unwrap_or_default().to_owned();
                let records = std::fs::read_to_string(&path).unwrap_or_default().lines().filter_map(|l| serde_json::from_str(l).ok()).collect();
                all.insert(name, records);
            }
        }
        Records(all)
    }

    /// (time, seq) of sends and receives under `uid`.
    fn points(&self, uid: &str) -> (Vec<Point>, Vec<Point>) {
        let (mut sent, mut received) = (Vec::new(), Vec::new());
        for r in self.0.values().flatten().filter(|r| r["uid"] == uid) {
            let point = (r["t"].as_u64().unwrap_or(0), r["seq"].as_u64().unwrap_or(0));
            match r["ev"].as_str() {
                Some("send") => sent.push(point),
                Some("recv") => received.push(point),
                _ => {}
            }
        }
        (sent, received)
    }

    /// The agent's records around `at` about `uid` (or all channel events if none).
    fn around(&self, agent: &str, at: u64, uid: Option<&str>) -> Vec<&Value> {
        self.0
            .get(agent)
            .into_iter()
            .flatten()
            .filter(|r| r["t"].as_u64().is_some_and(|t| t + 30_000 >= at && t <= at + 30_000))
            .filter(|r| match uid {
                Some(uid) => r["uid"] == uid || r["uids"]["send"] == uid || r["uids"]["recv"] == uid,
                None => !matches!(r["ev"].as_str(), Some("send" | "recv" | "frame" | "flow")),
            })
            .take(30)
            .collect()
    }
}

fn esc(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;")
}

/// Journal lines (`journalctl -o short-unix`) within ±30 s of `at`.
fn journal(dir: &Path, node: &str, at: u64) -> Vec<String> {
    let text = std::fs::read_to_string(dir.join("journals").join(format!("{node}.log"))).unwrap_or_default();
    let lines: Vec<&str> = text
        .lines()
        .filter(|l| {
            let secs: f64 = l.split_whitespace().next().and_then(|t| t.parse().ok()).unwrap_or(0.0);
            let ms = (secs * 1000.0) as u64;
            ms + 30_000 >= at && ms <= at + 30_000
        })
        .collect();
    lines[lines.len().saturating_sub(JOURNAL_LINES)..].iter().map(|l| (*l).to_owned()).collect()
}

/// Sent and received seq over time, with the faults as bands.
fn chart(timeline: &Timeline, sent: &[(u64, u64)], received: &[(u64, u64)], at: u64) -> String {
    let (w, h, pad) = (860.0, 220.0, 36.0);
    let all: Vec<&(u64, u64)> = sent.iter().chain(received).collect();
    let from = all.iter().map(|p| p.0).min().unwrap_or(at).max(at.saturating_sub(120_000));
    let to = all.iter().map(|p| p.0).max().unwrap_or(at).min(at + 120_000).max(from + 1000);
    let max_seq = all.iter().filter(|p| (from..=to).contains(&p.0)).map(|p| p.1).max().unwrap_or(1).max(1) as f64;
    let min_seq = all.iter().filter(|p| (from..=to).contains(&p.0)).map(|p| p.1).min().unwrap_or(0) as f64;
    let x = |t: u64| pad + (t.saturating_sub(from)) as f64 / (to - from) as f64 * (w - 2.0 * pad);
    let y = |s: u64| h - pad - (s as f64 - min_seq) / (max_seq - min_seq).max(1.0) * (h - 2.0 * pad);
    let mut svg = format!(r##"<svg viewBox="0 0 {w} {h}" width="{w}" height="{h}" role="img" aria-label="sent and received sequence numbers over time"><rect width="{w}" height="{h}" fill="#fff"/>"##);
    for f in timeline.faults.iter().filter(|f| f.start <= to && f.end >= from) {
        let (x0, x1) = (x(f.start.max(from)), x(f.end.min(to)));
        let _ = write!(svg, r##"<rect x="{x0:.1}" y="{pad}" width="{:.1}" height="{:.1}" fill="#f4c7a1" opacity="0.5"/><text x="{x0:.1}" y="{:.1}" font-size="10" fill="#8a4b14">{} {}</text>"##, (x1 - x0).max(1.0), h - 2.0 * pad, pad - 4.0, esc(&f.id), esc(&f.kind));
    }
    let _ = write!(svg, r##"<line x1="{:.1}" x2="{:.1}" y1="{pad}" y2="{:.1}" stroke="#b00020" stroke-dasharray="4 3"/>"##, x(at), x(at), h - pad);
    for (points, color) in [(sent, "#3b6fb6"), (received, "#2e8b57")] {
        for p in points.iter().filter(|p| (from..=to).contains(&p.0)) {
            let _ = write!(svg, r#"<circle cx="{:.1}" cy="{:.1}" r="2" fill="{color}"/>"#, x(p.0), y(p.1));
        }
    }
    let _ = write!(
        svg,
        r##"<text x="{pad}" y="{:.1}" font-size="11" fill="#333">+{} s</text><text x="{:.1}" y="{:.1}" font-size="11" fill="#333" text-anchor="end">+{} s</text><text x="{pad}" y="14" font-size="11" fill="#3b6fb6">● sent</text><text x="{:.1}" y="14" font-size="11" fill="#2e8b57">● received</text><text x="{:.1}" y="14" font-size="11" fill="#b00020">┆ the violation</text></svg>"##,
        h - 8.0,
        from.saturating_sub(timeline.started) / 1000,
        w - pad,
        h - 8.0,
        to.saturating_sub(timeline.started) / 1000,
        pad + 70.0,
        pad + 160.0
    );
    svg
}

#[allow(clippy::too_many_arguments)]
fn html(dir: &Path, timeline: &Timeline, nodes: &BTreeMap<String, NodeInfo>, findings: &[Finding], health: &serde_json::Map<String, Value>, regressions: &[String], replay: &str, verdict: &str, records: &Records) -> String {
    let mut s = String::from(
        r#"<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><title>Chaos lab report</title><style>
body{font:14px/1.45 system-ui,sans-serif;margin:2rem auto;max-width:1000px;color:#1d1d1f;padding:0 1rem}
h1{margin-bottom:.2rem}code,pre{font:12px ui-monospace,monospace;background:#f3f4f6;border-radius:4px}
pre{padding:.6rem;overflow:auto;max-height:24rem}code{padding:1px 4px}
.pass{color:#1a7f37}.fail{color:#b00020}details{border:1px solid #ddd;border-radius:6px;padding:.4rem .8rem;margin:.6rem 0}
summary{cursor:pointer;font-weight:600}table{border-collapse:collapse;margin:.5rem 0}td,th{border:1px solid #ddd;padding:3px 8px;text-align:left;font-size:13px}
.muted{color:#666}</style></head><body>"#,
    );
    let _ = write!(s, r#"<h1>Chaos lab: <span class="{verdict}">{verdict}</span></h1><p class="muted">seed {} · commit <code>{}</code> · {} findings · {} faults</p>"#, timeline.seed, esc(&timeline.commit), findings.len(), timeline.faults.len());
    let _ = write!(s, "<p>Replay: <code>{}</code></p>", esc(replay));
    if health["lab_load"]["overloaded"] == true {
        let top: Vec<String> = health["lab_load"]["cpu_top"].as_array().into_iter().flatten().map(|u| format!("{} {} s", u["unit"].as_str().unwrap_or("?"), u["cpu_s"])).collect();
        let _ = write!(s, r#"<p class="fail">The lab VM was overloaded (load {} on {} cores): {} stall and latency findings in overloaded stretches were left out. Most CPU: {}.</p>"#, health["lab_load"]["peak"], health["lab_load"]["cores"], health["lab_load"]["timing_findings_left_out"], esc(&top.join(", ")));
    }
    if !regressions.is_empty() {
        s.push_str("<h2>Health regressions</h2><ul>");
        for r in regressions {
            let _ = write!(s, "<li>{}</li>", esc(r));
        }
        s.push_str("</ul>");
    }
    s.push_str("<h2>Findings</h2>");
    if findings.is_empty() {
        s.push_str("<p>None: every invariant held.</p>");
    }
    for f in findings {
        let repro = f.repro.as_ref().and_then(|r| r["reproduced"].as_str()).unwrap_or("not rerun");
        let _ = write!(s, r#"<details open><summary>{} <span class="muted">({} instance(s), {})</span></summary><p><code>{}</code> · faults around it: {}</p>"#, esc(&f.title), f.instances.len(), esc(repro), esc(&f.signature), esc(&if f.fault_kinds.is_empty() { "none".to_owned() } else { f.fault_kinds.join(", ") }));
        if let Some(only) = f.repro.as_ref().and_then(|r| r["only"].as_array()) {
            let ids: Vec<&str> = only.iter().filter_map(Value::as_str).collect();
            let _ = write!(s, "<p>Shrunk to faults: <code>{}</code> (scenario in <code>findings/{}.md</code>)</p>", esc(&ids.join(",")), esc(&f.signature));
        }
        for i in f.instances.iter().take(DETAILED) {
            let who: Vec<String> = i.nodes.iter().map(|n| format!("{} ({})", esc(n), esc(&class(nodes, n)))).collect();
            let _ = write!(s, "<h4>+{} s: {} — {}</h4>", i.at.saturating_sub(timeline.started) / 1000, who.join(" → "), esc(&i.detail));
            if !i.faults.is_empty() {
                s.push_str("<table><tr><th>fault</th><th>kind</th><th>targets</th><th>from</th><th>to</th></tr>");
                for fault in faults_of(timeline, &i.faults) {
                    let _ = write!(s, "<tr><td>{}</td><td>{}</td><td>{}</td><td>+{} s</td><td>+{} s</td></tr>", esc(&fault.id), esc(&fault.kind), esc(&fault.targets.join(", ")), fault.start.saturating_sub(timeline.started) / 1000, fault.end.saturating_sub(timeline.started) / 1000);
                }
                s.push_str("</table>");
            }
            if let Some(uid) = &i.uid {
                let (sent, received) = records.points(uid);
                s.push_str(&chart(timeline, &sent, &received, i.at));
            }
            for node in &i.nodes {
                let events = records.around(node, i.at, i.uid.as_deref());
                if !events.is_empty() {
                    let lines: Vec<String> = events.iter().map(|r| format!("+{:>7.1} s {}", r["t"].as_u64().unwrap_or(0).saturating_sub(timeline.started) as f64 / 1000.0, crate::check::describe(r))).collect();
                    let _ = write!(s, "<p>{}'s agent:</p><pre>{}</pre>", esc(node), esc(&lines.join("\n")));
                }
                let lines = journal(dir, node, i.at);
                if !lines.is_empty() {
                    let _ = write!(s, "<p>{}'s journal (±30 s):</p><pre>{}</pre>", esc(node), esc(&lines.join("\n")));
                }
                if dir.join("pcaps").join(format!("{node}.pcap")).exists() {
                    let _ = write!(s, r#"<p>Packets: <a href="raw/pcaps/{0}.pcap">raw/pcaps/{0}.pcap</a></p>"#, esc(node));
                }
            }
        }
        if f.instances.len() > DETAILED {
            s.push_str("<p>More instances:</p><ul>");
            for i in &f.instances[DETAILED..f.instances.len().min(50)] {
                let _ = write!(s, "<li>+{} s {}: {}</li>", i.at.saturating_sub(timeline.started) / 1000, esc(&i.nodes.join(" → ")), esc(&i.detail));
            }
            s.push_str("</ul>");
        }
        s.push_str("</details>");
    }
    s.push_str("<h2>Health</h2>");
    if let Some(opens) = health.get("opens").and_then(Value::as_object) {
        s.push_str("<table><tr><th>from → to</th><th>opened</th><th>failed</th><th>p50</th><th>p95</th></tr>");
        for (key, v) in opens {
            let _ = write!(s, "<tr><td>{}</td><td>{}</td><td>{}</td><td>{} ms</td><td>{} ms</td></tr>", esc(key), v["ok"], v["failed"], v["p50_ms"], v["p95_ms"]);
        }
        s.push_str("</table>");
    }
    let _ = write!(s, "<p>Recovery after a heal: p50 {} ms, p95 {} ms · resumes: {} · mesh: {}/{}</p>", health["recovery"]["p50_ms"], health["recovery"]["p95_ms"], health.get("resumes").cloned().unwrap_or_default(), health["mesh"]["ok"], health["mesh"]["total"]);
    let rest: serde_json::Map<String, Value> = health.iter().filter(|(k, _)| !matches!(k.as_str(), "opens" | "recovery" | "mesh" | "resumes")).map(|(k, v)| (k.clone(), v.clone())).collect();
    let _ = write!(s, "<details><summary>Per node: peaks, memory, latency</summary><pre>{}</pre></details>", esc(&serde_json::to_string_pretty(&rest).unwrap()));
    s.push_str("<h2>Faults</h2><table><tr><th>id</th><th>kind</th><th>targets</th><th>from</th><th>to</th><th>note</th></tr>");
    for f in &timeline.faults {
        let _ = write!(s, "<tr><td>{}</td><td>{}</td><td>{}</td><td>+{} s</td><td>+{} s</td><td>{}</td></tr>", esc(&f.id), esc(&f.kind), esc(&f.targets.join(", ")), f.start.saturating_sub(timeline.started) / 1000, f.end.saturating_sub(timeline.started) / 1000, esc(&f.note));
    }
    s.push_str("</table><h2>Nodes</h2><table><tr><th>node</th><th>class</th><th>NAT</th></tr>");
    for (name, n) in nodes {
        let _ = write!(s, "<tr><td>{}</td><td>{}</td><td>{}</td></tr>", esc(name), esc(&class(nodes, name)), esc(n.nat.as_deref().unwrap_or("-")));
    }
    s.push_str("</table><p class=\"muted\">Raw data: <code>raw/</code> (agent logs, journals, flow samples, packet captures).</p></body></html>");
    s
}
