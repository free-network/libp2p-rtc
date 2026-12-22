//! The oracle: reads a run's records (chaos/schema.md) with the lab's timeline, checks the
//! invariants of plans/chaos-net.md, and writes the report.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// rtc-node's limits (src/channel.rs, src/replicate.rs).
const WINDOW: u64 = 16;
const WINDOW_BYTES: u64 = 4 * 1024 * 1024;
/// What a peer may have unacknowledged: messages, a SKIP before each, FIN.
const MAX_UNREAD: u64 = 2 * WINDOW + 1;

#[derive(Deserialize, Serialize, Clone, Debug)]
pub struct Fault {
    pub id: String,
    pub kind: String,
    pub targets: Vec<String>,
    pub start: u64,
    pub end: u64,
    #[serde(default)]
    pub note: String,
}

#[derive(Deserialize, Serialize, Clone, Debug, Default)]
pub struct Timeline {
    pub seed: u64,
    #[serde(default)]
    pub scenario: Option<String>,
    #[serde(default)]
    pub only: Option<Vec<String>>,
    pub started: u64,
    pub run_until: u64,
    pub drain_until: u64,
    #[serde(default)]
    pub ended: u64,
    #[serde(default)]
    pub faults: Vec<Fault>,
    /// How long after a heal things must move again.
    #[serde(default = "default_t")]
    pub t_ms: u64,
    #[serde(default)]
    pub commit: String,
}

fn default_t() -> u64 {
    30_000
}

#[derive(Deserialize, Serialize, Clone, Debug, Default)]
pub struct NodeInfo {
    /// `relay`, `public`, `cone`, `symmetric`, `cgnat`, `tcponly`, `tor`.
    pub class: String,
    #[serde(default)]
    pub browser: bool,
    #[serde(default)]
    pub slow: bool,
    #[serde(default)]
    pub nat: Option<String>,
}

#[derive(Serialize, Clone, Debug)]
pub struct Instance {
    pub at: u64,
    pub nodes: Vec<String>,
    pub detail: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uid: Option<String>,
    pub faults: Vec<String>,
}

#[derive(Serialize, Clone, Debug)]
pub struct Finding {
    pub signature: String,
    pub invariant: String,
    pub title: String,
    pub fault_kinds: Vec<String>,
    pub instances: Vec<Instance>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repro: Option<Value>,
}

/// One agent's view of one channel or stream.
#[derive(Default)]
struct Chan {
    agent: String,
    kind: String,
    to: String,
    out: bool,
    send_uid: Option<String>,
    records: Vec<Value>,
    end: Option<Value>,
}

struct Run {
    timeline: Timeline,
    nodes: BTreeMap<String, NodeInfo>,
    /// (agent, chan) → the channel.
    chans: BTreeMap<(String, String), Chan>,
    /// Every record per agent, in order.
    agents: BTreeMap<String, Vec<Value>>,
    findings: BTreeMap<String, Finding>,
    health: serde_json::Map<String, Value>,
    /// The lab VM's load average over time, and its cores.
    load: Vec<(u64, f64)>,
    cores: u64,
    /// Timing findings left out because the lab itself was overloaded then.
    suppressed: std::cell::Cell<u64>,
}

fn t(v: &Value) -> u64 {
    v["t"].as_u64().unwrap_or(0)
}

fn read_jsonl(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path).unwrap_or_default().lines().filter_map(|l| serde_json::from_str(l).ok()).collect()
}

pub fn run(dir: &Path, out: &Path, previous: Option<&Path>, repro: Option<&Path>) -> Result<bool, String> {
    let timeline: Timeline = serde_json::from_slice(&std::fs::read(dir.join("timeline.json")).map_err(|e| format!("timeline.json: {e}"))?).map_err(|e| e.to_string())?;
    let nodes: BTreeMap<String, NodeInfo> = std::fs::read(dir.join("nodes.json")).ok().and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or_default();
    let mut run = Run { timeline, nodes, chans: BTreeMap::new(), agents: BTreeMap::new(), findings: BTreeMap::new(), health: serde_json::Map::new(), load: Vec::new(), cores: 0, suppressed: std::cell::Cell::new(0) };
    for r in read_jsonl(&dir.join("mem.jsonl")) {
        if let Some(load) = r["load"].as_f64() {
            run.load.push((t(&r), load));
            run.cores = r["cores"].as_u64().unwrap_or(run.cores);
        }
    }
    for entry in std::fs::read_dir(dir.join("agents")).map_err(|e| format!("agents/: {e}"))? {
        let path = entry.map_err(|e| e.to_string())?.path();
        let Some(name) = path.file_stem().and_then(|s| s.to_str()).map(str::to_owned) else { continue };
        run.agents.insert(name, read_jsonl(&path));
    }
    run.index();
    run.check_reliable();
    run.check_live();
    run.check_raw();
    run.check_subscriptions();
    run.check_flow();
    run.check_agents();
    run.check_lab(dir);
    run.health();
    if let Some(repro) = repro.and_then(|p| std::fs::read(p).ok()).and_then(|b| serde_json::from_slice::<HashMap<String, Value>>(&b).ok()) {
        for (sig, info) in repro {
            if let Some(f) = run.findings.get_mut(&sig) {
                f.repro = Some(info);
            }
        }
    }
    let previous = previous.and_then(|p| std::fs::read(p).ok()).and_then(|b| serde_json::from_slice::<Value>(&b).ok());
    let regressions = run.regressions(previous.as_ref());
    crate::report::write(out, dir, &run.timeline, &run.nodes, &run.findings.values().cloned().collect::<Vec<_>>(), &run.health, &regressions)?;
    Ok(run.findings.is_empty())
}

impl Run {
    fn index(&mut self) {
        for (agent, records) in &self.agents {
            for r in records {
                let Some(chan) = r["chan"].as_str() else { continue };
                let c = self.chans.entry((agent.clone(), chan.to_owned())).or_insert_with(|| Chan { agent: agent.clone(), ..Chan::default() });
                match r["ev"].as_str() {
                    Some("open") => {
                        c.kind = r["kind"].as_str().unwrap_or_default().to_owned();
                        c.to = r["to"].as_str().unwrap_or_default().to_owned();
                        c.out = r["out"].as_bool().unwrap_or(false);
                        c.send_uid = r["uid"].as_str().map(str::to_owned);
                    }
                    Some("end") => c.end = Some(r.clone()),
                    _ => {}
                }
                c.records.push(r.clone());
            }
        }
        // A browser page that reloads (a fault) takes its channels with it, unrecorded: their ids
        // start with the page's boot time. They end, with an error, where the next boot begins.
        // Records still on their way to the host are lost too (see `reloaded`).
        for (agent, records) in self.agents.iter().filter(|(a, _)| a.starts_with('b')) {
            let mut boot: Option<&str> = None;
            for r in records {
                let Some(this) = r["chan"].as_str().and_then(|c| c.split(':').next()) else { continue };
                if let Some(old) = boot.filter(|b| *b != this) {
                    let reload = json!({ "ev": "end", "t": t(r), "error": { "code": "reload", "message": "the browser page reloaded" } });
                    for c in self.chans.values_mut().filter(|c| c.agent == *agent && c.end.is_none() && c.records.first().and_then(|f| f["chan"].as_str()).is_some_and(|id| id.split(':').next() == Some(old))) {
                        c.end = Some(reload.clone());
                    }
                }
                boot = Some(this);
            }
        }
    }

    /// What `c` sent: its `send` records but those the SDK then refused (`unsent`, browsers).
    fn sends(c: &Chan) -> Vec<&Value> {
        let unsent: Vec<&Value> = c.records.iter().filter(|r| r["ev"] == "unsent").map(|r| &r["seq"]).collect();
        c.records.iter().filter(|r| r["ev"] == "send" && !unsent.contains(&&r["seq"])).collect()
    }

    /// Whether `c` was cut off by its browser page reloading: its last records may be missing.
    fn reloaded(c: &Chan) -> bool {
        c.end.as_ref().is_some_and(|e| e["error"]["code"] == "reload")
    }

    /// Faults active at `at`, or healed less than `after` ms before it.
    fn faults_at(&self, at: u64, after: u64) -> Vec<&Fault> {
        self.timeline.faults.iter().filter(|f| f.start <= at && at <= f.end + after).collect()
    }

    /// Faults overlapping `[from, to]`, each extended by T after its heal.
    fn faults_during(&self, from: u64, to: u64) -> Vec<&Fault> {
        let t = self.timeline.t_ms;
        self.timeline.faults.iter().filter(|f| f.start <= to && from <= f.end + t).collect()
    }

    fn finding(&mut self, invariant: &str, title: &str, mut instance: Instance) {
        let around: Vec<&Fault> = self.faults_at(instance.at, self.timeline.t_ms).into_iter().chain(self.faults_at(instance.at + 30_000, 0)).collect();
        let kinds: BTreeSet<String> = around.iter().map(|f| f.kind.clone()).collect();
        instance.faults = around.iter().map(|f| f.id.clone()).collect::<BTreeSet<_>>().into_iter().collect();
        let fault_kinds: Vec<String> = kinds.into_iter().collect();
        let signature = format!("{invariant}--{}", if fault_kinds.is_empty() { "no-fault".to_owned() } else { fault_kinds.join("+") });
        let f = self.findings.entry(signature.clone()).or_insert_with(|| Finding {
            signature,
            invariant: invariant.to_owned(),
            title: title.to_owned(),
            fault_kinds,
            instances: Vec::new(),
            repro: None,
        });
        f.instances.push(instance);
    }

    fn is_error(end: &Value) -> bool {
        !end["error"].is_null()
    }

    /// Chans of `kind` that sent under `uid` (as the opener or acceptor).
    fn senders(&self, kind: &str) -> Vec<(&(String, String), &Chan)> {
        self.chans.iter().filter(|(_, c)| c.kind == kind && c.send_uid.is_some()).collect()
    }

    /// The chan that received `uid`, if any.
    fn receiver(&self, uid: &str, kind: &str) -> Option<&Chan> {
        self.chans.values().find(|c| c.kind == kind && c.records.iter().any(|r| (r["ev"] == "recv" || r["ev"] == "raw_done") && r["uid"] == uid))
    }

    fn check_reliable(&mut self) {
        let mut found = Vec::new();
        for (_, sender) in self.senders("rel") {
            let uid = sender.send_uid.clone().unwrap();
            let sends = Self::sends(sender);
            if sends.is_empty() {
                continue;
            }
            let receiver = self.receiver(&uid, "rel");
            let recvs: Vec<&Value> = receiver.map(|c| c.records.iter().filter(|r| r["ev"] == "recv" && r["uid"] == uid.as_str()).collect()).unwrap_or_default();
            let nodes = vec![sender.agent.clone(), receiver.map_or_else(|| sender.to.clone(), |c| c.agent.clone())];
            // Order, duplicates, integrity.
            let mut expected = 0u64;
            for r in &recvs {
                let seq = r["seq"].as_u64().unwrap_or(u64::MAX);
                if r["ok"] != true {
                    found.push(("corrupt", "a message arrived corrupted", t(r), nodes.clone(), format!("seq {seq} of {uid} failed its hash"), uid.clone()));
                }
                if seq < expected {
                    found.push(("duplicate", "a message arrived twice or out of order", t(r), nodes.clone(), format!("seq {seq} of {uid} after {}", expected - 1), uid.clone()));
                } else if seq > expected {
                    found.push(("skipped", "messages went missing in the middle of a reliable channel", t(r), nodes.clone(), format!("{uid}: seq {expected}–{} never arrived, then {seq} did", seq - 1), uid.clone()));
                    expected = seq + 1;
                } else {
                    expected += 1;
                }
            }
            let (sent, received) = (sends.len() as u64, recvs.len() as u64);
            let errored = sender.end.as_ref().is_some_and(Self::is_error) || receiver.and_then(|c| c.end.as_ref()).is_some_and(Self::is_error);
            let last_send = t(sends.last().unwrap());
            if received > sent && !Self::reloaded(sender) {
                found.push(("phantom", "more messages arrived than were sent", last_send, nodes.clone(), format!("{uid}: {received} received, {sent} sent"), uid.clone()));
            } else if received < sent && !errored {
                let missing_from = recvs.len();
                let at = t(sends[missing_from]);
                let ends = match (&sender.end, receiver.and_then(|c| c.end.as_ref())) {
                    (None, _) => "the sender's channel never ended".to_owned(),
                    (Some(_), None) if receiver.is_none() => "nothing arrived, and the sender's channel ended cleanly".to_owned(),
                    (Some(_), None) => "the receiver's channel never ended".to_owned(),
                    (Some(_), Some(_)) => "both ends closed without an error".to_owned(),
                };
                found.push(("silent-loss", "messages never arrived and nobody got an error", at, nodes.clone(), format!("{uid}: seq {missing_from}–{} of {sent} never arrived; {ends}", sent - 1), uid.clone()));
            }
            // Liveness: no progress for longer than T while messages were outstanding, outside faults.
            if let Some(stall) = self.stall(&sends, &recvs, &nodes)
                && !self.left_out(stall.0, stall.0 + stall.1)
            {
                found.push(("stall", "a channel stopped moving with no fault to blame", stall.0, nodes.clone(), format!("{uid}: nothing arrived for {} s with {} outstanding", stall.1 / 1000, stall.2), uid.clone()));
            }
            // The SDK refusing a write on a channel that then ended cleanly hid an error.
            if let Some(r) = sender.records.iter().find(|r| r["ev"] == "unsent")
                && !errored
            {
                found.push(("refused-write", "a write was refused on a channel that ended without an error", t(r), nodes.clone(), format!("{uid}: seq {}: {}", r["seq"], r["error"].as_str().unwrap_or_default()), uid.clone()));
            }
            // A channel still open after the drain hangs.
            if sender.end.is_none() {
                found.push(("hang", "a channel never ended after the drain", self.timeline.drain_until, nodes.clone(), format!("{uid}: {sent} sent, {received} received, no `closed`"), uid.clone()));
            }
        }
        for (inv, title, at, nodes, detail, uid) in found {
            self.finding(inv, title, Instance { at, nodes, detail, uid: Some(uid), faults: Vec::new() });
        }
    }

    /// The first stretch of more than T without progress while messages were outstanding, that
    /// no fault (or a slow reader, or a broken session) explains: (when, how long, outstanding).
    fn stall(&self, sends: &[&Value], recvs: &[&Value], nodes: &[String]) -> Option<(u64, u64, u64)> {
        if nodes.iter().any(|n| self.nodes.get(n).is_some_and(|i| i.slow)) {
            return None;
        }
        let limit = self.limit(nodes);
        let mut events: Vec<(u64, i64)> = sends.iter().map(|r| (t(r), 1)).chain(recvs.iter().map(|r| (t(r), -1))).collect();
        events.sort();
        let (mut outstanding, mut since) = (0i64, 0u64);
        for (at, delta) in events {
            if delta < 0 {
                if outstanding > 0 && at - since > limit && self.faults_during(since, at).is_empty() && !self.session_broke(nodes, since, at) {
                    return Some((since, at - since, outstanding as u64));
                }
                since = at;
            } else if outstanding == 0 {
                since = at;
            }
            outstanding += delta;
        }
        None
    }

    /// Whether the lab VM was overloaded (load past twice its cores) at some point in `[from, to]`:
    /// stalls and latency then say more about the lab than about the code.
    fn overloaded(&self, from: u64, to: u64) -> bool {
        let limit = 2.0 * self.cores.max(1) as f64;
        // Samples come every 5 s: take the one just before `from` too.
        let before = self.load.iter().rev().find(|(at, _)| *at <= from);
        before.into_iter().chain(self.load.iter().filter(|(at, _)| (from..=to).contains(at))).any(|(_, load)| *load > limit)
    }

    /// [`Run::overloaded`], counting the finding it leaves out.
    fn left_out(&self, from: u64, to: u64) -> bool {
        let over = self.overloaded(from, to);
        self.suppressed.set(self.suppressed.get() + u64::from(over));
        over
    }

    /// How long `nodes` may go without progress: T, three times that over Tor's slower circuits.
    fn limit(&self, nodes: &[String]) -> u64 {
        let tor = nodes.iter().any(|n| self.nodes.get(n).is_some_and(|i| i.class == "tor"));
        if tor { self.timeline.t_ms * 3 } else { self.timeline.t_ms }
    }

    /// Whether either agent's WebSocket session went down in `[from, to]`.
    fn session_broke(&self, nodes: &[String], from: u64, to: u64) -> bool {
        nodes.iter().filter_map(|n| self.agents.get(n)).any(|records| records.iter().any(|r| r["ev"] == "session" && r["up"] == false && (from..=to).contains(&t(r))))
    }

    fn check_live(&mut self) {
        let mut found = Vec::new();
        let receivers: Vec<&Chan> = self.chans.values().filter(|c| c.kind == "live" && c.records.iter().any(|r| r["ev"] == "recv")).collect();
        for c in receivers {
            let (mut last, mut lost, mut received, mut lost_total) = (None::<u64>, 0u64, 0u64, 0u64);
            let mut uid = String::new();
            for r in &c.records {
                match r["ev"].as_str() {
                    Some("gap") => {
                        lost += r["lost"].as_u64().unwrap_or(0);
                        lost_total += r["lost"].as_u64().unwrap_or(0);
                    }
                    Some("recv") => {
                        received += 1;
                        uid = r["uid"].as_str().unwrap_or_default().to_owned();
                        let seq = r["seq"].as_u64().unwrap_or(u64::MAX);
                        let expected = last.map_or(0, |l| l + 1) + lost;
                        if last.is_some_and(|l| seq <= l) {
                            found.push((t(r), c.agent.clone(), c.to.clone(), format!("{uid}: seq {seq} after {}", last.unwrap()), uid.clone(), "live-order"));
                        } else if seq != expected {
                            found.push((t(r), c.agent.clone(), c.to.clone(), format!("{uid}: seq {seq} where {expected} was due ({lost} reported lost)"), uid.clone(), "live-gap"));
                        }
                        last = Some(seq);
                        lost = 0;
                    }
                    _ => {}
                }
            }
            // A clean end on both sides: every frame arrived or was reported dropped.
            let sender = self.chans.values().find(|s| s.kind == "live" && s.send_uid.as_deref() == Some(uid.as_str()));
            if let (Some(sender), Some(end)) = (sender, &c.end) {
                let sent = Self::sends(sender).len() as u64;
                if !Self::is_error(end) && sender.end.as_ref().is_some_and(|e| !Self::is_error(e)) && received + lost_total != sent {
                    found.push((t(end), c.agent.clone(), c.to.clone(), format!("{uid}: {sent} sent, {received} received, {lost_total} reported dropped"), uid.clone(), "live-gap"));
                }
            }
        }
        for (at, agent, to, detail, uid, inv) in found {
            let title = if inv == "live-order" { "a live channel delivered frames out of order" } else { "a live channel lost frames it didn't report (or reported ones it delivered)" };
            self.finding(inv, title, Instance { at, nodes: vec![to, agent], detail, uid: Some(uid), faults: Vec::new() });
        }
    }

    fn check_raw(&mut self) {
        let mut found = Vec::new();
        for (_, sender) in self.senders("raw") {
            if !sender.out {
                continue;
            }
            let uid = sender.send_uid.clone().unwrap();
            let Some(receiver) = self.receiver(&uid, "raw") else { continue };
            let done = receiver.records.iter().find(|r| r["ev"] == "raw_done");
            let clean = receiver.end.as_ref().is_some_and(|e| !Self::is_error(e));
            match done {
                Some(done) if done["ok"] != true && clean => found.push((t(done), sender.agent.clone(), receiver.agent.clone(), format!("{uid}: {} of {} bytes, cleanly ended", done["bytes"], done["len"]), uid)),
                None if clean && sender.records.iter().any(|r| r["ev"] == "send") => {
                    found.push((t(receiver.end.as_ref().unwrap()), sender.agent.clone(), receiver.agent.clone(), format!("{uid}: no EOF, yet the stream ended cleanly"), uid))
                }
                _ => {}
            }
        }
        for (at, from, to, detail, uid) in found {
            self.finding("raw-truncated", "a raw stream ended cleanly without all its bytes", Instance { at, nodes: vec![from, to], detail, uid: Some(uid), faults: Vec::new() });
        }
    }

    fn check_subscriptions(&mut self) {
        let mut found = Vec::new();
        let mut latencies: BTreeMap<String, Vec<u64>> = BTreeMap::new();
        for c in self.chans.values().filter(|c| c.kind == "sub") {
            let stream = c.to.clone();
            let (mut last, mut lost, mut uid, mut seen_header, mut first_data) = (None::<u64>, 0u64, String::new(), false, true);
            let mut progress: Vec<u64> = Vec::new();
            for r in &c.records {
                match r["ev"].as_str() {
                    Some("gap") => lost += r["lost"].as_u64().unwrap_or(0),
                    Some("frame") if r["header"] == true => {
                        seen_header = true;
                        if r["ok"] != true {
                            found.push((t(r), c.agent.clone(), stream.clone(), "the header isn't the publisher's".to_owned(), "replicate-corrupt"));
                        }
                    }
                    Some("frame") => {
                        progress.push(t(r));
                        if r["ok"] != true {
                            found.push((t(r), c.agent.clone(), stream.clone(), format!("frame {} failed its hash", r["seq"]), "replicate-corrupt"));
                            continue;
                        }
                        if first_data && !seen_header {
                            found.push((t(r), c.agent.clone(), stream.clone(), "a frame came before the header".to_owned(), "replicate-header"));
                        }
                        first_data = false;
                        let frame_uid = r["uid"].as_str().unwrap_or_default().to_owned();
                        let seq = r["seq"].as_u64().unwrap_or(0);
                        if frame_uid != uid {
                            // A new publication (the publisher republished): numbering restarts.
                            uid = frame_uid;
                            last = None;
                            lost = 0;
                        }
                        if last.is_some_and(|l| seq <= l) {
                            found.push((t(r), c.agent.clone(), stream.clone(), format!("seq {seq} after {}", last.unwrap()), "replicate-order"));
                        } else if let Some(l) = last
                            && seq != l + 1 + lost
                        {
                            found.push((t(r), c.agent.clone(), stream.clone(), format!("seq {seq} after {l}, {lost} reported lost"), "replicate-gap"));
                        }
                        last = Some(seq);
                        lost = 0;
                        // Over Tor, latency is Tor's: recorded, not judged.
                        let tor = self.nodes.get(&c.agent).is_some_and(|i| i.class == "tor");
                        if !tor && self.faults_at(t(r), self.timeline.t_ms).is_empty() && !self.overloaded(t(r).saturating_sub(r["lat"].as_u64().unwrap_or(0)), t(r)) {
                            latencies.entry(c.agent.clone()).or_default().push(r["lat"].as_u64().unwrap_or(0));
                        }
                    }
                    _ => {}
                }
            }
            // Liveness: a listener that hears nothing for longer than T while the run goes on.
            let end = c.end.as_ref().map_or(self.timeline.run_until, t).min(self.timeline.run_until);
            let opened = c.records.first().map_or(0, t);
            let mut since = opened;
            let limit = self.limit(&[c.agent.clone(), stream.clone()]);
            for at in progress.into_iter().chain(std::iter::once(end)) {
                if at > since + limit && self.faults_during(since, at).is_empty() && !self.session_broke(std::slice::from_ref(&c.agent), since, at) && !self.left_out(since, at) {
                    found.push((since, c.agent.clone(), stream.clone(), format!("no frame for {} s", (at - since) / 1000), "replicate-stall"));
                    break;
                }
                since = at;
            }
        }
        for (agent, mut lat) in latencies {
            lat.sort_unstable();
            let p99 = lat[(lat.len() * 99 / 100).min(lat.len() - 1)];
            self.health.insert(format!("replicate_p99_ms.{agent}"), p99.into());
            if p99 > 5_000 {
                found.push((self.timeline.run_until, agent.clone(), String::new(), format!("p99 latency {p99} ms outside faults"), "replicate-latency"));
            }
        }
        for (at, agent, stream, detail, inv) in found {
            let title = match inv {
                "replicate-corrupt" => "a subscription delivered a corrupted frame",
                "replicate-header" => "a new subscriber got frames before the header",
                "replicate-order" => "a subscription delivered frames out of order",
                "replicate-gap" => "a subscription lost frames it didn't report",
                "replicate-stall" => "a subscription went quiet with no fault to blame",
                _ => "a subscriber's frames arrived late with no fault to blame",
            };
            let nodes = [stream, agent].into_iter().filter(|n| !n.is_empty()).collect();
            self.finding(inv, title, Instance { at, nodes, detail, uid: None, faults: Vec::new() });
        }
    }

    fn check_flow(&mut self) {
        let mut found = Vec::new();
        let mut leaks = Vec::new();
        let mut peaks: BTreeMap<String, (u64, u64, u64)> = BTreeMap::new();
        for (agent, records) in &self.agents {
            let flows: Vec<&Value> = records.iter().filter(|r| r["ev"] == "flow").collect();
            for r in &flows {
                let flow = &r["flow"];
                let nodes_flows = std::iter::once(flow).chain(flow["sessions"].as_array().into_iter().flatten().map(|s| &s["onion"]).filter(|o| !o.is_null()));
                for node_flow in nodes_flows {
                    for c in node_flow["channels"].as_array().into_iter().flatten() {
                        let n = |k: &str| c[k].as_u64().unwrap_or(0);
                        let peak = peaks.entry(agent.clone()).or_default();
                        *peak = (peak.0.max(n("unacked")), peak.1.max(n("unread")), peak.2);
                        let what = if n("unacked") > WINDOW || n("unacked_bytes") > WINDOW_BYTES {
                            Some(format!("{} unacked, {} bytes", n("unacked"), n("unacked_bytes")))
                        } else if n("latest_queued") > WINDOW {
                            Some(format!("{} live messages queued", n("latest_queued")))
                        } else if n("unread") > MAX_UNREAD {
                            Some(format!("{} frames unread", n("unread")))
                        } else {
                            None
                        };
                        if let Some(what) = what {
                            found.push((t(r), vec![agent.clone()], format!("{} {}: {what}", c["peer"].as_str().unwrap_or("?"), c["protocol"].as_str().unwrap_or("?"))));
                        }
                    }
                    let rep = &node_flow["replicate"];
                    if !rep.is_null() {
                        let n = |v: &Value, k: &str| v[k].as_u64().unwrap_or(0);
                        let peak = peaks.entry(agent.clone()).or_default();
                        peak.2 = peak.2.max(n(rep, "queued_bytes"));
                        if n(rep, "queued_bytes") > n(rep, "max_queued") {
                            found.push((t(r), vec![agent.clone()], format!("replicator queues hold {} of {} bytes", n(rep, "queued_bytes"), n(rep, "max_queued"))));
                        }
                        for s in rep["streams"].as_array().into_iter().flatten() {
                            for sub in s["subscribers"].as_array().into_iter().flatten() {
                                if n(sub, "frames") > n(rep, "queue_frames") || n(sub, "bytes") > n(rep, "queue_bytes") {
                                    found.push((t(r), vec![agent.clone()], format!("a subscriber's queue holds {} frames, {} bytes", n(sub, "frames"), n(sub, "bytes"))));
                                }
                            }
                        }
                    }
                }
                for s in flow["sessions"].as_array().into_iter().flatten() {
                    if s["outQueued"].as_u64() > s["outQueue"].as_u64() {
                        found.push((t(r), vec![agent.clone()], format!("a session's WebSocket queue holds {}", s["outQueued"])));
                    }
                }
            }
            // Leaks: once everything is closed, only other agents' late mesh checks may remain.
            if let Some(last) = flows.iter().rev().find(|r| r["last"] == true) {
                let left: Vec<String> = last["flow"]["channels"].as_array().into_iter().flatten().filter(|c| c["protocol"] != crate::agent::ECHO).map(|c| format!("{} {} ({})", c["peer"].as_str().unwrap_or("?"), c["protocol"].as_str().unwrap_or("?"), c["state"].as_str().unwrap_or("?"))).collect();
                if !left.is_empty() {
                    let at = t(last);
                    leaks.push((at, vec![agent.clone()], format!("{} channel(s) still open after everything closed: {}", left.len(), left.join(", "))));
                }
            }
        }
        for (agent, (unacked, unread, queued)) in peaks {
            self.health.insert(format!("peak.{agent}"), json!({ "unacked": unacked, "unread": unread, "replicate_queued": queued }));
        }
        for (at, nodes, detail) in found {
            self.finding("flow-bound", "a buffer went past its limit", Instance { at, nodes, detail, uid: None, faults: Vec::new() });
        }
        for (at, nodes, detail) in leaks {
            self.finding("leak", "channels outlived the run (a leak)", Instance { at, nodes, detail, uid: None, faults: Vec::new() });
        }
    }

    fn check_agents(&mut self) {
        let mut found = Vec::new();
        for (agent, records) in &self.agents {
            if !records.iter().any(|r| r["ev"] == "phase" && r["name"] == "done") {
                let at = records.last().map_or(self.timeline.drain_until, t);
                found.push(("agent-incomplete", "an agent didn't finish its run", at, vec![agent.clone()], "no `done`: its node was unreachable at the end, or the agent hung".to_owned()));
            }
            for r in records.iter().filter(|r| r["ev"] == "mesh" && r["ok"] != true) {
                let to = r["to"].as_str().unwrap_or_default().to_owned();
                found.push(("mesh", "the final mesh check failed between two nodes", t(r), vec![agent.clone(), to.clone()], format!("{agent} → {to}: {}", r["error"].as_str().unwrap_or("?"))));
            }
        }
        for (inv, title, at, nodes, detail) in found {
            self.finding(inv, title, Instance { at, nodes, detail, uid: None, faults: Vec::new() });
        }
    }

    /// What the lab saw: crashes (`crashes.json`) and memory (`mem.jsonl`).
    fn check_lab(&mut self, dir: &Path) {
        let crashes: Vec<Value> = std::fs::read(dir.join("crashes.json")).ok().and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or_default();
        for c in crashes {
            let node = c["node"].as_str().unwrap_or("?").to_owned();
            self.finding("crash", "a node crashed or panicked", Instance { at: c["at"].as_u64().unwrap_or(0), nodes: vec![node], detail: c["what"].as_str().unwrap_or("?").to_owned(), uid: None, faults: Vec::new() });
        }
        let mut peak: BTreeMap<String, (u64, u64)> = BTreeMap::new();
        let (mut load_peak, mut cores) = (0.0f64, 0u64);
        let mut cpu: BTreeMap<String, u64> = BTreeMap::new();
        for r in read_jsonl(&dir.join("mem.jsonl")) {
            if let (Some(unit), Some(ns)) = (r["unit"].as_str(), r["cpu_ns"].as_u64()) {
                let e = cpu.entry(unit.trim_end_matches(".service").to_owned()).or_default();
                *e = (*e).max(ns);
                continue;
            }
            if let Some(load) = r["load"].as_f64() {
                load_peak = load_peak.max(load);
                cores = r["cores"].as_u64().unwrap_or(cores);
                continue;
            }
            let e = peak.entry(r["node"].as_str().unwrap_or("?").to_owned()).or_default();
            if r["bytes"].as_u64().unwrap_or(0) > e.0 {
                *e = (r["bytes"].as_u64().unwrap_or(0), t(&r));
            }
        }
        // Timing findings mean less on a lab that was itself starved of CPU.
        let mut top: Vec<(u64, String)> = cpu.into_iter().map(|(unit, ns)| (ns / 1_000_000_000, unit)).collect();
        top.sort_unstable_by(|a, b| b.cmp(a));
        let top: Vec<Value> = top.into_iter().take(8).map(|(secs, unit)| json!({ "unit": unit, "cpu_s": secs })).collect();
        self.health.insert("lab_load".into(), json!({ "peak": load_peak, "cores": cores, "overloaded": cores > 0 && load_peak > 2.0 * cores as f64, "cpu_top": top, "timing_findings_left_out": self.suppressed.get() }));
        let cap = 768 << 20;
        for (node, (bytes, at)) in &peak {
            self.health.insert(format!("mem_peak_mib.{node}"), (bytes >> 20).into());
            if *bytes > cap {
                self.finding("memory", "a node's memory went past its cap", Instance { at: *at, nodes: vec![node.clone()], detail: format!("{} MiB (cap {} MiB)", bytes >> 20, cap >> 20), uid: None, faults: Vec::new() });
            }
        }
    }

    fn health(&mut self) {
        // Opens per class: success rate and time.
        let mut opens: BTreeMap<String, (u64, u64, Vec<u64>)> = BTreeMap::new();
        for (agent, records) in &self.agents {
            for r in records {
                let to = r["to"].as_str().unwrap_or_default();
                let class = |n: &str| self.nodes.get(n).map_or("?".to_owned(), |i| if i.browser { "browser".to_owned() } else { i.class.clone() });
                let key = format!("{}→{}", class(agent), class(to));
                match r["ev"].as_str() {
                    Some("opened") => {
                        let e = opens.entry(key).or_default();
                        e.0 += 1;
                        e.2.push(r["ms"].as_u64().unwrap_or(0));
                    }
                    Some("open_failed") if r["kind"] != "pub" && r["kind"] != "sub" => opens.entry(key).or_default().1 += 1,
                    _ => {}
                }
            }
        }
        let mut table = serde_json::Map::new();
        for (key, (ok, failed, mut ms)) in opens {
            ms.sort_unstable();
            let pct = |p: usize| ms.get((ms.len() * p / 100).min(ms.len().saturating_sub(1))).copied().unwrap_or(0);
            table.insert(key, json!({ "ok": ok, "failed": failed, "success": ok as f64 / (ok + failed).max(1) as f64, "p50_ms": pct(50), "p95_ms": pct(95) }));
        }
        self.health.insert("opens".into(), table.into());
        // Recovery after each fault: how long the slowest affected reliable channel took to move again.
        let mut recoveries = Vec::new();
        for f in &self.timeline.faults {
            let mut worst = 0u64;
            for c in self.chans.values().filter(|c| c.kind == "rel") {
                let recvs: Vec<u64> = c.records.iter().filter(|r| r["ev"] == "recv").map(t).collect();
                let stalled = recvs.iter().any(|&at| at < f.start) && !recvs.iter().any(|&at| (f.start..f.end).contains(&at));
                if let (true, Some(&next)) = (stalled, recvs.iter().find(|&&at| at >= f.end)) {
                    worst = worst.max(next - f.end);
                }
            }
            recoveries.push(json!({ "fault": f.id, "kind": f.kind, "recovery_ms": worst }));
        }
        let mut ms: Vec<u64> = recoveries.iter().filter_map(|r| r["recovery_ms"].as_u64()).collect();
        ms.sort_unstable();
        let pct = |p: usize| ms.get((ms.len() * p / 100).min(ms.len().saturating_sub(1))).copied().unwrap_or(0);
        self.health.insert("recovery".into(), json!({ "p50_ms": pct(50), "p95_ms": pct(95), "per_fault": recoveries }));
        let mesh: Vec<&Value> = self.agents.values().flatten().filter(|r| r["ev"] == "mesh").collect();
        let mesh_ok = mesh.iter().filter(|r| r["ok"] == true).count();
        self.health.insert("mesh".into(), json!({ "ok": mesh_ok, "total": mesh.len() }));
        let resumes = self.agents.values().flatten().filter(|r| r["ev"] == "resumed").count();
        self.health.insert("resumes".into(), resumes.into());
    }

    /// Health numbers more than 25% worse than the previous run's.
    fn regressions(&self, previous: Option<&Value>) -> Vec<String> {
        let Some(prev) = previous.map(|p| &p["health"]) else { return Vec::new() };
        let mut out = Vec::new();
        let mut worse = |what: String, before: f64, now: f64, higher_is_worse: bool| {
            let regressed = if higher_is_worse { now > before * 1.25 && now - before > 1000.0 } else { now < before / 1.25 };
            if regressed {
                out.push(format!("{what}: {before:.2} → {now:.2}"));
            }
        };
        for p in ["p50_ms", "p95_ms"] {
            if let (Some(b), Some(n)) = (prev["recovery"][p].as_f64(), self.health["recovery"][p].as_f64()) {
                worse(format!("recovery {p}"), b, n, true);
            }
        }
        if let Some(opens) = self.health["opens"].as_object() {
            for (key, now) in opens {
                let before = &prev["opens"][key];
                if let (Some(b), Some(n)) = (before["success"].as_f64(), now["success"].as_f64()) {
                    worse(format!("open success {key}"), b, n, false);
                }
                if let (Some(b), Some(n)) = (before["p95_ms"].as_f64(), now["p95_ms"].as_f64()) {
                    worse(format!("open p95 {key}"), b, n, true);
                }
            }
        }
        out
    }
}

pub fn default_out(dir: &Path) -> PathBuf {
    dir.join("report")
}

/// A readable line about one record, for the report's timelines.
pub fn describe(r: &Value) -> String {
    let mut s = String::new();
    let _ = write!(s, "{}", r["ev"].as_str().unwrap_or("?"));
    for key in ["uid", "seq", "to", "error", "lost", "kind"] {
        if let Some(v) = r.get(key).filter(|v| !v.is_null()) {
            let _ = write!(s, " {key}={v}");
        }
    }
    s
}
