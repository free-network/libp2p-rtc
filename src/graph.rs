//! The node's connections as a self-contained SVG ([`Node::graph`]), for apps to show: us in the
//! middle, relays above, peers reached through a relay beyond their relay, direct peers below.
//! Line style says how a peer is reached, the label on each edge what the connection is for.

use std::collections::{BTreeMap, HashMap};
use std::fmt::Write;

use libp2p::PeerId;

use crate::{ConnectionInfo, ConnectionKind, Node, Result, Status};

const W: f64 = 560.0;
const H: f64 = 430.0;
const ME: (f64, f64) = (W / 2.0, 270.0);
const RELAY_Y: f64 = 170.0;
/// Peers beyond relays: one row, or two staggered ones when more than [`ONE_ROW`].
const BEYOND_Y: f64 = 40.0;
const SECOND_ROW_Y: f64 = 88.0;
const ONE_ROW: usize = 5;

type Point = (f64, f64);

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Path {
    Relayed,
    Tor,
    Direct,
}

impl Path {
    fn of(kind: &ConnectionKind) -> Self {
        match kind {
            ConnectionKind::Direct => Path::Direct,
            ConnectionKind::Tor => Path::Tor,
            ConnectionKind::Relayed { .. } => Path::Relayed,
        }
    }

    /// Stroke colour, dash pattern, legend label.
    fn style(self) -> (&'static str, &'static str, &'static str) {
        match self {
            Path::Direct => ("#34d399", "", "direct"),
            Path::Relayed => ("#fbbf24", "6 4", "through a relay"),
            Path::Tor => ("#a78bfa", "2 4", "over Tor"),
        }
    }
}

impl Node {
    /// The connection graph as an SVG document (see the module docs). Bootstrap relays are named.
    pub async fn graph(&self) -> Result<String> {
        let status = self.status().await?;
        let names = self
            .relay_book()
            .relays
            .into_iter()
            .filter(|(_, r)| r.bootstrap)
            .map(|(id, _)| (id, "bootstrap relay".to_owned()))
            .collect();
        let ledger = self.ledger();
        let balances = ledger.accounts.keys().map(|p| (*p, ledger.balance(p))).collect();
        Ok(svg(&status, &names, &balances))
    }
}

/// Draws `status`. `names` replace peer ids in labels; `balances` (ledger balances, positive when
/// a peer gave us more than we gave it) are shown under relays and peers as our credit with them:
/// negative when we owe them.
pub fn svg(status: &Status, names: &HashMap<PeerId, String>, balances: &HashMap<PeerId, i128>) -> String {
    // Each peer's best connection, and its purposes.
    let mut best: HashMap<PeerId, &ConnectionInfo> = HashMap::new();
    for c in &status.connections {
        let better = best.get(&c.peer).is_none_or(|b| Path::of(&c.kind) > Path::of(&b.kind));
        if better {
            best.insert(c.peer, c);
        }
    }
    let mut relays: Vec<PeerId> = status.reservations.clone();
    for c in best.values() {
        if let ConnectionKind::Relayed { relay } = c.kind
            && !relays.contains(&relay)
        {
            relays.push(relay);
        }
    }
    relays.sort();
    // Peers behind each relay, and the ones we reach ourselves; relays are drawn as relays.
    let mut beyond: BTreeMap<PeerId, Vec<&ConnectionInfo>> = BTreeMap::new();
    let mut near: Vec<&ConnectionInfo> = Vec::new();
    for c in best.values().filter(|c| !relays.contains(&c.peer)) {
        match c.kind {
            ConnectionKind::Relayed { relay } => beyond.entry(relay).or_default().push(c),
            _ => near.push(c),
        }
    }
    near.sort_by_key(|c| c.peer);

    let relay_pos: HashMap<PeerId, (f64, f64)> =
        relays.iter().enumerate().map(|(i, id)| (*id, (W * (i as f64 + 1.0) / (relays.len() as f64 + 1.0), RELAY_Y))).collect();
    // Each peer, where it goes, and the relay its edge starts from (us if none).
    let mut peer_pos: Vec<(&ConnectionInfo, Point, Option<Point>)> = Vec::new();
    // Spread across the whole top in relay order, so groups don't overlap however many peers a
    // relay carries.
    let top: Vec<(&ConnectionInfo, Point)> = beyond
        .iter_mut()
        .flat_map(|(relay, peers)| {
            peers.sort_by_key(|c| c.peer);
            peers.iter().map(|c| (*c, relay_pos[relay])).collect::<Vec<_>>()
        })
        .collect();
    for (i, (c, r)) in top.iter().enumerate() {
        let x = W * (i as f64 + 0.5) / top.len() as f64;
        let y = if top.len() > ONE_ROW && i % 2 == 1 { SECOND_ROW_Y } else { BEYOND_Y };
        peer_pos.push((c, (x, y), Some(*r)));
    }
    for (i, c) in near.iter().enumerate() {
        let angle = std::f64::consts::PI * (0.12 + 0.76 * (i as f64 + 0.5) / near.len() as f64);
        peer_pos.push((c, (ME.0 + 220.0 * angle.cos(), ME.1 + 95.0 * angle.sin()), None));
    }

    let name = |id: &PeerId| names.get(id).cloned().unwrap_or_else(|| short(id));
    let below = |id: &PeerId| {
        let mut parts = Vec::new();
        if let Some(t) = status.traffic.get(id).filter(|t| t.sent > 0 || t.received > 0) {
            parts.push(format!("↑{} ↓{}", bytes(t.sent as f64), bytes(t.received as f64)));
        }
        if let Some(b) = balances.get(id).filter(|b| **b != 0) {
            parts.push(format!("credit {}{}", if *b < 0 { "+" } else { "−" }, bytes(b.unsigned_abs() as f64)));
        }
        parts.join(" · ")
    };

    let mut out = String::new();
    let _ = write!(
        out,
        r##"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" font-family="system-ui, sans-serif" role="img" aria-label="libp2p connections: {} relays, {} peers"><rect width="{W}" height="{H}" fill="#0a0a0a"/>"##,
        relays.len(),
        peer_pos.len()
    );
    // Edges first, nodes on top.
    for id in &relays {
        let p = relay_pos[id];
        match best.get(id) {
            Some(c) => edge(&mut out, ME, p, Path::of(&c.kind), &c.purposes),
            None => {
                let _ = write!(out, r##"<line x1="{}" y1="{}" x2="{:.1}" y2="{:.1}" stroke="#404040" stroke-width="1.5" stroke-dasharray="3 3"/>"##, ME.0, ME.1, p.0, p.1);
            }
        }
    }
    for (c, p, via) in &peer_pos {
        edge(&mut out, via.unwrap_or(ME), *p, Path::of(&c.kind), &c.purposes);
    }
    for id in &relays {
        let (x, y) = relay_pos[id];
        let mut label = names.get(id).cloned().unwrap_or_else(|| format!("relay {}", short(id)));
        if status.reservations.contains(id) {
            label.push_str(" · slot reserved");
        }
        let _ = write!(
            out,
            r##"<rect x="{:.1}" y="{:.1}" width="18" height="18" rx="3" fill="#262626" stroke="#fbbf24"><title>{id}</title></rect><text x="{x:.1}" y="{:.1}" text-anchor="middle" fill="#e5e5e5" font-size="10">{}</text><text x="{x:.1}" y="{:.1}" text-anchor="middle" fill="#737373" font-size="9">{}</text>"##,
            x - 9.0,
            y - 9.0,
            y - 15.0,
            esc(&label),
            y + 22.0,
            esc(&below(id))
        );
    }
    for (c, (x, y), _) in &peer_pos {
        let _ = write!(
            out,
            r##"<circle cx="{x:.1}" cy="{y:.1}" r="7" fill="#262626" stroke="#e5e5e5"><title>{}</title></circle><text x="{x:.1}" y="{:.1}" text-anchor="middle" fill="#d4d4d4" font-size="10">{}</text><text x="{x:.1}" y="{:.1}" text-anchor="middle" fill="#737373" font-size="9">{}</text>"##,
            c.peer,
            y + 19.0,
            esc(&name(&c.peer)),
            y + 30.0,
            esc(&below(&c.peer))
        );
    }
    let _ = write!(
        out,
        r##"<circle cx="{}" cy="{}" r="11" fill="#065f46" stroke="#34d399" stroke-width="2"><title>{}</title></circle><text x="{}" y="{}" text-anchor="middle" fill="#d1fae5" font-size="9" font-weight="bold">you</text>"##,
        ME.0,
        ME.1,
        status.peer_id,
        ME.0,
        ME.1 + 3.5
    );
    if peer_pos.is_empty() && relays.is_empty() {
        let _ = write!(out, r##"<text x="{}" y="{}" text-anchor="middle" fill="#737373" font-size="11">No connections yet</text>"##, W / 2.0, ME.1 + 40.0);
    }
    // Legend.
    let mut x = 10.0;
    for path in [Path::Direct, Path::Relayed, Path::Tor] {
        let (stroke, dash, label) = path.style();
        let _ = write!(
            out,
            r##"<line x1="{x}" y1="{}" x2="{}" y2="{}" stroke="{stroke}" stroke-width="2" stroke-dasharray="{dash}"/><text x="{}" y="{}" fill="#737373" font-size="9">{label}</text>"##,
            H - 10.0,
            x + 20.0,
            H - 10.0,
            x + 25.0,
            H - 7.0
        );
        x += 35.0 + 5.0 * label.len() as f64;
    }
    let _ = write!(out, r##"<text x="{}" y="{}" text-anchor="end" fill="#737373" font-size="9">labels: what a connection is for</text>"##, W - 10.0, H - 7.0);
    out.push_str("</svg>");
    out
}

/// A line from `a` to `b`, labelled with `purposes` nearer `b`, where edges fan out.
fn edge(out: &mut String, a: (f64, f64), b: (f64, f64), path: Path, purposes: &[String]) {
    let (stroke, dash, _) = path.style();
    let _ = write!(
        out,
        r##"<line x1="{:.1}" y1="{:.1}" x2="{:.1}" y2="{:.1}" stroke="{stroke}" stroke-width="2" stroke-dasharray="{dash}" opacity="0.85"/>"##,
        a.0, a.1, b.0, b.1
    );
    if !purposes.is_empty() {
        let mut label = purposes.join(" · ");
        if label.chars().count() > 40 {
            label = label.chars().take(39).collect::<String>() + "…";
        }
        let _ = write!(
            out,
            r##"<text x="{:.1}" y="{:.1}" text-anchor="middle" fill="#a3a3a3" font-size="8" stroke="#0a0a0a" stroke-width="3" paint-order="stroke">{}</text>"##,
            a.0 + (b.0 - a.0) * 0.62,
            a.1 + (b.1 - a.1) * 0.62 - 3.0,
            esc(&label)
        );
    }
}

fn short(id: &PeerId) -> String {
    let s = id.to_string();
    format!("{}…{}", &s[..8], &s[s.len() - 4..])
}

fn bytes(mut n: f64) -> String {
    if n < 1024.0 {
        return format!("{n} B");
    }
    let mut unit = "B";
    for u in ["kB", "MB", "GB", "TB"] {
        if n < 1024.0 {
            break;
        }
        n /= 1024.0;
        unit = u;
    }
    format!("{n:.*} {unit}", usize::from(n < 10.0))
}

fn esc(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&quot;")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relayed_peers_sit_beyond_their_relay_with_purposes_on_edges() {
        let (relay, behind, direct) = (PeerId::random(), PeerId::random(), PeerId::random());
        let conn = |peer, kind, purposes: &[&str]| ConnectionInfo {
            peer,
            addr: "/ip4/203.0.113.1/tcp/1".parse().unwrap(),
            kind,
            rtt_ms: None,
            purposes: purposes.iter().map(|p| p.to_string()).collect(),
        };
        let status = Status {
            peer_id: PeerId::random(),
            connections: vec![
                conn(relay, ConnectionKind::Direct, &["relay", "dht"]),
                conn(behind, ConnectionKind::Relayed { relay }, &["/chat/1"]),
                conn(direct, ConnectionKind::Direct, &["mesh"]),
            ],
            reservations: vec![relay],
            traffic: HashMap::new(),
            relays: vec![],
            relaying: false,
        };
        let svg = svg(&status, &HashMap::from([(relay, "bootstrap relay".to_owned())]), &HashMap::from([(relay, 2048)]));
        assert!(svg.starts_with("<svg xmlns=") && svg.ends_with("</svg>"));
        for text in ["relay · dht", "/chat/1", "mesh", "bootstrap relay · slot reserved", "credit −2.0 kB"] {
            assert!(svg.contains(text), "{text} missing");
        }
        // The relayed peer hangs off the relay, above it, not off us.
        let relay_x = W / 2.0;
        assert!(svg.contains(&format!(r#"x1="{relay_x:.1}" y1="{RELAY_Y:.1}" x2="{relay_x:.1}" y2="{BEYOND_Y:.1}""#)));
        assert!(!svg.contains(&format!(r#"x1="{:.1}" y1="{:.1}" x2="{relay_x:.1}" y2="{BEYOND_Y:.1}""#, ME.0, ME.1)));
    }

    #[test]
    fn sizes_read_like_the_old_ui() {
        assert_eq!(bytes(512.0), "512 B");
        assert_eq!(bytes(2048.0), "2.0 kB");
        assert_eq!(bytes(5.0 * 1024.0 * 1024.0 * 20.0), "100 MB");
    }
}
