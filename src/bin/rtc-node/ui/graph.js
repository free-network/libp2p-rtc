// Connection graph of an rtc-node, from GET /admin. Ported from spore's Libp2pGraph
// (src/components/Libp2pGraph.tsx): relays on top, peers below, edges by how each peer is reached.
// Shared by the admin UI (/) and the standalone graph (/admin/graph).
'use strict';

const RtcGraph = (() => {
  const W = 560, H = 320, ME = { x: W / 2, y: 175 };

  const STYLE = {
    direct: { stroke: '#34d399', label: 'direct' },
    relayed: { stroke: '#fbbf24', dash: '6 4', label: 'through a relay' },
    tor: { stroke: '#a78bfa', dash: '2 4', label: 'over Tor' },
  };

  const shortId = (id) => `${id.slice(0, 8)}…${id.slice(-4)}`;
  const esc = (s) => String(s).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c]);

  function formatBytes(n) {
    if (n < 1024) return `${n} B`;
    const units = ['kB', 'MB', 'GB', 'TB'];
    let i = -1;
    do { n /= 1024; i++; } while (n >= 1024 && i < units.length - 1);
    return `${n.toFixed(n < 10 ? 1 : 0)} ${units[i]}`;
  }

  /** Names for well-known peers: the bootstrap relays. */
  const names = (admin) => new Map((admin.bootstrapRelays || []).map((id) => [id, 'bootstrap relay']));
  const nameOf = (admin, id) => names(admin).get(id) || shortId(id);

  /** Relays (reserved on, or carrying a connection) and peers with the best way we reach each. */
  function layout(status) {
    const relayIds = new Set(status.reservations);
    for (const c of status.connections) if (c.kind.type === 'relayed') relayIds.add(c.kind.relay);
    const rank = { direct: 3, tor: 2, relayed: 1 };
    const peers = new Map();
    for (const c of status.connections) {
      if (relayIds.has(c.peer)) continue;
      const path = c.kind.type, current = peers.get(c.peer);
      if (!current || rank[path] > rank[current.path]) {
        peers.set(c.peer, { path, relay: path === 'relayed' ? c.kind.relay : undefined, rtt: c.rtt_ms });
      }
    }
    return { relays: [...relayIds], peers };
  }

  function traffic(status, id) {
    const t = status.traffic[id];
    return t && (t.sent > 0 || t.received > 0) ? `↑${formatBytes(t.sent)} ↓${formatBytes(t.received)}` : '';
  }

  function credit(balance) {
    return balance ? `credit ${balance > 0 ? '+' : '−'}${formatBytes(Math.abs(balance))}` : '';
  }

  /** Draws the graph into `el` (replacing its content). */
  function render(el, admin) {
    const status = admin.status;
    const known = names(admin);
    const { relays, peers } = layout(status);
    const relayPos = new Map(relays.map((id, i) => [id, { x: (W * (i + 1)) / (relays.length + 1), y: 48 }]));
    const peerList = [...peers.entries()];
    const peerPos = new Map(peerList.map(([id], i) => {
      const angle = Math.PI * (0.12 + (0.76 * (i + 0.5)) / peerList.length);
      return [id, { x: ME.x + 220 * Math.cos(angle), y: ME.y + 105 * Math.sin(angle) }];
    }));
    const connectedTo = new Set(status.connections.map((c) => c.peer));

    let svg = '';
    for (const id of relays) {
      const p = relayPos.get(id), on = connectedTo.has(id);
      svg += `<line x1="${ME.x}" y1="${ME.y}" x2="${p.x}" y2="${p.y}" stroke="${on ? '#737373' : '#404040'}" stroke-width="1.5" ${on ? '' : 'stroke-dasharray="3 3"'}/>`;
    }
    for (const [id, { path, relay }] of peerList) {
      const p = peerPos.get(id), style = STYLE[path], via = relay ? relayPos.get(relay) : undefined;
      const points = via ? `${ME.x},${ME.y} ${via.x},${via.y} ${p.x},${p.y}` : `${ME.x},${ME.y} ${p.x},${p.y}`;
      svg += `<polyline points="${points}" fill="none" stroke="${style.stroke}" stroke-width="2" ${style.dash ? `stroke-dasharray="${style.dash}"` : ''} opacity="0.85"/>`;
    }
    for (const id of relays) {
      const p = relayPos.get(id);
      const label = (known.get(id) || `relay ${shortId(id)}`) + (status.reservations.includes(id) ? ' · slot reserved' : '');
      const below = [traffic(status, id), credit(admin.balances[id])].filter(Boolean).join(' · ');
      svg += `<rect x="${p.x - 9}" y="${p.y - 9}" width="18" height="18" rx="3" fill="#262626" stroke="#fbbf24"><title>${esc(id)}</title></rect>
        <text x="${p.x}" y="${p.y - 15}" text-anchor="middle" fill="#e5e5e5" font-size="10">${esc(label)}</text>
        <text x="${p.x}" y="${p.y + 22}" text-anchor="middle" fill="#737373" font-size="9">${esc(below)}</text>`;
    }
    for (const [id] of peerList) {
      const p = peerPos.get(id);
      svg += `<circle cx="${p.x}" cy="${p.y}" r="7" fill="#262626" stroke="#e5e5e5"><title>${esc(id)}</title></circle>
        <text x="${p.x}" y="${p.y + 19}" text-anchor="middle" fill="#d4d4d4" font-size="10">${shortId(id)}</text>
        <text x="${p.x}" y="${p.y + 30}" text-anchor="middle" fill="#737373" font-size="9">${esc(traffic(status, id))}</text>`;
    }
    svg += `<circle cx="${ME.x}" cy="${ME.y}" r="11" fill="#065f46" stroke="#34d399" stroke-width="2"/>
      <text x="${ME.x}" y="${ME.y + 4}" text-anchor="middle" fill="#d1fae5" font-size="9" font-weight="bold">you</text>`;
    if (relays.length === 0 && peerList.length === 0) {
      svg += `<text x="${W / 2}" y="${ME.y + 40}" text-anchor="middle" fill="#737373" font-size="11">No connections yet</text>`;
    }
    el.innerHTML = `<svg class="graph" viewBox="0 0 ${W} ${H}" role="img" aria-label="libp2p connections: ${relays.length} relays, ${peers.size} peers">${svg}</svg>`;
  }

  /** The edge legend, as HTML. */
  function legend() {
    return Object.values(STYLE).map((s) =>
      `<span><svg width="22" height="6" aria-hidden="true"><line x1="0" y1="3" x2="22" y2="3" stroke="${s.stroke}" stroke-width="2" ${s.dash ? `stroke-dasharray="${s.dash}"` : ''}/></svg>${s.label}</span>`
    ).join('');
  }

  return { render, legend, layout, traffic, credit, formatBytes, shortId, nameOf, esc };
})();
