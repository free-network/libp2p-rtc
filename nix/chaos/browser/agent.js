// The chaos lab's browser agent: the native agent's workload (chaos/src/agent.rs) on the web SDK,
// writing the same records (chaos/schema.md) through window.chaosLog, which lab.py's browser host
// exposes. Started by agent.html; the host gives it its config at /config.
import * as sdk from '/sdk/dist/index.js';

const REL = '/chaos/rel/1';
const LIVE = '/chaos/live/1';
const ECHO = '/chaos/echo/1';
const MAGIC = [0x43, 0x48, 0x41, 0x4f]; // CHAO
const HEADER = 36;

const cfg = await (await fetch('/config')).json();
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const rand = (lo, hi) => lo + Math.floor(Math.random() * Math.max(1, hi - lo));
const hex = (bytes) => Array.from(bytes, (b) => b.toString(16).padStart(2, '0')).join('');
const rec = (ev, fields = {}) => window.chaosLog({ ...fields, t: Date.now(), ev });
const stopped = () => Date.now() >= cfg.run_until;
// Channel ids unique across page reloads.
const boot = Date.now();
let nextChan = 1;

async function sha8(bytes) {
  return new Uint8Array(await crypto.subtle.digest('SHA-256', bytes)).slice(0, 8);
}

function randomBytes(n) {
  const out = new Uint8Array(n);
  for (let i = 0; i < n; i += 65536) crypto.getRandomValues(out.subarray(i, Math.min(n, i + 65536)));
  return out;
}

async function build(uid, seq, payload) {
  const out = new Uint8Array(HEADER + payload.length);
  const view = new DataView(out.buffer);
  out.set(MAGIC, 0);
  out.set(uid, 4);
  view.setBigUint64(12, BigInt(seq));
  view.setBigUint64(20, BigInt(Date.now()));
  out.set(await sha8(payload), 28);
  out.set(payload, HEADER);
  return out;
}

/** {uid, seq, ts, ok, len} of a message, or null. */
async function parse(data) {
  if (data.length < HEADER || MAGIC.some((b, i) => data[i] !== b)) return null;
  const view = new DataView(data.buffer, data.byteOffset, data.byteLength);
  const payload = data.subarray(HEADER);
  const hash = await sha8(payload);
  return {
    uid: hex(data.subarray(4, 12)),
    seq: Number(view.getBigUint64(12)),
    ts: Number(view.getBigUint64(20)),
    ok: hash.every((b, i) => b === data[28 + i]),
    len: payload.length,
  };
}

async function peers() {
  return (await (await fetch('/peers')).json()).filter((p) => p.name !== cfg.name);
}

async function pick() {
  const all = await peers();
  return all.length ? all[rand(0, all.length)] : null;
}

/** Records one channel's life the way the native agent does. */
class Chan {
  constructor(channel, kind, to, out) {
    this.channel = channel;
    this.kind = kind;
    this.to = to;
    this.chan = `${boot}:${nextChan++}`;
    this.sendUid = randomBytes(8);
    this.recvUid = null;
    this.sent = 0;
    this.received = 0;
    // Hashing is async: a chain keeps records in arrival order.
    this.chain = Promise.resolve();
    this.done = new Promise((resolve) => (this.ended = resolve));
    rec('open', { kind, chan: this.chan, uid: hex(this.sendUid), peer: channel.peer ?? '', to, out });
    for (const state of ['stalled', 'resumed']) channel.addEventListener(state, () => rec(state, { chan: this.chan, uids: this.uids() }));
    channel.addEventListener('gap', (e) => (this.chain = this.chain.then(() => rec('gap', { chan: this.chan, kind, uid: this.recvUid, lost: e.detail }))));
    channel.addEventListener('message', (e) => {
      const at = Date.now(); // before the hashing queue: latency is the network's, not ours
      this.chain = this.chain.then(() => this.onMessage(e.detail, at));
    });
    channel.addEventListener('closed', (e) => (this.chain = this.chain.then(() => this.end(e.detail))));
  }

  uids() {
    return { send: hex(this.sendUid), recv: this.recvUid };
  }

  async onMessage(data, at) {
    const m = await parse(data);
    if (!m) return rec('recv', { chan: this.chan, uid: null, seq: null, len: data.length, ok: false, lat: 0 });
    this.recvUid = m.uid;
    this.received++;
    rec('recv', { chan: this.chan, uid: m.uid, seq: m.seq, len: m.len, ok: m.ok, lat: at - m.ts });
    if (this.onData) this.onData(data);
  }

  end(error) {
    rec('end', { chan: this.chan, kind: this.kind, to: this.to, uids: this.uids(), error: error ?? null, sent: this.sent, received: this.received });
    this.ended();
  }

  async send(payload) {
    const message = await build(this.sendUid, this.sent, payload);
    rec('send', { chan: this.chan, uid: hex(this.sendUid), seq: this.sent, len: payload.length });
    this.sent++;
    return message;
  }
}

function size() {
  const roll = rand(0, 1000);
  if (roll < 20) return rand(64 << 10, 1 << 20);
  if (roll < 270) return rand(2 << 10, 64 << 10);
  return rand(16, 2 << 10);
}

/** Reliable: both sides send numbered messages; the opener closes after `lifetime`. */
async function rel(chan, lifetime) {
  const { channel } = chan;
  let sending = true;
  channel.addEventListener('eof', () => {
    sending = false;
    channel.close();
  });
  const deadline = lifetime ? Date.now() + lifetime : Infinity;
  let burst = 0;
  while (sending && !channel.closed && !stopped() && Date.now() < deadline) {
    const message = await chan.send(randomBytes(size()));
    try {
      await channel.write(message);
    } catch (e) {
      // Recorded as sent, but the SDK refused it: the oracle doesn't count it.
      rec('unsent', { chan: chan.chan, uid: hex(chan.sendUid), seq: chan.sent - 1, error: String(e?.message ?? e) });
      break;
    }
    if (burst > 0) burst--;
    else if (rand(0, 100) < 2) burst = 20;
    if (!burst) await sleep(rand(200, 1500));
  }
  if (sending) channel.close();
  await chan.done;
}

async function live(chan, lifetime) {
  const { channel } = chan;
  channel.addEventListener('eof', () => channel.close());
  if (!lifetime) return chan.done;
  const deadline = Date.now() + lifetime;
  while (!channel.closed && !stopped() && Date.now() < deadline) {
    if (channel.credit > 0) {
      const message = await chan.send(randomBytes(200));
      if (!channel.sendLatest(message)) rec('unsent', { chan: chan.chan, uid: hex(chan.sendUid), seq: chan.sent - 1, error: 'sendLatest refused it' });
    }
    await sleep(20);
  }
  channel.close();
  await chan.done;
}

function echo(chan) {
  const { channel } = chan;
  chan.onData = (data) => channel.write(data).catch(() => {});
  channel.addEventListener('eof', () => channel.close());
  return chan.done;
}

async function manager(node, kind, protocol, count, lifetime) {
  let active = 0;
  while (!stopped()) {
    if (active < count) {
      const to = await pick();
      if (to) {
        active++;
        (async () => {
          const started = Date.now();
          try {
            const channel = await node.open(to.peer, protocol, { hint: to.hint ?? undefined });
            rec('opened', { kind, to: to.name, ms: Date.now() - started });
            const chan = new Chan(channel, kind, to.name, true);
            await (kind === 'rel' ? rel(chan, lifetime()) : live(chan, lifetime()));
          } catch (e) {
            rec('open_failed', { kind, to: to.name, error: { code: e.code ?? 'open_failed', message: String(e.message ?? e) } });
            await sleep(5000);
          }
          active--;
        })();
      }
    }
    await sleep(500);
  }
}

async function publisher(node) {
  while (!stopped()) {
    try {
      const publication = await node.publish(cfg.publish ?? {});
      const uid = randomBytes(8);
      const chan = `${boot}:${nextChan++}`;
      rec('open', { kind: 'pub', chan, uid: null, peer: '', to: cfg.name, out: true });
      await publication.setHeader(new TextEncoder().encode(`HDR:${cfg.name}:${hex(uid)}`));
      window.chaosTicket(publication.ticket);
      rec('pub', { chan, uid: hex(uid), ticket: publication.ticket });
      publication.addEventListener('ticket', (e) => {
        window.chaosTicket(e.detail);
        rec('pub', { chan, uid: hex(uid), ticket: e.detail });
      });
      let seq = 0;
      let error = null;
      publication.addEventListener('closed', (e) => (error = e.detail));
      while (!publication.closed && !stopped()) {
        const message = await build(uid, seq, randomBytes(512));
        rec('send', { chan, uid: hex(uid), seq, len: 512 });
        seq++;
        await publication.write(message).catch(() => {});
        await sleep(40);
      }
      publication.close();
      rec('end', { chan, kind: 'pub', to: cfg.name, uids: { send: hex(uid), recv: null }, error, sent: seq, received: 0 });
    } catch (e) {
      rec('open_failed', { kind: 'pub', to: '', error: { code: e.code ?? 'replicate_failed', message: String(e.message ?? e) } });
    }
    await sleep(2000);
  }
}

async function subscriber(node, stream) {
  while (!stopped()) {
    const ticket = await (await fetch(`/ticket/${stream}`)).text();
    if (!ticket) {
      await sleep(2000);
      continue;
    }
    try {
      const sub = await node.subscribe(ticket);
      const chan = `${boot}:${nextChan++}`;
      rec('open', { kind: 'sub', chan, uid: null, peer: '', to: stream, out: true });
      let chain = Promise.resolve();
      let received = 0;
      sub.addEventListener('header', (e) => {
        const ok = new TextDecoder().decode(e.detail).startsWith(`HDR:${stream}:`);
        chain = chain.then(() => {
          rec('header', { chan, stream });
          rec('frame', { chan, stream, header: true, ok, seq: null, lat: 0 });
        });
      });
      sub.addEventListener('gap', (e) => (chain = chain.then(() => rec('gap', { chan, kind: 'sub', stream, uid: null, lost: e.detail }))));
      sub.addEventListener('message', (e) => {
        const at = Date.now();
        chain = chain.then(async () => {
          const m = await parse(e.detail);
          received++;
          rec('frame', m ? { chan, stream, header: false, ok: m.ok, uid: m.uid, seq: m.seq, lat: at - m.ts } : { chan, stream, header: false, ok: false, seq: null, lat: 0 });
        });
      });
      const closed = new Promise((r) => sub.addEventListener('closed', (e) => r(e.detail)));
      const lifetime = rand(60_000, 300_000);
      const why = await Promise.race([closed, sleep(lifetime).then(() => 'leave'), (async () => { while (!stopped()) await sleep(1000); return 'leave'; })()]);
      if (why === 'leave') sub.close();
      const error = why === 'leave' ? null : why;
      await chain;
      rec('end', { chan, kind: 'sub', to: stream, uids: { send: null, recv: null }, error, sent: 0, received });
    } catch (e) {
      rec('open_failed', { kind: 'sub', to: stream, error: { code: e.code ?? 'replicate_failed', message: String(e.message ?? e) } });
    }
    await sleep(rand(5000, 20000));
  }
}

async function echoCheck(node, to) {
  const channel = await node.open(to.peer, ECHO, { hint: to.hint ?? undefined });
  const uid = randomBytes(8);
  const sent = [];
  const back = [];
  const got = new Promise((resolve, reject) => {
    channel.addEventListener('message', (e) => {
      back.push(e.detail);
      if (back.length === 16) resolve();
    });
    channel.addEventListener('closed', (e) => reject(new Error(`closed: ${JSON.stringify(e.detail)}`)));
  });
  for (let i = 0; i < 16; i++) {
    const message = await build(uid, i, randomBytes(64 << 10));
    sent.push(message);
    await channel.write(message);
  }
  await Promise.race([got, sleep(120_000).then(() => Promise.reject(new Error('timed out')))]);
  channel.close();
  for (let i = 0; i < 16; i++) {
    if (sent[i].length !== back[i].length || sent[i].some((b, j) => b !== back[i][j])) throw new Error(`echo ${i} differs`);
  }
}

async function main() {
  rec('phase', { name: Date.now() < cfg.run_until ? 'run' : 'drain' });
  const node = await sdk.RtcNode.start({ bootstrap: cfg.bootstrap, storage: `chaos-${cfg.name}`, meshPeers: 2 });
  window.node = node;
  // Reachable once the hint names a relay circuit.
  for (let i = 0; i < 300 && (await node.status()).reservations.length === 0; i++) await sleep(200);
  rec('start', { peer: node.peerId, browser: true });
  window.chaosPeer(node.peerId, node.hint);
  node.addEventListener('hint', (e) => window.chaosPeer(node.peerId, e.detail));
  await node.register(REL, (channel) => rel(new Chan(channel, 'rel', nameOf(channel.peer), false)));
  await node.register(LIVE, (channel) => live(new Chan(channel, 'live', nameOf(channel.peer), false)));
  await node.register(ECHO, (channel) => echo(new Chan(channel, 'echo', nameOf(channel.peer), false)));
  setInterval(() => rec('flow', { flow: node.flow() }), 5000);
  if (!stopped()) {
    manager(node, 'rel', REL, cfg.rel_channels, () => rand(30_000, 300_000));
    manager(node, 'live', LIVE, cfg.live_peers, () => rand(60_000, 400_000));
    if (cfg.publish) publisher(node);
    for (const stream of cfg.subscribe) subscriber(node, stream);
    await sleep(cfg.run_until - Date.now());
    rec('phase', { name: 'drain' });
  }
  await sleep(cfg.drain_until - Date.now());
  rec('phase', { name: 'mesh' });
  const all = await peers();
  for (const name of cfg.mesh) {
    const to = all.find((p) => p.name === name);
    const started = Date.now();
    try {
      if (!to) throw new Error('no peers file');
      await echoCheck(node, to);
      rec('mesh', { to: name, ok: true, ms: Date.now() - started });
    } catch (e) {
      rec('mesh', { to: name, ok: false, ms: Date.now() - started, error: String(e.message ?? e) });
    }
  }
  await sleep(10_000);
  rec('flow', { flow: node.flow(), last: true });
  rec('phase', { name: 'done' });
}

let names = new Map();
function nameOf(peer) {
  return names.get(peer) ?? '?';
}
setInterval(async () => (names = new Map((await peers()).map((p) => [p.peer, p.name]))), 2000);

main().catch((e) => rec('error', { what: `agent: ${e.stack ?? e}` }));
