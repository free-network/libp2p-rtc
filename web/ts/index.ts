// libp2p-rtc in the browser: a node in the page, reaching peers over secure websockets and relay
// circuits. The API is the one apps use with rtc-node (spore's rtcNode.ts), started instead of
// connected:
//
//   const node = await RtcNode.start();
//   await node.register('/chat/1', (channel) => channel.addEventListener('message', ...));
//   const channel = await node.open(peerId, '/chat/1', { hint });
//   await channel.write(bytes);
//
// One-to-many live streams go through a relay, which copies one upload to every subscriber:
//
//   const stream = await node.publish();      // share stream.ticket
//   await stream.write(opusFrame);
//   const sub = await node.subscribe(ticket); // 'message' and 'gap' events

import init, { generateKey, WasmChannel, WasmNode, WasmPublication, WasmSubscription } from '../pkg/libp2p_rtc_web.js';

const encoder = new TextEncoder();

export class RtcError extends Error {
  readonly code: string;
  constructor({ code, message }: { code: string; message: string }) {
    super(message);
    this.code = code;
  }
}

export interface ChannelError {
  code: string;
  message: string;
}

export interface StartOptions {
  /** Relays to start from (`/dns4/…/tls/ws/p2p/<id>`); default: the public relay. */
  bootstrap?: string[];
  /** Peers to stay connected to besides relays (default 6). */
  meshPeers?: number;
  /** Where the identity and known peers are kept: a localStorage key prefix, or `false` for a
   * new identity every time. Default `"libp2p-rtc"`. */
  storage?: string | false;
  /** The identity (libp2p protobuf encoding), instead of the stored one. */
  key?: Uint8Array;
  /** Where to load the wasm module from, if not next to this file. */
  wasm?: string | URL;
  /** As in rtc-node's protocol v2. Browsers have no Tor: `false` (the default here) is all
   * they can do, and `true` fails with `tor_unavailable`. */
  regular?: { tor?: boolean };
  /** An onion-only identity: needs Tor, which browsers don't have (`tor_unavailable`). */
  onionOnly?: boolean;
}

/** Whether a channel may run over Tor, as in rtc-node's protocol v2. */
export type TorPolicy = 'auto' | 'never' | 'only';

/** One channel's flow control, from `RtcNode.flow()`. */
export interface ChannelFlow {
  peer: string;
  protocol: string;
  /** We opened it. */
  opener: boolean;
  state: 'open' | 'stalled' | 'closing';
  /** Messages sent that the peer's app hasn't read: at most 16, and 4 MiB (`unacked_bytes`). */
  unacked: number;
  unacked_bytes: number;
  /** Messages `sendLatest` holds back while the window is full. */
  latest_queued: number;
  /** Frames received that our app hasn't read yet. */
  unread: number;
  unread_bytes: number;
  /** Times it moved to a new stream. */
  resumes: number;
}

const noTor = (what: string) => new RtcError({ code: 'tor_unavailable', message: `${what} needs Tor, which browsers don't have` });

const SAVE_EVERY_MS = 30_000;
let loaded: Promise<unknown> | undefined;

/** Solves relay proof-of-work in a Web Worker (pow-worker.js), so buying credit never blocks the
 * page. Started on first use; `undefined` where workers can't start (then the node solves on the
 * page's thread, in slices). */
function powSolver(wasm?: string | URL): ((challenge: string) => Promise<string>) | undefined {
  if (typeof Worker === 'undefined') return undefined;
  let worker: Worker | undefined;
  let nextId = 0;
  const pending = new Map<number, { resolve: (counter: string) => void; reject: (e: Error) => void }>();
  const failAll = (e: Error) => {
    for (const p of pending.values()) p.reject(e);
    pending.clear();
    worker = undefined;
  };
  return (challenge) =>
    new Promise((resolve, reject) => {
      try {
        worker ??= Object.assign(new Worker(new URL('./pow-worker.js', import.meta.url), { type: 'module' }), {
          onmessage: ({ data }: MessageEvent<{ id: number; counter?: string; error?: string }>) => {
            const p = pending.get(data.id);
            pending.delete(data.id);
            if (data.counter !== undefined) p?.resolve(data.counter);
            else p?.reject(new Error(data.error ?? 'no counter'));
          },
          onerror: (e: ErrorEvent) => failAll(new Error(`proof-of-work worker: ${e.message}`)),
        });
      } catch (e) {
        return reject(e as Error); // e.g. a CSP without worker-src
      }
      const id = nextId++;
      pending.set(id, { resolve, reject });
      worker.postMessage({ id, challenge, wasm: wasm?.toString() });
    });
}

/** A libp2p-rtc node running in this page. Events: `hint` (detail: the new hint), `node`
 * (detail: a node event, e.g. `{type: 'connected', peer}`), `close`. */
export class RtcNode extends EventTarget {
  peerId = '';
  hint = '';
  closed = false;
  private wasm!: WasmNode;
  private nextId = 1;
  private storage: string | false = false;
  private saver?: ReturnType<typeof setInterval>;

  static async start(options: StartOptions = {}): Promise<RtcNode> {
    if (options.onionOnly) throw noTor('an onion-only identity');
    if (options.regular?.tor) throw noTor('regular.tor');
    loaded ??= init(options.wasm ? { module_or_path: options.wasm } : undefined);
    await loaded;
    const node = new RtcNode();
    node.storage = options.storage ?? 'libp2p-rtc';
    const key = options.key ?? node.storedKey();
    const state = node.load('state');
    node.wasm = await WasmNode.start(
      key,
      { bootstrap: options.bootstrap, meshPeers: options.meshPeers, state },
      (event: any) => node.onEvent(event),
      powSolver(options.wasm)
    );
    node.peerId = node.wasm.peerId;
    node.hint = await node.wasm.hint();
    if (node.storage) {
      node.saver = setInterval(() => node.save(), SAVE_EVERY_MS);
      addEventListener('pagehide', () => node.save());
    }
    return node;
  }

  /** Accepts channels peers open on `protocol`; `onChannel` gets each one. */
  async register(protocol: string, onChannel: (channel: RtcChannel) => void): Promise<void> {
    try {
      this.wasm.accept(protocol, (wasm: WasmChannel) => onChannel(new RtcChannel(wasm, this.nextId++)));
    } catch (e) {
      throw rtcError(e, 'protocol_taken');
    }
  }

  /** Opens a channel to `peer` (connecting first; `hint` speeds that up). Browsers reach onion
   * addresses only through relays' onion pipes, which `tor: 'never'` keeps the channel off.
   * They can't connect over Tor themselves, so `tor: 'only'` fails with `tor_unavailable`. */
  async open(peer: string, protocol: string, { hint, tor }: { hint?: string; tor?: TorPolicy } = {}): Promise<RtcChannel> {
    if (tor === 'only') throw noTor("tor: 'only'");
    try {
      return new RtcChannel(await this.wasm.open(peer, protocol, hint, tor === 'never'), this.nextId++);
    } catch (e) {
      throw rtcError(e, 'open_failed');
    }
  }

  /** Publishes a live stream through a relay, which copies it to every subscriber. `relays`:
   * how many we upload to (default 1); `via`: relay addresses ending in `/p2p/<id>` to use;
   * `mirrors`: how many more relays copy it from those (up to 8), for more subscribers. */
  async publish({ relays, via, mirrors }: { relays?: number; via?: string[]; mirrors?: number } = {}): Promise<RtcPublication> {
    try {
      return new RtcPublication(await this.wasm.publish(relays, via, mirrors), this.nextId++);
    } catch (e) {
      throw rtcError(e, 'replicate_failed');
    }
  }

  /** Listens to the stream in `ticket` (`rts1.…`, from the publisher). */
  async subscribe(ticket: string): Promise<RtcSubscription> {
    try {
      return new RtcSubscription(await this.wasm.subscribe(ticket), this.nextId++);
    } catch (e) {
      throw rtcError(e, /invalid ticket/.test(String(e)) ? 'bad_ticket' : 'replicate_failed');
    }
  }

  /** Connections (with what each is for), reservations, traffic and known relays. */
  status<T>(): Promise<T> {
    return this.wasm.status();
  }

  /** Flow control right now: every channel's window (`unacked`, at most 16 messages / 4 MiB),
   * what our app hasn't read yet (`unread`), and its resumes. Cheap enough to poll. */
  flow(): { channels: ChannelFlow[]; replicate: null } {
    return this.wasm.flow();
  }

  /** Buys `bytes` of credit from `relay` with proof-of-work, in a Web Worker; resolves to the
   * bytes granted. Debts are paid by the node itself; this pays ahead. */
  buyCredit(relay: string, bytes: number): Promise<number> {
    return this.wasm.buyCredit(relay, bytes);
  }

  /** Every relay the node knows, with how it has treated us: `standing` is `good`, `demoted`
   * (ranked last), `flagged` (not used until it recovers) or `blocked`. */
  relays(): { id: string; addrs: string[]; standing: string; score: number; evidence: number; blocked: boolean; bootstrap: boolean }[] {
    return this.wasm.relays();
  }

  /** Blocks a relay (never used, and disconnected now), or unblocks it; kept in storage. Call it
   * when the user asks to, e.g. from a button. */
  async blockRelay(relay: string, blocked = true): Promise<void> {
    await this.wasm.blockRelay(relay, blocked);
    this.save();
  }

  /** The connection graph as an SVG document, e.g. for `element.innerHTML`. */
  graph(): Promise<string> {
    return this.wasm.graph();
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    clearInterval(this.saver);
    this.save();
    this.wasm.shutdown().finally(() => this.dispatchEvent(new CustomEvent('close', { detail: { code: 1000, reason: 'closed' } })));
  }

  private async onEvent(event: { type: string }) {
    this.dispatchEvent(new CustomEvent('node', { detail: event }));
    // Our hint names our relays and public addresses: these change it.
    if (['reserved', 'externalAddrConfirmed'].includes(event.type) && !this.closed) {
      const hint = await this.wasm.hint();
      if (hint !== this.hint) {
        this.hint = hint;
        this.dispatchEvent(new CustomEvent('hint', { detail: hint }));
      }
    }
  }

  private storedKey(): Uint8Array {
    const stored = this.load('key');
    if (typeof stored === 'string') return Uint8Array.from(atob(stored), (c) => c.charCodeAt(0));
    const key = generateKey();
    this.store('key', btoa(String.fromCharCode(...key)));
    return key;
  }

  private save() {
    if (this.storage) this.store('state', this.wasm.state());
  }

  private load(name: string): any {
    if (!this.storage) return undefined;
    const value = localStorage.getItem(`${this.storage}:${name}`);
    return value === null ? undefined : JSON.parse(value);
  }

  private store(name: string, value: unknown) {
    if (this.storage) localStorage.setItem(`${this.storage}:${name}`, JSON.stringify(value));
  }
}

/**
 * One channel. Events: `message` (detail: Uint8Array), `gap` (detail: messages the peer dropped,
 * see `sendLatest`), `eof`, `stalled`, `resumed`, `credit`, `closed` (detail: null or {code, message}).
 */
export class RtcChannel extends EventTarget {
  readonly peer: string;
  readonly protocol: string;
  closed = false;
  private writes: Promise<unknown> = Promise.resolve();

  constructor(
    private readonly wasm: WasmChannel,
    readonly id: number
  ) {
    super();
    this.peer = wasm.peer;
    this.protocol = wasm.protocol;
    this.read();
    this.watch();
  }

  /** Messages that can be sent before the peer's app reads some. */
  get credit(): number {
    return this.closed ? 0 : this.wasm.credit;
  }

  /** Sends now if there's credit; `false` if not (the caller drops it: live audio). */
  send(data: Uint8Array | string): boolean {
    if (this.closed) return false;
    try {
      return this.wasm.trySend(toBytes(data));
    } catch {
      return false;
    }
  }

  /**
   * Sends now, never waiting: when the peer is behind, the oldest unsent messages are dropped and
   * the peer gets a `gap` event (live audio, video). Don't mix with `send`/`write` on one channel.
   */
  sendLatest(data: Uint8Array | string): boolean {
    if (this.closed) return false;
    try {
      return this.wasm.sendLatest(toBytes(data));
    } catch {
      return false;
    }
  }

  /** Sends in order once credit allows; resolves when the node has taken it. */
  write(data: Uint8Array | string): Promise<void> {
    if (this.closed) return Promise.reject(new Error(`channel ${this.id} is closed`));
    const sent = this.wasm.send(toBytes(data)).then(() => {
      this.dispatchEvent(new Event('credit'));
    });
    this.writes = sent.catch(() => {});
    return sent;
  }

  /** Half-close once queued messages are out: we send nothing more. */
  close(): void {
    if (this.closed) return;
    // Errors mean the channel is gone already; its `closed` event says why.
    this.writes.then(() => this.wasm.close()).catch(() => {});
  }

  reset(): void {
    if (this.closed) return;
    this.wasm.reset();
  }

  private async read() {
    try {
      for (;;) {
        const message: Uint8Array | number | undefined = await this.wasm.recv();
        if (message === undefined) break;
        if (typeof message === 'number') this.dispatchEvent(new CustomEvent('gap', { detail: message }));
        else this.dispatchEvent(new CustomEvent('message', { detail: message }));
      }
      this.dispatchEvent(new Event('eof'));
    } catch {
      // The channel failed; `watch` reports why.
    }
  }

  private async watch() {
    while (!this.closed) {
      const state: string = await this.wasm.stateChanged();
      if (state === 'stalled') this.dispatchEvent(new Event('stalled'));
      else if (state === 'open') this.dispatchEvent(new Event('resumed'));
      else this.finish(state === 'closed' ? null : { code: 'closed', message: state.replace(/^closed: /, '') });
    }
  }

  private finish(error: ChannelError | null) {
    if (this.closed) return;
    this.closed = true;
    this.dispatchEvent(new CustomEvent('closed', { detail: error }));
  }
}

/**
 * A live stream we publish. `ticket` is what subscribers need; it changes (event `ticket`,
 * detail: the new ticket) when the stream moves to other relays. Events `subscribed` and
 * `unsubscribed` (detail: the PeerId) say who listens; `subscribers` is the current set.
 * Event `closed` (detail: null or {code, message}) once it has ended.
 */
export class RtcPublication extends EventTarget {
  ticket: string;
  /** Who subscribes, on any of the stream's relays (relays that predate this don't say). */
  subscribers = new Set<string>();
  closed = false;
  private writes: Promise<unknown> = Promise.resolve();

  constructor(
    private readonly wasm: WasmPublication,
    readonly id: number
  ) {
    super();
    this.ticket = wasm.ticket;
    this.watch();
    this.watchSubscribers();
  }

  /** Sends one frame (at most 65508 bytes) to every subscriber, in order; resolves when the
   * node has taken it. A subscriber that can't keep up loses frames instead of slowing us. */
  write(data: Uint8Array | string): Promise<void> {
    if (this.closed) return Promise.reject(new Error(`stream ${this.id} has ended`));
    const sent = this.wasm.send(toBytes(data));
    this.writes = sent.catch((e) => this.finish({ code: 'replicate_failed', message: String(e) }));
    return sent;
  }

  /** Sets the header (at most 65508 bytes): relays send it to each new subscriber before any
   * frame (codec setup, the latest keyframe), and current ones when it changes. */
  setHeader(data: Uint8Array | string): Promise<void> {
    if (this.closed) return Promise.reject(new Error(`stream ${this.id} has ended`));
    const sent = this.wasm.setHeader(toBytes(data));
    this.writes = sent.catch((e) => this.finish({ code: 'replicate_failed', message: String(e) }));
    return sent;
  }

  /** Ends the stream once the frames already written are out. */
  close(): void {
    if (this.closed) return;
    this.writes.then(() => {
      this.wasm.close();
      this.finish(null);
    });
  }

  private async watch() {
    while (!this.closed) {
      const ticket: string | undefined = await this.wasm.ticketChanged();
      if (ticket === undefined) return;
      this.ticket = ticket;
      this.dispatchEvent(new CustomEvent('ticket', { detail: ticket }));
    }
  }

  private async watchSubscribers() {
    while (!this.closed) {
      const peers: string[] | undefined = await this.wasm.subscribersChanged();
      if (peers === undefined) return;
      const now = new Set(peers);
      const before = this.subscribers;
      this.subscribers = now;
      for (const peer of now) if (!before.has(peer)) this.dispatchEvent(new CustomEvent('subscribed', { detail: peer }));
      for (const peer of before) if (!now.has(peer)) this.dispatchEvent(new CustomEvent('unsubscribed', { detail: peer }));
    }
  }

  private finish(error: ChannelError | null) {
    if (this.closed) return;
    this.closed = true;
    this.dispatchEvent(new CustomEvent('closed', { detail: error }));
  }
}

/**
 * A live stream we listen to. Events: `message` (detail: Uint8Array), `gap` (detail: how many
 * frames were lost before the next one), `header` (detail: Uint8Array, the publisher's header,
 * first and again after a relay change), `eof` (the publisher ended it), `closed` (detail: null
 * or {code, message}).
 */
export class RtcSubscription extends EventTarget {
  closed = false;

  constructor(
    private readonly wasm: WasmSubscription,
    readonly id: number
  ) {
    super();
    this.read();
  }

  /** Stops listening. */
  close(): void {
    if (this.closed) return;
    this.wasm.close();
    this.finish(null);
  }

  private async read() {
    try {
      for (;;) {
        const next: Uint8Array | number | { header: Uint8Array } | undefined = await this.wasm.next();
        if (this.closed) return;
        if (next === undefined) break;
        if (typeof next === 'number') this.dispatchEvent(new CustomEvent('gap', { detail: next }));
        else if (next instanceof Uint8Array) this.dispatchEvent(new CustomEvent('message', { detail: next }));
        else this.dispatchEvent(new CustomEvent('header', { detail: next.header }));
      }
      this.dispatchEvent(new Event('eof'));
      this.finish(null);
    } catch (e) {
      this.finish({ code: 'replicate_failed', message: e instanceof Error ? e.message : String(e) });
    }
  }

  private finish(error: ChannelError | null) {
    if (this.closed) return;
    this.closed = true;
    this.dispatchEvent(new CustomEvent('closed', { detail: error }));
  }
}

function rtcError(e: unknown, code: string): RtcError {
  return new RtcError({ code, message: e instanceof Error ? e.message : String(e) });
}

const toBytes = (data: Uint8Array | string): Uint8Array => (typeof data === 'string' ? encoder.encode(data) : data);
