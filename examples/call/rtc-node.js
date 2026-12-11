// A small client for rtc-node's WebSocket protocol, version 2 (PROTOCOL.md). No dependencies.
// It uses the node's regular identity, without Tor.
//
//   const node = await RtcNode.connect('ws://127.0.0.1:7700/v2');
//   await node.register('/chat/1', (channel) => channel.addEventListener('message', ...));
//   const channel = await node.open(peerId, '/chat/1', { hint });
//   channel.sendJSON({ hello: 'world' });

const encoder = new TextEncoder();
const decoder = new TextDecoder();

export class RtcError extends Error {
  constructor({ code, message }) {
    super(message);
    this.code = code;
  }
}

export class RtcNode extends EventTarget {
  #ws;
  #nextId = 1;
  #pending = new Map();   // request id → { resolve, reject }
  #channels = new Map();  // channel id → Channel
  #handlers = new Map();  // protocol → (channel) => void
  peerId = null;
  hint = null;
  limits = null;

  /** Connects and says hello. `url` may carry `?token=…`. */
  static async connect(url) {
    const node = new RtcNode();
    await node.#open(url);
    return node;
  }

  #open(url) {
    return new Promise((resolve, reject) => {
      const ws = new WebSocket(url, 'libp2p-rtc.v2');
      ws.binaryType = 'arraybuffer';
      this.#ws = ws;
      let opened = false;
      ws.onopen = async () => {
        opened = true;
        try {
          // Calls go over clearnet only: Tor is too slow for live media.
          const hello = await this.request('hello', { version: 2, regular: { tor: false } });
          this.peerId = hello.regular.peerId;
          this.hint = hello.regular.hint;
          this.limits = hello.limits;
          resolve();
        } catch (e) {
          reject(e);
        }
      };
      ws.onclose = (e) => {
        if (!opened) reject(new Error(`can't reach the node at ${url}`));
        const gone = new RtcError({ code: 'shutdown', message: e.reason || 'connection to the node closed' });
        for (const { reject: fail } of this.#pending.values()) fail(gone);
        this.#pending.clear();
        for (const channel of this.#channels.values()) channel._closed({ code: 'shutdown', message: gone.message });
        this.#channels.clear();
        this.dispatchEvent(new CustomEvent('close', { detail: { code: e.code, reason: e.reason } }));
      };
      ws.onmessage = (e) => this.#onMessage(e.data);
    });
  }

  close() {
    this.#ws.close();
  }

  request(op, params = {}) {
    const id = this.#nextId++;
    return new Promise((resolve, reject) => {
      this.#pending.set(id, { resolve, reject });
      this.#ws.send(JSON.stringify({ id, op, ...params }));
    });
  }

  /** Accepts channels peers open on `protocol`; `onChannel` gets each one. */
  async register(protocol, onChannel, { framing = 'messages' } = {}) {
    await this.request('register', { protocol, framing });
    this.#handlers.set(protocol, onChannel);
  }

  async unregister(protocol) {
    await this.request('unregister', { protocol });
    this.#handlers.delete(protocol);
  }

  /** Opens a channel to `peer` (connecting first; `hint` speeds that up). */
  async open(peer, protocol, { hint, framing = 'messages' } = {}) {
    const { ch } = await this.request('open', { peer, protocol, hint, framing });
    return this.#channel(ch, peer, protocol);
  }

  status() {
    return this.request('status');
  }

  #channel(id, peer, protocol) {
    const channel = new Channel(this.#ws, (op, params) => this.request(op, params), id, peer, protocol);
    this.#channels.set(id, channel);
    return channel;
  }

  #onMessage(data) {
    if (data instanceof ArrayBuffer) {
      const id = new DataView(data).getUint32(0);
      this.#channels.get(id)?._message(new Uint8Array(data, 4));
      return;
    }
    const msg = JSON.parse(data);
    if (msg.id !== undefined && this.#pending.has(msg.id)) {
      const { resolve, reject } = this.#pending.get(msg.id);
      this.#pending.delete(msg.id);
      return msg.err ? reject(new RtcError(msg.err)) : resolve(msg.ok);
    }
    const channel = this.#channels.get(msg.ch);
    switch (msg.ev) {
      case 'incoming': {
        const created = this.#channel(msg.ch, msg.peer, msg.protocol);
        const handler = this.#handlers.get(msg.protocol);
        if (handler) handler(created);
        else created.reset();
        break;
      }
      case 'credit': channel?._credit(msg.messages); break;
      case 'eof': channel?._event('eof'); break;
      case 'stalled': channel?._event('stalled'); break;
      case 'resumed': channel?._event('resumed'); break;
      case 'closed':
        this.#channels.delete(msg.ch);
        channel?._closed(msg.error);
        break;
      case 'hint':
        if (msg.as !== 'regular') break;
        this.hint = msg.hint;
        this.dispatchEvent(new CustomEvent('hint', { detail: msg.hint }));
        break;
      case 'node':
        this.dispatchEvent(new CustomEvent('node', { detail: msg.event }));
        break;
    }
  }
}

/**
 * One channel. Events: `message` (detail: Uint8Array), `eof`, `stalled`, `resumed`, `credit`,
 * `closed` (detail: null or {code, message}).
 */
export class Channel extends EventTarget {
  #ws;
  #request;
  #queue = [];
  credit = 0;
  closed = false;

  constructor(ws, request, id, peer, protocol) {
    super();
    this.#ws = ws;
    this.#request = request;
    this.id = id;
    this.peer = peer;
    this.protocol = protocol;
  }

  /** Sends now if there's credit; `false` if not (the caller drops or retries). */
  send(data) {
    if (this.closed || this.credit === 0 || this.#queue.length) return false;
    this.#write(data);
    return true;
  }

  /** Sends now, or once credit allows: for messages that mustn't be lost. */
  sendQueued(data) {
    if (this.closed) return;
    if (!this.send(data)) this.#queue.push(data);
  }

  sendJSON(value) {
    this.sendQueued(JSON.stringify(value));
  }

  /** Half-close: we send nothing more. */
  close() {
    if (this.closed) return;
    // Errors mean the channel is gone already; its `closed` event says why.
    this.#flushThen(() => this.#request('close', { ch: this.id }).catch(() => {}));
  }

  reset() {
    if (this.closed) return;
    this.#queue = [];
    this.#request('reset', { ch: this.id }).catch(() => {});
  }

  #flushThen(action) {
    if (!this.#queue.length) return action();
    this.addEventListener('credit', () => this.#flushThen(action), { once: true });
  }

  #write(data) {
    const bytes = typeof data === 'string' ? encoder.encode(data) : data;
    const frame = new Uint8Array(4 + bytes.byteLength);
    new DataView(frame.buffer).setUint32(0, this.id);
    frame.set(bytes, 4);
    this.credit--;
    this.#ws.send(frame);
  }

  _credit(n) {
    this.credit += n;
    while (this.credit > 0 && this.#queue.length) this.#write(this.#queue.shift());
    this.dispatchEvent(new Event('credit'));
  }

  _message(bytes) {
    this.dispatchEvent(new CustomEvent('message', { detail: bytes }));
  }

  _event(name) {
    this.dispatchEvent(new Event(name));
  }

  _closed(error) {
    if (this.closed) return;
    this.closed = true;
    this.dispatchEvent(new CustomEvent('closed', { detail: error || null }));
  }
}

/** Decodes a message as JSON; `null` if it isn't. */
export function json(bytes) {
  try {
    return JSON.parse(decoder.decode(bytes));
  } catch {
    return null;
  }
}
