// A small client for rtc-node's WebSocket protocol, version 3 (PROTOCOL.md). No dependencies.
// It uses the node's regular identity, without Tor, and asks the node's user for permission the
// first time: `onPermission` gets `{ ui, popup, redirect }` to show a prompt with (popups need a
// click). The token it gets is kept in localStorage, per node.
//
//   const node = await RtcNode.connect('ws://127.0.0.1:7700/v3', {
//     app: 'Chat', scopes: { protocols: ['/chat/'] }, onPermission: (p) => button.onclick = p.popup });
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

  #granted = null;         // the pending permission: { resolve, reject }

  /** Connects, says hello and, if needed, gets permission. `url` may carry `?token=…` (the
   * node's --token, which needs no permission). */
  static async connect(url, options = {}) {
    // A permission popup that the node sent back here with a code: the opener got the answer.
    if (window.opener && /[#&]rtc-(code|denied)/.test(location.hash)) {
      window.close();
      return new Promise(() => {});
    }
    const node = new RtcNode();
    await node.#open(url, options);
    return node;
  }

  #open(url, { app = document.title || 'An app', scopes = { protocols: ['/'], status: false }, onPermission = () => {} }) {
    const key = `rtc-node-token:${url.split('?')[0]}`;
    const load = () => { try { return localStorage.getItem(key); } catch { return null; } };
    const store = (token) => { try { token ? localStorage.setItem(key, token) : localStorage.removeItem(key); } catch { /* private window */ } };
    return new Promise((resolve, reject) => {
      const ws = new WebSocket(url, 'libp2p-rtc.v3');
      ws.binaryType = 'arraybuffer';
      this.#ws = ws;
      let opened = false;
      ws.onopen = async () => {
        opened = true;
        try {
          // Back from the redirect flow: the code, if the state is the one we left with.
          const back = new URLSearchParams(location.hash.slice(1));
          const code = back.get('state') && back.get('state') === sessionStorage.getItem('rtc-node-state') ? back.get('rtc-code') : null;
          if (back.has('state')) history.replaceState(null, '', location.pathname + location.search);
          const state = crypto.randomUUID();
          sessionStorage.setItem('rtc-node-state', state);
          const auth = code ? { code } : load() ? { token: load() } : null;
          // Calls go over clearnet only: Tor is too slow for live media.
          let hello = await this.request('hello', {
            version: 3, regular: { tor: false }, app, scopes, auth, recvCredit: true,
            returnTo: location.origin + location.pathname + location.search, state,
          });
          if (hello.challenge) {
            if (hello.rejected) store(null);
            const ui = hello.challenge.ui;
            const granted = new Promise((ok, fail) => { this.#granted = { resolve: ok, reject: fail }; });
            onPermission({
              ui,
              // A popup keeps this page; blocked (no click), it falls back to the redirect.
              popup: () => window.open(ui, 'rtc-node-permission', 'popup,width=520,height=560') || (location.href = ui),
              redirect: () => { location.href = ui; },
            });
            const answer = await granted;
            store(answer.token);
            hello = answer.hello;
          } else if (hello.token) {
            store(hello.token);
          }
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
    // Older nodes don't know receive credit, and send as fast as the WebSocket takes it.
    const window = this.limits.recvCredit ? this.limits.window : 0;
    const channel = new Channel(this.#ws, (op, params) => this.request(op, params), id, peer, protocol, window);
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
      case 'auth':
        if (msg.granted) this.#granted?.resolve(msg);
        else this.#granted?.reject(new RtcError({ code: 'denied', message: 'the node\'s user said no' }));
        this.#granted = null;
        break;
      case 'incoming': {
        const created = this.#channel(msg.ch, msg.peer, msg.protocol);
        const handler = this.#handlers.get(msg.protocol);
        if (handler) handler(created);
        else created.reset();
        break;
      }
      case 'credit': channel?._credit(msg.messages); break;
      case 'eof': channel?._eof(); break;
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
 *
 * `message` events come as fast as the peer sends. To make the peer wait for a slow consumer,
 * read `readable` instead.
 */
export class Channel extends EventTarget {
  #ws;
  #request;
  #queue = [];
  /** Receive credit to return to the node, and the window it's returned in halves of. */
  #owed = 0;
  #window;
  #readable = null;
  /** `readable` only: messages not read yet, what ended them, and the read waiting for one. */
  #inbox = [];
  #ended = null;
  #wake = null;
  credit = 0;
  closed = false;

  constructor(ws, request, id, peer, protocol, window = 0) {
    super();
    this.#ws = ws;
    this.#request = request;
    this.id = id;
    this.peer = peer;
    this.protocol = protocol;
    this.#window = window;
  }

  /**
   * The channel's messages as a ReadableStream of Uint8Arrays, instead of `message` events: the
   * node sends only what has been read, plus a window, so the peer's sends wait for a slow
   * reader. Take it before the first message arrives (right after `open`, or in the `register`
   * handler). Cancelling it resets the channel.
   */
  get readable() {
    this.#readable ??= new ReadableStream({
      pull: async (controller) => {
        if (!this.#inbox.length && !this.#ended) await new Promise((resolve) => { this.#wake = resolve; });
        if (this.#inbox.length) {
          controller.enqueue(this.#inbox.shift());
          this.#consumed();
        } else if (this.#ended.error) {
          controller.error(new RtcError(this.#ended.error));
        } else {
          controller.close();
        }
      },
      cancel: () => this.reset(),
    }, { highWaterMark: 0 });
    return this.#readable;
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
    if (this.#readable) {
      this.#inbox.push(bytes);
      this.#wake?.();
      return;
    }
    this.dispatchEvent(new CustomEvent('message', { detail: bytes }));
    this.#consumed();
  }

  /** Returns a read message's credit to the node, half a window at a time. */
  #consumed() {
    if (!this.#window || this.closed || ++this.#owed < this.#window / 2) return;
    this.#request('credit', { ch: this.id, messages: this.#owed }).catch(() => {});
    this.#owed = 0;
  }

  _eof() {
    this.#end({});
    this._event('eof');
  }

  /** `readable` ends after the messages it still holds. */
  #end(how) {
    this.#ended ??= how;
    this.#wake?.();
  }

  _event(name) {
    this.dispatchEvent(new Event(name));
  }

  _closed(error) {
    if (this.closed) return;
    this.closed = true;
    this.#end({ error });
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
