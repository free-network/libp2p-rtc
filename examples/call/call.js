// Video/audio calls with groups, over rtc-node. See README.md for the protocol.

import { RtcNode, json } from './rtc-node.js';
import { startInPage } from './in-page.js';
import { LocalMedia, RemoteAudio, RemoteVideo, configMessage, audioContext, VIDEO, AUDIO } from './media.js';

const INCOMING = '/call/incoming';
const ANSWER = '/call/answer';
const VIDEO_P = '/call/video';
const AUDIO_P = '/call/audio';
/** Media channels that broke are reopened after this long, while the peer is still in the call. */
const REOPEN_MS = 2000;

const params = new URLSearchParams(location.search);
const nodeUrl = params.get('node') || 'ws://127.0.0.1:7700/v3';
const $ = (id) => document.getElementById(id);

let node = null;
let myName = params.get('name') || localStorage.getItem('call-name') || '';

/**
 * The call we're in, or null.
 *   id            the moderator's peer id (who started it)
 *   moderator     whether that's us
 *   participants  Map peer → { peer, name, hint, muted, videoOff, forceMuted, forceVideoOff }
 *   control       our /call/answer channel to the moderator (participants only)
 *   members       Map peer → their /call/answer channel (moderator only)
 */
let call = null;
/** Invite we're being rung with: { channel, invite }. */
let ringing = null;
/** Invites we sent: peer → { status, channel }. */
const invites = new Map();
/** Our media to each participant: peer → { video, audio, needKey } (channels). */
const outgoing = new Map();
/** Their media: peer → { video: RemoteVideo, audio: RemoteAudio, channels: Set } */
const incoming = new Map();
let mine = { muted: false, videoOff: false };

const media = new LocalMedia({
  onVideo(bytes, isKey) {
    for (const [peer, out] of outgoing) {
      if (!out.video) continue;
      if (isKey) out.needKey = false;
      if (out.needKey) continue;
      // No credit: the receiver is behind. Drop, and restart from a keyframe once it catches up.
      if (!out.video.send(bytes)) {
        out.needKey = true;
        media.requestKeyFrame();
      }
    }
  },
  onAudio(bytes) {
    for (const out of outgoing.values()) out.audio?.send(bytes); // late audio is useless: drop it
  },
});

// ------------------------------------------------------------------ helpers

const shortId = (id) => (id ? `${id.slice(0, 8)}…${id.slice(-4)}` : '');

function log(text) {
  const line = document.createElement('div');
  line.textContent = `${new Date().toLocaleTimeString()} ${text}`;
  $('log').prepend(line);
  while ($('log').childElementCount > 50) $('log').lastChild.remove();
}

function me() {
  return call?.participants.get(node.peerId);
}

/** What we actually send: our own choice, overridden by the moderator. */
function effective(p) {
  return { muted: p.muted || p.forceMuted, videoOff: p.videoOff || p.forceVideoOff };
}

function nameOf(peer) {
  return call?.participants.get(peer)?.name || shortId(peer);
}

// ------------------------------------------------------------------ connecting

async function connect() {
  const inPage = nodeUrl === 'browser';
  $('identities').hidden = !inPage; // a local rtc-node is the identity, whatever the browser
  $('status').textContent = inPage ? 'starting the node in this page…' : `connecting to ${nodeUrl}…`;
  try {
    node = inPage ? await startInPage(params) : await RtcNode.connect(nodeUrl, {
      app: 'Call',
      scopes: { protocols: ['/call/'], status: false },
      // The first time, the node's user allows this page (PROTOCOL.md, Version 3).
      onPermission: (permission) => {
        const ask = document.createElement('button');
        ask.textContent = 'Allow on rtc-node';
        ask.onclick = permission.popup;
        $('status').replaceChildren('this page needs permission to use your node: ', ask);
      },
    });
  } catch (e) {
    $('status').textContent = inPage
      ? `can't start the node in this page: ${e.message}`
      : e.code === 'denied' ? 'not allowed on your node; reload to ask again' : `${e.message} — is rtc-node running?`;
    if (e.code !== 'denied') setTimeout(connect, 3000);
    return;
  }
  $('status').textContent = 'connected';
  $('my-id').textContent = node.peerId;
  node.addEventListener('hint', render);
  node.addEventListener('close', () => {
    leave('lost the connection to the node');
    $('status').textContent = 'node connection lost; reconnecting…';
    setTimeout(connect, 2000);
  });
  await node.register(INCOMING, onInvite);
  await node.register(ANSWER, onAnswer);
  await node.register(VIDEO_P, (ch) => onMedia(ch, 'video'));
  await node.register(AUDIO_P, (ch) => onMedia(ch, 'audio'));
  render();
  autostart();
}

// ------------------------------------------------------------------ ringing

/** Someone invites us: show it, answer `ringing`, and `accepted` / `declined` / `busy` later. */
function onInvite(channel) {
  channel.addEventListener('message', ({ detail }) => {
    const invite = json(detail);
    if (invite?.type !== 'invite') return channel.reset();
    if (call || ringing) {
      channel.sendJSON({ type: 'busy' });
      return channel.close();
    }
    channel.sendJSON({ type: 'ringing' });
    ringing = { channel, invite };
    log(`${invite.name || shortId(invite.from)} is calling`);
    render();
    if (params.get('auto') === 'answer') answerRing(true);
  });
  // The caller gave up.
  const gone = () => {
    if (ringing?.channel === channel) {
      ringing = null;
      log('the caller hung up');
      render();
    }
  };
  channel.addEventListener('eof', gone);
  channel.addEventListener('closed', gone);
}

async function answerRing(accept) {
  if (!ringing) return;
  const { channel, invite } = ringing;
  ringing = null;
  channel.sendJSON({ type: accept ? 'accepted' : 'declined' });
  channel.close();
  render();
  if (accept) await join(invite.call, invite.hint);
}

/** Invites `peer` into our call, starting one (as its moderator) if we're not in any. */
async function invite(peer, hint) {
  peer = peer.trim();
  if (!peer) return;
  if (peer === node.peerId) {
    alert("That's your own ID. To call yourself, open this page as a second identity: another node, or in browser mode another browser, profile or incognito tab.");
    return;
  }
  if (!call) await startCall();
  invites.set(peer, { status: 'calling…' });
  render();
  try {
    const channel = await node.open(peer, INCOMING, { hint: hint?.trim() || undefined });
    invites.set(peer, { status: 'calling…', channel });
    const moderator = call.participants.get(call.id);
    channel.sendJSON({ type: 'invite', call: call.id, from: node.peerId, name: myName, hint: moderator?.hint || node.hint });
    channel.addEventListener('message', ({ detail }) => {
      const reply = json(detail);
      const status = { ringing: 'ringing', accepted: 'accepted', declined: 'declined', busy: 'busy' }[reply?.type];
      if (!status) return;
      invites.set(peer, { status, channel });
      if (status !== 'ringing') channel.close();
      render();
    });
    channel.addEventListener('closed', () => {
      if (invites.get(peer)?.status === 'ringing' || invites.get(peer)?.status === 'calling…') invites.set(peer, { status: 'no answer' });
      render();
    });
  } catch (e) {
    invites.set(peer, { status: `failed: ${e.code === 'not_found' ? 'peer not found (try with their hint)' : e.message}` });
    render();
  }
}

function cancelInvite(peer) {
  invites.get(peer)?.channel?.reset();
  invites.delete(peer);
  render();
}

// ------------------------------------------------------------------ the call

async function startMedia() {
  audioContext(); // on the click that started or answered the call
  await media.start($('preview'));
  media.muted = mine.muted;
  media.videoOff = mine.videoOff;
}

async function startCall() {
  call = { id: node.peerId, moderator: true, participants: new Map(), members: new Map() };
  call.participants.set(node.peerId, participant(node.peerId, myName, node.hint, mine));
  log('call started; you are the moderator');
  await startMedia();
  broadcast();
}

function participant(peer, name, hint, state = {}) {
  return { peer, name: String(name || '').slice(0, 60), hint, muted: !!state.muted, videoOff: !!state.videoOff, forceMuted: false, forceVideoOff: false };
}

/** Joins the call whose moderator is `id`, over /call/answer. */
async function join(id, hint) {
  call = { id, moderator: false, participants: new Map(), control: null };
  render();
  await startMedia();
  let control;
  try {
    control = await node.open(id, ANSWER, { hint });
  } catch (e) {
    return leave(`couldn't reach the call: ${e.message}`);
  }
  if (!call || call.id !== id) return control.reset();
  call.control = control;
  control.sendJSON({ type: 'join', name: myName, hint: node.hint, ...mine });
  control.addEventListener('message', ({ detail }) => {
    const msg = json(detail);
    if (msg?.type === 'state') applyState(msg);
    else if (msg?.type === 'ended') leave('the moderator ended the call');
    else if (msg?.type === 'removed') leave('the moderator removed you');
    else if (msg?.type === 'error') leave(`the call refused: ${msg.reason}`);
  });
  control.addEventListener('closed', ({ detail }) => {
    if (call?.control === control) leave(detail ? `lost the call (${detail.code})` : 'the call is over');
  });
  log(`joined ${shortId(id)}'s call`);
}

/** Moderator: someone answers. Their channel stays open for as long as they're in the call. */
function onAnswer(channel) {
  channel.addEventListener('message', ({ detail }) => {
    const msg = json(detail);
    if (!call?.moderator) {
      channel.sendJSON({ type: 'error', reason: 'no call here' });
      return channel.close();
    }
    if (msg?.type === 'join') {
      call.members.get(channel.peer)?.reset(); // rejoined: the old channel is stale
      call.members.set(channel.peer, channel);
      call.participants.set(channel.peer, participant(channel.peer, msg.name, msg.hint, msg));
      invites.delete(channel.peer);
      log(`${msg.name || shortId(channel.peer)} joined`);
      broadcast();
    } else if (msg?.type === 'update') {
      const p = call.participants.get(channel.peer);
      if (!p) return;
      p.muted = !!msg.muted;
      p.videoOff = !!msg.videoOff;
      broadcast();
    }
  });
  const left = () => {
    if (call?.moderator && call.members.get(channel.peer) === channel) {
      call.members.delete(channel.peer);
      call.participants.delete(channel.peer);
      log(`${nameOf(channel.peer)} left`);
      broadcast();
    }
  };
  channel.addEventListener('eof', () => (left(), channel.close()));
  channel.addEventListener('closed', left);
}

/** Moderator: sends the state to everyone and applies it here. */
function broadcast() {
  if (!call?.moderator) return;
  const state = { type: 'state', call: call.id, moderator: node.peerId, participants: [...call.participants.values()] };
  for (const channel of call.members.values()) channel.sendJSON(state);
  applyState(state);
}

function applyState(state) {
  if (!call) return;
  call.participants = new Map(state.participants.map((p) => [p.peer, p]));
  const self = me();
  if (self) {
    const { muted, videoOff } = effective(self);
    if (media.videoOff && !videoOff) media.requestKeyFrame(); // receivers resync at once
    media.muted = muted;
    media.videoOff = videoOff;
  }
  // Mesh: our media to everyone else in the call, and nobody else.
  for (const peer of outgoing.keys()) if (!call.participants.has(peer)) closeOutgoing(peer);
  for (const p of call.participants.values()) if (p.peer !== node.peerId && !outgoing.has(p.peer)) openOutgoing(p);
  for (const [peer, remote] of incoming) {
    const p = call.participants.get(peer);
    remote.audio.muted = !p || effective(p).muted; // forced mute holds even if the sender ignores it
  }
  render();
}

async function openOutgoing(p) {
  const out = { video: null, audio: null, needKey: true };
  outgoing.set(p.peer, out);
  const open = async (protocol, config) => {
    const channel = await node.open(p.peer, protocol, { hint: p.hint });
    channel.sendQueued(configMessage(config));
    channel.addEventListener('closed', () => {
      if (outgoing.get(p.peer) !== out) return;
      closeOutgoing(p.peer);
      setTimeout(() => call?.participants.has(p.peer) && !outgoing.has(p.peer) && openOutgoing(call.participants.get(p.peer)), REOPEN_MS);
    });
    return channel;
  };
  try {
    const [video, audio] = await Promise.all([
      media.hasVideo ? open(VIDEO_P, { codec: VIDEO.codec, width: VIDEO.width, height: VIDEO.height }) : null,
      media.hasAudio ? open(AUDIO_P, { codec: AUDIO.codec, sampleRate: AUDIO.sampleRate, channels: AUDIO.channels }) : null,
    ]);
    if (outgoing.get(p.peer) !== out) return [video, audio].forEach((c) => c?.reset());
    Object.assign(out, { video, audio });
    media.requestKeyFrame();
  } catch (e) {
    log(`no media to ${nameOf(p.peer)} yet: ${e.message}`);
    if (outgoing.get(p.peer) === out) outgoing.delete(p.peer);
    setTimeout(() => call?.participants.has(p.peer) && !outgoing.has(p.peer) && openOutgoing(call.participants.get(p.peer)), REOPEN_MS);
  }
}

function closeOutgoing(peer) {
  const out = outgoing.get(peer);
  outgoing.delete(peer);
  out?.video?.reset();
  out?.audio?.reset();
}

/** A participant's media to us. Only accepted while we're in a call. */
function onMedia(channel, kind) {
  if (!call) return channel.reset();
  let remote = incoming.get(channel.peer);
  if (!remote) {
    remote = { video: new RemoteVideo(document.createElement('canvas')), audio: new RemoteAudio(), channels: new Set() };
    incoming.set(channel.peer, remote);
  }
  remote.channels.add(channel);
  const p = call.participants.get(channel.peer);
  remote.audio.muted = !!p && effective(p).muted;
  channel.addEventListener('message', ({ detail }) => {
    const sender = call?.participants.get(channel.peer);
    // Forced video-off holds even if the sender ignores it.
    if (kind === 'video' && !(sender?.forceVideoOff)) remote.video.handle(detail);
    if (kind === 'audio') remote.audio.handle(detail);
  });
  channel.addEventListener('closed', () => {
    remote.channels.delete(channel);
    if (remote.channels.size === 0 && incoming.get(channel.peer) === remote) {
      incoming.delete(channel.peer);
      remote.video.close();
      remote.audio.close();
    }
    render();
  });
  render();
}

function setMine(change) {
  Object.assign(mine, change);
  if (!call) return render();
  if (call.moderator) {
    Object.assign(call.participants.get(node.peerId), change);
    broadcast();
  } else {
    call.control?.sendJSON({ type: 'update', ...mine });
    const self = me();
    if (self) Object.assign(self, change);
    applyState({ participants: [...call.participants.values()] });
  }
}

/** Moderator powers. */
function moderate(peer, change) {
  if (!call?.moderator) return;
  if (change === 'remove') {
    const channel = call.members.get(peer);
    call.members.delete(peer);
    call.participants.delete(peer);
    channel?.sendJSON({ type: 'removed' });
    channel?.close();
    log(`removed ${nameOf(peer)}`);
  } else {
    Object.assign(call.participants.get(peer) || {}, change);
  }
  broadcast();
}

function leave(why) {
  if (!call) return;
  if (call.moderator) {
    for (const channel of call.members.values()) {
      channel.sendJSON({ type: 'ended' });
      channel.close();
    }
  } else {
    call.control?.close();
  }
  call = null;
  for (const peer of [...outgoing.keys()]) closeOutgoing(peer);
  for (const remote of incoming.values()) for (const channel of remote.channels) channel.reset();
  incoming.clear();
  invites.clear();
  media.stop();
  log(why || 'left the call');
  render();
}

// ------------------------------------------------------------------ UI

function button(text, onclick, extra = {}) {
  const b = document.createElement('button');
  b.textContent = text;
  b.onclick = onclick;
  Object.assign(b, extra);
  return b;
}

/** One tile per other participant; canvases are kept across renders. */
const tiles = new Map();

function render() {
  if (!node) return;
  $('my-hint').value = node.hint || '';
  $('idle').hidden = !!call;
  $('in-call').hidden = !call;
  $('ring').hidden = !ringing;
  if (ringing) {
    $('ring-who').textContent = `${ringing.invite.name || 'Someone'} (${shortId(ringing.invite.from)}) is calling you` +
      (ringing.invite.call !== ringing.invite.from ? ` into ${shortId(ringing.invite.call)}'s call` : '');
  }
  $('invites').replaceChildren(...[...invites].map(([peer, { status }]) => {
    const row = document.createElement('div');
    row.className = 'invite';
    row.append(`${shortId(peer)}: ${status} `);
    if (status === 'ringing' || status === 'calling…') row.append(button('Cancel', () => cancelInvite(peer)));
    return row;
  }));
  if (!call) {
    for (const tile of tiles.values()) tile.remove();
    tiles.clear();
    return;
  }

  const self = me();
  const forced = self ? { muted: self.forceMuted, videoOff: self.forceVideoOff } : {};
  $('call-title').textContent = call.moderator ? 'Your call (you moderate)' : `${nameOf(call.id)}'s call`;
  $('mute').textContent = mine.muted ? 'Unmute' : 'Mute';
  $('mute').disabled = !!forced.muted;
  $('camera').textContent = mine.videoOff ? 'Camera on' : 'Camera off';
  $('camera').disabled = !!forced.videoOff;
  $('forced').textContent = [forced.muted && 'the moderator muted you', forced.videoOff && 'the moderator turned your camera off'].filter(Boolean).join(' · ');
  $('leave').textContent = call.moderator ? 'End call' : 'Leave';
  $('self-label').textContent = `${myName || 'You'} (you)${self && effective(self).muted ? ' · muted' : ''}`;
  $('preview').classList.toggle('off', !!self && effective(self).videoOff);

  // Tiles.
  for (const [peer, tile] of tiles) {
    if (!call.participants.has(peer)) {
      tile.remove();
      tiles.delete(peer);
    }
  }
  for (const p of call.participants.values()) {
    if (p.peer === node.peerId) continue;
    let tile = tiles.get(p.peer);
    if (!tile) {
      tile = document.createElement('div');
      tile.className = 'tile';
      tile.dataset.peer = p.peer;
      tile.innerHTML = '<div class="screen"></div><div class="label"></div><div class="controls"></div>';
      $('tiles').append(tile);
      tiles.set(p.peer, tile);
    }
    const remote = incoming.get(p.peer);
    const screen = tile.querySelector('.screen');
    if (remote && screen.firstChild !== remote.video.canvas) screen.replaceChildren(remote.video.canvas);
    const state = effective(p);
    tile.classList.toggle('off', state.videoOff || !remote);
    tile.querySelector('.label').textContent = [
      p.name || shortId(p.peer),
      p.peer === call.id ? 'moderator' : '',
      state.muted ? (p.forceMuted ? 'muted by moderator' : 'muted') : '',
      state.videoOff ? (p.forceVideoOff ? 'camera off by moderator' : 'camera off') : '',
      remote ? '' : 'connecting…',
    ].filter(Boolean).join(' · ');
    const controls = tile.querySelector('.controls');
    controls.replaceChildren();
    if (call.moderator) {
      controls.append(
        button(p.forceMuted ? 'Allow audio' : 'Force mute', () => moderate(p.peer, { forceMuted: !p.forceMuted })),
        button(p.forceVideoOff ? 'Allow video' : 'Force video off', () => moderate(p.peer, { forceVideoOff: !p.forceVideoOff })),
        button('Remove', () => moderate(p.peer, 'remove')),
      );
    }
  }
  $('alone').hidden = call.participants.size > 1;
}

$('name').value = myName;
$('name').oninput = () => {
  myName = $('name').value;
  localStorage.setItem('call-name', myName);
};
$('copy-id').onclick = () => navigator.clipboard.writeText(node.peerId);
$('copy-hint').onclick = () => navigator.clipboard.writeText(node.hint);
$('start').onclick = () => invite($('peer').value, $('hint').value);
$('add').onclick = () => {
  invite($('add-peer').value, $('add-hint').value);
  $('add-peer').value = $('add-hint').value = '';
};
$('accept').onclick = () => answerRing(true);
$('decline').onclick = () => answerRing(false);
$('mute').onclick = () => setMine({ muted: !mine.muted });
$('camera').onclick = () => setMine({ videoOff: !mine.videoOff });
$('leave').onclick = () => leave();

/** For tests and demos: `?auto=call:<peer>[,hint]` calls at once, `?auto=answer` accepts rings. */
function autostart() {
  const auto = params.get('auto') || '';
  if (auto.startsWith('call:')) {
    const [peer, hint] = auto.slice(5).split(',');
    invite(peer, hint);
  }
}

/** A snapshot for tests: who's in the call, and how much of each participant's media arrived. */
window.callDebug = () => ({
  peerId: node?.peerId,
  hint: node?.hint,
  inCall: !!call,
  moderator: call?.moderator ?? false,
  callId: call?.id ?? null,
  ringing: ringing ? { from: ringing.invite.from, call: ringing.invite.call } : null,
  invites: Object.fromEntries([...invites].map(([peer, { status }]) => [peer, status])),
  sending: { muted: media.muted, videoOff: media.videoOff, video: media.hasVideo, audio: media.hasAudio },
  participants: call ? [...call.participants.values()] : [],
  received: Object.fromEntries([...incoming].map(([peer, r]) => [peer, { videoFrames: r.video.frames, audioFrames: r.audio.frames }])),
});
window.callActions = { invite, answerRing, setMine, moderate, leave };

connect();
