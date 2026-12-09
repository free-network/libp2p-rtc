// Media for the call example, on WebCodecs: the camera as VP8, the microphone as Opus, each
// encoded once and fanned out to every participant; and per-peer decoding and playback.
//
// Wire format of /call/video and /call/audio messages:
//   0 | JSON config          first message: { codec, width, height } or { codec, sampleRate, channels }
//   1 | f64 timestamp | data  key chunk (audio chunks are all key)
//   2 | f64 timestamp | data  delta chunk

const encoder = new TextEncoder();
const decoder = new TextDecoder();

export const VIDEO = { codec: 'vp8', width: 640, height: 360, framerate: 20, bitrate: 600_000, keyEvery: 40 };
export const AUDIO = { codec: 'opus', sampleRate: 48_000, channels: 1, frame: 960, bitrate: 32_000 };

export function configMessage(config) {
  const json = encoder.encode(JSON.stringify(config));
  const bytes = new Uint8Array(1 + json.length);
  bytes[0] = 0;
  bytes.set(json, 1);
  return bytes;
}

function chunkMessage(chunk) {
  const bytes = new Uint8Array(9 + chunk.byteLength);
  bytes[0] = chunk.type === 'key' ? 1 : 2;
  new DataView(bytes.buffer).setFloat64(1, chunk.timestamp);
  chunk.copyTo(bytes.subarray(9));
  return bytes;
}

function parse(bytes) {
  if (bytes[0] === 0) return { config: JSON.parse(decoder.decode(bytes.subarray(1))) };
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  return { type: bytes[0] === 1 ? 'key' : 'delta', timestamp: view.getFloat64(1), data: bytes.subarray(9) };
}

// The microphone tap: hands 128-sample blocks to the main thread.
const TAP = `class Tap extends AudioWorkletProcessor {
  process(inputs) { const block = inputs[0][0]; if (block) this.port.postMessage(block.slice(0)); return true; }
}
registerProcessor('tap', Tap);`;

/** The audio context everything plays through; created on a user gesture. */
let context = null;
export function audioContext() {
  context ??= new AudioContext({ sampleRate: AUDIO.sampleRate });
  if (context.state === 'suspended') context.resume();
  return context;
}

/**
 * Camera and microphone, encoded. `onVideo(bytes, isKey)` and `onAudio(bytes)` get each chunk as
 * a ready message. Set `muted` / `videoOff` to stop encoding; `requestKeyFrame()` for newcomers.
 */
export class LocalMedia {
  muted = false;
  videoOff = false;
  hasVideo = false;
  hasAudio = false;
  #stream = null;
  #timer = null;
  #frames = 0;
  #keyRequested = true;
  #videoEncoder = null;
  #audioEncoder = null;
  #audioNodes = [];

  constructor({ onVideo, onAudio }) {
    this.onVideo = onVideo;
    this.onAudio = onAudio;
  }

  /** Asks for the camera and microphone; works with either or neither. */
  async start(preview) {
    for (const constraints of [{ audio: true, video: { width: VIDEO.width, height: VIDEO.height } }, { audio: true }, { video: true }]) {
      try {
        this.#stream = await navigator.mediaDevices.getUserMedia(constraints);
        break;
      } catch {
        // try with less
      }
    }
    if (!this.#stream) return;
    preview.srcObject = this.#stream;
    if (this.#stream.getVideoTracks().length) await this.#startVideo(preview);
    if (this.#stream.getAudioTracks().length) await this.#startAudio();
  }

  async #startVideo(preview) {
    // Frames go through a canvas, so every sender sends the same size whatever the camera gives.
    const canvas = new OffscreenCanvas(VIDEO.width, VIDEO.height);
    const ctx = canvas.getContext('2d');
    this.#videoEncoder = new VideoEncoder({
      output: (chunk) => this.onVideo(chunkMessage(chunk), chunk.type === 'key'),
      error: (e) => console.error('video encoder', e),
    });
    this.#videoEncoder.configure({
      codec: VIDEO.codec, width: VIDEO.width, height: VIDEO.height,
      bitrate: VIDEO.bitrate, framerate: VIDEO.framerate, latencyMode: 'realtime',
    });
    this.hasVideo = true;
    await preview.play().catch(() => {});
    this.#timer = setInterval(() => {
      if (this.videoOff || preview.readyState < 2 || this.#videoEncoder.encodeQueueSize > 2) return;
      ctx.drawImage(preview, 0, 0, VIDEO.width, VIDEO.height);
      const frame = new VideoFrame(canvas, { timestamp: Math.round(performance.now() * 1000) });
      const keyFrame = this.#keyRequested || this.#frames % VIDEO.keyEvery === 0;
      this.#keyRequested = false;
      this.#frames++;
      this.#videoEncoder.encode(frame, { keyFrame });
      frame.close();
    }, 1000 / VIDEO.framerate);
  }

  async #startAudio() {
    const ctx = audioContext();
    await ctx.audioWorklet.addModule(URL.createObjectURL(new Blob([TAP], { type: 'text/javascript' })));
    this.#audioEncoder = new AudioEncoder({
      output: (chunk) => this.onAudio(chunkMessage(chunk)),
      error: (e) => console.error('audio encoder', e),
    });
    this.#audioEncoder.configure({ codec: AUDIO.codec, sampleRate: AUDIO.sampleRate, numberOfChannels: AUDIO.channels, bitrate: AUDIO.bitrate });
    const source = ctx.createMediaStreamSource(this.#stream);
    const tap = new AudioWorkletNode(ctx, 'tap');
    // The worklet only runs while connected to the output; a silent gain keeps it there.
    const silent = ctx.createGain();
    silent.gain.value = 0;
    source.connect(tap).connect(silent).connect(ctx.destination);
    this.#audioNodes = [source, tap, silent];
    const pending = new Float32Array(AUDIO.frame);
    let filled = 0;
    let timestamp = 0;
    tap.port.onmessage = ({ data: block }) => {
      for (let i = 0; i < block.length; ) {
        const n = Math.min(block.length - i, AUDIO.frame - filled);
        pending.set(block.subarray(i, i + n), filled);
        filled += n;
        i += n;
        if (filled === AUDIO.frame) {
          filled = 0;
          timestamp += (AUDIO.frame / AUDIO.sampleRate) * 1e6;
          if (this.muted) continue;
          const data = new AudioData({
            format: 'f32-planar', sampleRate: AUDIO.sampleRate, numberOfFrames: AUDIO.frame,
            numberOfChannels: 1, timestamp, data: pending.slice(0),
          });
          this.#audioEncoder.encode(data);
          data.close();
        }
      }
    };
    this.hasAudio = true;
  }

  requestKeyFrame() {
    this.#keyRequested = true;
  }

  stop() {
    clearInterval(this.#timer);
    for (const node of this.#audioNodes) node.disconnect();
    for (const coder of [this.#videoEncoder, this.#audioEncoder]) if (coder && coder.state !== 'closed') coder.close();
    this.#stream?.getTracks().forEach((t) => t.stop());
    this.#stream = null;
    this.hasVideo = this.hasAudio = false;
  }
}

/** One participant's video, drawn on `canvas`. */
export class RemoteVideo {
  frames = 0;
  #decoder = null;
  #config = null;
  #needKey = true;

  constructor(canvas) {
    this.canvas = canvas;
    this.ctx = canvas.getContext('2d');
  }

  handle(bytes) {
    const msg = parse(bytes);
    if (msg.config) return this.#configure(msg.config);
    if (!this.#decoder || this.#decoder.state !== 'configured') return;
    if (this.#needKey && msg.type !== 'key') return;
    this.#needKey = false;
    // Falling behind: skip to the next keyframe rather than show old video.
    if (this.#decoder.decodeQueueSize > 10 && msg.type !== 'key') {
      this.#needKey = true;
      return;
    }
    this.#decoder.decode(new EncodedVideoChunk({ type: msg.type, timestamp: msg.timestamp, data: msg.data }));
  }

  #configure(config) {
    this.#config = config;
    this.canvas.width = config.width;
    this.canvas.height = config.height;
    this.#decoder?.state !== 'closed' && this.#decoder?.close();
    this.#decoder = new VideoDecoder({
      output: (frame) => {
        this.ctx.drawImage(frame, 0, 0, this.canvas.width, this.canvas.height);
        frame.close();
        this.frames++;
      },
      error: (e) => {
        console.warn('video decoder', e);
        this.#configure(this.#config); // start over at the next keyframe
      },
    });
    this.#decoder.configure({ codec: config.codec, codedWidth: config.width, codedHeight: config.height, optimizeForLatency: true });
    this.#needKey = true;
  }

  close() {
    if (this.#decoder?.state !== 'closed') this.#decoder?.close();
  }
}

/** One participant's audio, played with a small jitter buffer. */
export class RemoteAudio {
  frames = 0;
  muted = false;
  #decoder = null;
  #next = 0;

  handle(bytes) {
    const msg = parse(bytes);
    if (msg.config) return this.#configure(msg.config);
    if (!this.#decoder || this.#decoder.state !== 'configured' || this.muted) return;
    this.#decoder.decode(new EncodedAudioChunk({ type: 'key', timestamp: msg.timestamp, data: msg.data }));
  }

  #configure(config) {
    this.#decoder?.state !== 'closed' && this.#decoder?.close();
    this.#decoder = new AudioDecoder({
      output: (data) => this.#play(data),
      error: (e) => console.warn('audio decoder', e),
    });
    this.#decoder.configure({ codec: config.codec, sampleRate: config.sampleRate, numberOfChannels: config.channels });
  }

  #play(data) {
    const ctx = audioContext();
    const buffer = ctx.createBuffer(1, data.numberOfFrames, data.sampleRate);
    data.copyTo(buffer.getChannelData(0), { planeIndex: 0, format: 'f32-planar' });
    data.close();
    const now = ctx.currentTime;
    // Behind (a gap): restart 60 ms ahead. Too far ahead (a burst): drop to keep latency low.
    if (this.#next < now) this.#next = now + 0.06;
    if (this.#next > now + 0.3) return;
    const source = ctx.createBufferSource();
    source.buffer = buffer;
    source.connect(ctx.destination);
    source.start(this.#next);
    this.#next += buffer.duration;
    this.frames++;
  }

  close() {
    if (this.#decoder?.state !== 'closed') this.#decoder?.close();
  }
}
