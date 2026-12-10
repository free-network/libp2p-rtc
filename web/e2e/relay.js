// Global setup: builds the SDK (wasm, bindings, TypeScript) and rtc-node, and starts a relay
// that browsers reach on /ws. Its address goes to the tests in RELAY_ADDR. Returns the teardown.
import { spawn, spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';

const ROOT = resolve(import.meta.dirname, '..', '..');
const ADMIN = 7730;
const WS = 47730;

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function until(what, check, ms = 60_000) {
  const deadline = Date.now() + ms;
  while (Date.now() < deadline) {
    try {
      const value = await check();
      if (value) return value;
    } catch {
      // not yet
    }
    await sleep(200);
  }
  throw new Error(`timed out waiting for ${what}`);
}

// Shelling out on purpose: these tools are how the SDK and node get built.
function run(cmd, args, cwd = ROOT) {
  const result = spawnSync(cmd, args, { cwd, stdio: 'inherit' });
  if (result.status !== 0) throw new Error(`${cmd} ${args.join(' ')} failed`);
}

export default async function setup() {
  if (!process.env.SKIP_BUILD) {
    run('cargo', ['build', '--target', 'wasm32-unknown-unknown', '-p', 'libp2p-rtc-web']);
    run('wasm-bindgen', ['--target', 'web', '--out-dir', 'web/pkg', 'target/wasm32-unknown-unknown/debug/libp2p_rtc_web.wasm']);
    run('tsc', ['-p', '.'], join(ROOT, 'web'));
    run('cargo', ['build', '--bin', 'rtc-node']);
  }
  const bin = process.env.RTC_NODE || join(ROOT, 'target', 'debug', 'rtc-node');
  const dir = mkdtempSync(join(tmpdir(), 'rtc-web-e2e-'));
  const relay = spawn(bin, [
    '--state-dir', dir, '--ws-listen', `127.0.0.1:${ADMIN}`, '--dns', 'false', '--is-relay',
    '--listen', `/ip4/127.0.0.1/tcp/${WS}/ws`, '--external-addr', `/ip4/127.0.0.1/tcp/${WS}/ws`,
    '--auto-relay', 'false', '--upnp', 'false', '--mdns', 'false', '--nodetrust', 'false',
    '--auto-update', 'false', '--crash-reports', 'false',
  ], { stdio: ['ignore', 'inherit', 'inherit'], env: { ...process.env, RUST_LOG: process.env.RUST_LOG || 'warn' } });
  const peerId = await until('the relay', async () => (await (await fetch(`http://127.0.0.1:${ADMIN}/admin`)).json()).status.peer_id);
  process.env.RELAY_ADDR = `/ip4/127.0.0.1/tcp/${WS}/ws/p2p/${peerId}`;

  return async () => {
    relay.kill();
    await sleep(500);
    rmSync(dir, { recursive: true, force: true });
  };
}
