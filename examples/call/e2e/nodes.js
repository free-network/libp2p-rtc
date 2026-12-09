// Global setup: builds rtc-node and starts a relay (the DHT server everyone bootstraps from) and
// one node per test user, each with a fresh identity. Returns the teardown.
import { spawn, spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, existsSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { APP_PORT } from '../playwright.config.js';

const ROOT = resolve(import.meta.dirname, '..', '..', '..');
export const RELAY_WS = 7720;
/** WebSocket ports of the test users' nodes. */
export const USERS = { alice: 7721, bob: 7722, carol: 7723 };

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

export default async function setup() {
  // Shelling out on purpose: cargo is how the binary gets built.
  const build = spawnSync('cargo', ['build', '--bin', 'rtc-node'], { cwd: ROOT, stdio: 'inherit' });
  if (build.status !== 0) throw new Error('cargo build failed');
  const bin = process.env.RTC_NODE || join(ROOT, 'target', 'debug', process.platform === 'win32' ? 'rtc-node.exe' : 'rtc-node');

  const dir = mkdtempSync(join(tmpdir(), 'rtc-call-e2e-'));
  const children = [];
  const origin = `http://127.0.0.1:${APP_PORT}`;
  const start = (name, ws, args) => {
    const child = spawn(bin, ['--state-dir', join(dir, name), '--ws-listen', `127.0.0.1:${ws}`, '--dns', 'false', ...args], {
      stdio: ['ignore', 'inherit', 'inherit'],
      env: { ...process.env, RUST_LOG: process.env.RUST_LOG || 'warn' },
    });
    children.push(child);
    return until(`${name}'s node`, async () => (await fetch(`http://127.0.0.1:${ws}/admin`)).ok);
  };

  // The relay: public on loopback, so it serves the DHT that resolves peer ids.
  await start('relay', RELAY_WS, ['--is-relay', '--port', '47720', '--listen', '/ip4/127.0.0.1/tcp/47720',
    '--external-addr', '/ip4/127.0.0.1/tcp/47720', '--auto-relay', 'false']);
  const addrsFile = join(dir, 'relay', 'addrs');
  const relay = await until('the relay address', () => existsSync(addrsFile) && readFileSync(addrsFile, 'utf8').split('\n')[0]);
  await Promise.all(Object.entries(USERS).map(([name, ws]) =>
    start(name, ws, ['--listen', '/ip4/127.0.0.1/tcp/0', '--bootstrap', relay, '--reservations', '1', '--allow-origin', origin])));

  return async () => {
    for (const child of children) child.kill();
    await sleep(500);
    rmSync(dir, { recursive: true, force: true });
  };
}
