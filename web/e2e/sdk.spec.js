// Two browser tabs, each running a libp2p-rtc node, talk through an rtc-node relay: one is
// reachable only through its relay circuit (as every browser is), the other opens a channel to
// it with its hint.
import { expect, test } from '@playwright/test';

const ECHO = '/test/echo/1';

async function tab(browser) {
  const page = await (await browser.newContext()).newPage();
  page.on('console', (m) => m.type() === 'error' && console.log(`[page] ${m.text()}`));
  await page.goto('/e2e/page.html');
  await expect(page).toHaveTitle('ready');
  return page;
}

test('a browser opens a channel to another browser through a relay', async ({ browser }) => {
  const relay = process.env.RELAY_ADDR;
  const [a, b] = [await tab(browser), await tab(browser)];

  // A: echoes every message back, and is reachable once its hint names a relay circuit.
  const { peerId, hint } = await a.evaluate(async ([relay, ECHO]) => {
    const node = await window.sdk.RtcNode.start({ bootstrap: [relay], storage: false, meshPeers: 0 });
    window.node = node;
    await node.register(ECHO, (channel) => channel.addEventListener('message', (e) => channel.write(e.detail)));
    // A reservation on the relay changes the hint to name the circuit.
    const before = node.hint;
    const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
    while ((await node.status()).reservations.length === 0 || node.hint === before) await sleep(200);
    return { peerId: node.peerId, hint: node.hint };
  }, [relay, ECHO]);
  expect(peerId).toMatch(/^12D3KooW/);

  // B: opens a channel with A's hint, and gets its message back.
  const echoed = await b.evaluate(async ([relay, ECHO, peerId, hint]) => {
    const node = await window.sdk.RtcNode.start({ bootstrap: [relay], storage: false, meshPeers: 0 });
    window.node = node;
    const channel = await node.open(peerId, ECHO, { hint });
    const back = new Promise((r) => channel.addEventListener('message', (e) => r(new TextDecoder().decode(e.detail)), { once: true }));
    await channel.write('ping from the other tab');
    return back;
  }, [relay, ECHO, peerId, hint]);
  expect(echoed).toBe('ping from the other tab');

  // The graph comes from the node, as an SVG, with the relay in it.
  const svg = await b.evaluate(() => window.node.graph());
  expect(svg).toContain('<svg');
  expect(svg).toContain('through a relay');
});

test('buying relay credit runs in a Web Worker and leaves the page responsive', async ({ browser }) => {
  const relay = process.env.RELAY_ADDR;
  const page = await (await browser.newContext()).newPage();
  page.on('console', (m) => m.type() === 'error' && console.log(`[page] ${m.text()}`));
  // Record the workers the SDK starts.
  await page.addInitScript(() => {
    window.workers = [];
    const Real = window.Worker;
    window.Worker = class extends Real {
      constructor(url, options) {
        super(url, options);
        window.workers.push(String(url));
      }
    };
  });
  await page.goto('/e2e/page.html');
  await expect(page).toHaveTitle('ready');
  const { granted, longestPause } = await page.evaluate(async (relay) => {
    const node = await window.sdk.RtcNode.start({ bootstrap: [relay], storage: false, meshPeers: 0 });
    const relayId = relay.split('/p2p/')[1];
    const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
    while (!(await node.status()).connections.some((c) => c.peer === relayId)) await sleep(100);
    // The page's own timer keeps ticking while the node hashes.
    let last = performance.now();
    let longestPause = 0;
    const tick = setInterval(() => {
      const now = performance.now();
      longestPause = Math.max(longestPause, now - last);
      last = now;
    }, 20);
    const granted = await node.buyCredit(relayId, 4 * 1024 * 1024);
    clearInterval(tick);
    return { granted, longestPause };
  }, relay);
  expect(granted).toBeGreaterThanOrEqual(4 * 1024 * 1024);
  expect(await page.evaluate(() => window.workers)).toEqual([expect.stringContaining('pow-worker.js')]);
  expect(longestPause).toBeLessThan(500);
});
