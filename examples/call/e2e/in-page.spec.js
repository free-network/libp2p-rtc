// A call between two browsers whose nodes run in the page: no rtc-node next to them, only a relay
// they reach over websockets. Browsers can't be dialled, so all media goes through relay circuits.
import { test, expect } from '@playwright/test';

async function user(browser, name) {
  const context = await browser.newContext();
  const page = await context.newPage();
  page.on('pageerror', (e) => console.log(`[${name}] page error: ${e.message}`));
  const label = name[0].toUpperCase() + name.slice(1);
  // Without RELAY_ADDR, the SDK's default: the public relay.
  const bootstrap = process.env.RELAY_ADDR ? `&bootstrap=${encodeURIComponent(process.env.RELAY_ADDR)}` : '';
  await page.goto(`index.html?node=browser&name=${label}${bootstrap}`);
  await expect(page.locator('#status')).toHaveText('connected');
  const debug = () => page.evaluate(() => window.callDebug());
  // Reachable once our hint (`rtc1.` + a base64url peer record) names a circuit through the relay.
  const record = (hint) => Buffer.from((hint ?? '').replace(/^rtc1\./, ''), 'base64url').toString('latin1');
  await expect.poll(async () => record((await debug()).hint), { message: `${name} reserves on the relay` }).toContain('p2p-circuit');
  return { name, label, page, peerId: (await debug()).peerId, debug };
}

async function receives(receiver, sender, { video = 10, audio = 10 } = {}) {
  await expect.poll(async () => {
    const got = (await receiver.debug()).received[sender.peerId];
    return !!got && got.videoFrames >= video && got.audioFrames >= audio;
  }, { message: `${receiver.name} gets ${sender.name}'s media`, timeout: 60_000 }).toBe(true);
}

test('two browsers call each other with in-page nodes, through a relay', async ({ browser }) => {
  const [alice, bob] = await Promise.all([user(browser, 'alice'), user(browser, 'bob')]);

  await alice.page.fill('#peer', bob.peerId);
  await alice.page.fill('#hint', (await bob.debug()).hint);
  await alice.page.click('#start');
  await expect(bob.page.locator('#ring-who')).toContainText('Alice');
  await bob.page.click('#accept');

  for (const u of [alice, bob]) await expect.poll(async () => (await u.debug()).participants.length).toBe(2);
  await receives(alice, bob);
  await receives(bob, alice);

  await alice.page.click('#leave');
  await expect.poll(async () => (await bob.debug()).inCall).toBe(false);
});
