// Calls between real rtc-nodes, in Chromium tabs with a fake camera and microphone.
import { test, expect } from '@playwright/test';
import { USERS } from './nodes.js';

/** Opens the app for `name` on their own node, in their own browser context. */
async function user(browser, name) {
  const context = await browser.newContext();
  const page = await context.newPage();
  page.on('pageerror', (e) => console.log(`[${name}] page error: ${e.message}`));
  const label = name[0].toUpperCase() + name.slice(1);
  await page.goto(`/index.html?node=ws://127.0.0.1:${USERS[name]}/v3&name=${label}`);
  // First visit: the node asks its user, in a popup on the node's own page (protocol v3).
  const popup = page.waitForEvent('popup');
  await page.getByRole('button', { name: 'Allow on rtc-node' }).click();
  const approval = await popup;
  await expect(approval.getByRole('heading')).toHaveText('Allow “Call”?');
  await approval.getByRole('button', { name: 'Allow' }).click();
  await expect(page.locator('#status')).toHaveText('connected');
  const peerId = await page.evaluate(() => window.callDebug().peerId);
  return { name, label, page, context, peerId, debug: () => page.evaluate(() => window.callDebug()) };
}

/** Waits until `receiver` has decoded at least `video` frames and played `audio` frames from `sender`. */
async function receives(receiver, sender, { video = 10, audio = 10 } = {}) {
  await expect.poll(async () => {
    const got = (await receiver.debug()).received[sender.peerId];
    return !!got && got.videoFrames >= video && got.audioFrames >= audio;
  }, { message: `${receiver.name} gets ${sender.name}'s media`, timeout: 45_000 }).toBe(true);
}

/** How much `receiver` got from `sender` over `ms`: to check that a stream stopped. */
async function growth(receiver, sender, kind, ms = 2000) {
  const count = async () => (await receiver.debug()).received[sender.peerId]?.[kind] ?? 0;
  const before = await count();
  await receiver.page.waitForTimeout(ms);
  return (await count()) - before;
}

async function ring(caller, callee, { from = caller } = {}) {
  await expect(callee.page.locator('#ring')).toBeVisible();
  await expect(callee.page.locator('#ring-who')).toContainText(from.label);
}

test.afterEach(async ({ browser }) => {
  for (const context of browser.contexts()) await context.close();
});

test('two people call by peer id alone, and see and hear each other', async ({ browser }) => {
  const [alice, bob] = await Promise.all([user(browser, 'alice'), user(browser, 'bob')]);

  // Only the peer id: Alice's node finds Bob's through the DHT.
  await alice.page.fill('#peer', bob.peerId);
  await alice.page.click('#start');
  await ring(alice, bob);
  await expect(alice.page.locator('#invites')).toContainText('ringing');
  await bob.page.click('#accept');

  for (const u of [alice, bob]) await expect.poll(async () => (await u.debug()).participants.length).toBe(2);
  expect((await alice.debug()).moderator).toBe(true);
  expect((await bob.debug()).callId).toBe(alice.peerId);
  await receives(alice, bob);
  await receives(bob, alice);
  await expect(alice.page.locator(`.tile[data-peer="${bob.peerId}"] canvas`)).toBeVisible();

  // Muting yourself stops your audio for everyone, and shows.
  await bob.page.click('#mute');
  await expect(alice.page.locator(`.tile[data-peer="${bob.peerId}"] .label`)).toContainText('muted');
  expect(await growth(alice, bob, 'audioFrames')).toBeLessThan(10);
  expect(await growth(alice, bob, 'videoFrames')).toBeGreaterThan(5);

  // The moderator ends it for everyone.
  await alice.page.click('#leave');
  await expect.poll(async () => (await bob.debug()).inCall).toBe(false);
});

test('group call: the moderator invites, mutes, hides and removes participants', async ({ browser }) => {
  test.setTimeout(240_000); // three nodes, a full mesh, and several checks that streams stopped
  const [alice, bob, carol] = await Promise.all(['alice', 'bob', 'carol'].map((n) => user(browser, n)));

  await alice.page.fill('#peer', bob.peerId);
  await alice.page.click('#start');
  await ring(alice, bob);
  await bob.page.click('#accept');
  await expect.poll(async () => (await alice.debug()).participants.length).toBe(2);

  // Anyone in the call can invite; the invite names the moderator's call.
  await bob.page.fill('#add-peer', carol.peerId);
  await bob.page.click('#add');
  await ring(bob, carol, { from: bob });
  await expect(carol.page.locator('#ring-who')).toContainText("into");
  await carol.page.click('#accept');

  for (const u of [alice, bob, carol]) await expect.poll(async () => (await u.debug()).participants.length).toBe(3);
  expect((await carol.debug()).callId).toBe(alice.peerId);
  // A full mesh: everyone gets everyone else's media.
  for (const receiver of [alice, bob, carol]) {
    for (const sender of [alice, bob, carol]) if (sender !== receiver) await receives(receiver, sender, { video: 5, audio: 5 });
  }

  await alice.page.screenshot({ path: test.info().outputPath('group-call.png'), fullPage: true });

  // Force mute: Bob can't unmute, and nobody hears him.
  await alice.page.locator(`.tile[data-peer="${bob.peerId}"] button`, { hasText: 'Force mute' }).click();
  await expect.poll(async () => (await bob.debug()).sending.muted).toBe(true);
  await expect(bob.page.locator('#mute')).toBeDisabled();
  await expect(bob.page.locator('#forced')).toContainText('muted you');
  await expect(carol.page.locator(`.tile[data-peer="${bob.peerId}"] .label`)).toContainText('muted by moderator');
  expect(await growth(carol, bob, 'audioFrames')).toBeLessThan(10);

  // Force video off: Carol's camera stops for everyone; allowing it again brings it back.
  await alice.page.locator(`.tile[data-peer="${carol.peerId}"] button`, { hasText: 'Force video off' }).click();
  await expect.poll(async () => (await carol.debug()).sending.videoOff).toBe(true);
  await expect(carol.page.locator('#camera')).toBeDisabled();
  expect(await growth(bob, carol, 'videoFrames')).toBeLessThan(5);
  await alice.page.locator(`.tile[data-peer="${carol.peerId}"] button`, { hasText: 'Allow video' }).click();
  await expect.poll(() => growth(bob, carol, 'videoFrames', 1000)).toBeGreaterThan(5);

  // Remove Carol: she's out, the others go on.
  await alice.page.locator(`.tile[data-peer="${carol.peerId}"] button`, { hasText: 'Remove' }).click();
  await expect.poll(async () => (await carol.debug()).inCall).toBe(false);
  for (const u of [alice, bob]) await expect.poll(async () => (await u.debug()).participants.length).toBe(2);

  // Bob leaves; Alice's call goes on without him.
  await bob.page.click('#leave');
  await expect.poll(async () => (await alice.debug()).participants.length).toBe(1);
  expect((await alice.debug()).inCall).toBe(true);
});

test('declined and busy calls', async ({ browser }) => {
  const [alice, bob, carol] = await Promise.all(['alice', 'bob', 'carol'].map((n) => user(browser, n)));

  await alice.page.fill('#peer', carol.peerId);
  await alice.page.click('#start');
  await ring(alice, carol);
  await carol.page.click('#decline');
  await expect(alice.page.locator('#invites')).toContainText('declined');
  await expect(carol.page.locator('#ring')).toBeHidden();
  expect((await carol.debug()).inCall).toBe(false);

  // Bob calls Alice, who's in her own call already.
  await bob.page.fill('#peer', alice.peerId);
  await bob.page.click('#start');
  await expect(bob.page.locator('#invites')).toContainText('busy');
});
