// Browser tests for the SDK: Chromium tabs running the wasm node, and a real rtc-node relay
// (relay.js). Browsers come from the flake's `web` shell (PLAYWRIGHT_BROWSERS_PATH), whose
// playwright-driver version @playwright/test in package.json must match.
import { defineConfig } from '@playwright/test';

export const PAGE_PORT = 8091;

export default defineConfig({
  testDir: '.',
  testMatch: '*.spec.js',
  timeout: 120_000,
  expect: { timeout: 60_000 },
  workers: 1,
  reporter: [['list']],
  globalSetup: './relay.js',
  use: { baseURL: `http://127.0.0.1:${PAGE_PORT}`, trace: 'retain-on-failure' },
  webServer: {
    // web/: the page loads ../dist/index.js, which loads ../pkg/.
    command: `python3 -m http.server ${PAGE_PORT} -b 127.0.0.1 -d ..`,
    url: `http://127.0.0.1:${PAGE_PORT}/e2e/page.html`,
    reuseExistingServer: false,
  },
});
