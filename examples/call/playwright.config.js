// End-to-end tests: real rtc-node processes (e2e/nodes.js) and Chromium tabs with a fake camera
// and microphone. Browsers come from the flake (`nix develop`: PLAYWRIGHT_BROWSERS_PATH), whose
// playwright-driver version @playwright/test in package.json must match.
import { defineConfig } from '@playwright/test';

export const APP_PORT = 8090;

export default defineConfig({
  testDir: 'e2e',
  testIgnore: 'in-page.spec.js', // playwright.in-page.config.js
  timeout: 90_000,
  expect: { timeout: 30_000 },
  // The tests share one set of nodes, and calls on one node can't overlap.
  workers: 1,
  fullyParallel: false,
  reporter: [['list']],
  globalSetup: './e2e/nodes.js',
  use: {
    baseURL: `http://127.0.0.1:${APP_PORT}`,
    permissions: ['camera', 'microphone'],
    launchOptions: {
      args: [
        '--use-fake-device-for-media-stream', // a test pattern and a beep instead of real devices
        '--use-fake-ui-for-media-stream',
        '--autoplay-policy=no-user-gesture-required',
      ],
    },
    trace: 'retain-on-failure',
  },
  webServer: {
    command: `python3 -m http.server ${APP_PORT} -b 127.0.0.1`,
    url: `http://127.0.0.1:${APP_PORT}/index.html`,
    reuseExistingServer: false,
  },
});
