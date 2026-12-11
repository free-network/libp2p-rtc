// Calls between browsers whose nodes run in the page (`?node=browser`, @libp2p-rtc/web). The
// SDK's own test setup builds it and starts a relay browsers reach on /ws (RELAY_ADDR).
import { defineConfig } from '@playwright/test';
import base from './playwright.config.js';

const PORT = 8092;

export default defineConfig({
  ...base,
  testMatch: 'in-page.spec.js',
  testIgnore: [],
  globalSetup: '../../web/e2e/relay.js',
  use: { ...base.use, baseURL: `http://127.0.0.1:${PORT}/examples/call/` },
  webServer: {
    // The repo root: the app loads ../../web/dist/index.js.
    command: `python3 -m http.server ${PORT} -b 127.0.0.1 -d ../..`,
    url: `http://127.0.0.1:${PORT}/examples/call/index.html`,
    reuseExistingServer: false,
  },
});
