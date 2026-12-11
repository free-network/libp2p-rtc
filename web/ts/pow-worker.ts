// A Web Worker that solves relay proof-of-work challenges off the page's thread (index.ts starts
// it): messages `{id, challenge, wasm?}` in, `{id, counter}` or `{id, error}` out.

import init, { solveChallenge } from '../pkg/libp2p_rtc_web.js';

const scope = self as unknown as {
  onmessage: (event: MessageEvent<{ id: number; challenge: string; wasm?: string }>) => void;
  postMessage(message: unknown): void;
};
let loaded: Promise<unknown> | undefined;

scope.onmessage = async ({ data: { id, challenge, wasm } }) => {
  try {
    loaded ??= init(wasm ? { module_or_path: wasm } : undefined);
    await loaded;
    scope.postMessage({ id, counter: solveChallenge(challenge) });
  } catch (e) {
    scope.postMessage({ id, error: String(e) });
  }
};
