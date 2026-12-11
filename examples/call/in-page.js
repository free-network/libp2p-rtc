// `?node=browser`: the node runs in this page (@libp2p-rtc/web, wasm) instead of being a local
// rtc-node. Its API is rtc-node.js's, except channels have `write` where rtc-node.js has
// `sendQueued`: this adds that.
//
// The SDK is loaded from `?sdk=` (default: the repo's web/, built with `nix build .#web` or the
// `web` dev shell, so serve the repo root, see README.md).

export async function startInPage(params) {
  const sdk = params.get('sdk') || new URL('../../web/dist/index.js', import.meta.url).href;
  const { RtcNode, RtcChannel } = await import(sdk);
  RtcChannel.prototype.sendQueued ??= function (data) {
    if (!this.closed) this.write(data).catch(() => {}); // a failed write closes the channel: `closed` says why
  };
  RtcChannel.prototype.sendJSON ??= function (value) {
    this.sendQueued(JSON.stringify(value));
  };
  const bootstrap = params.getAll('bootstrap');
  return RtcNode.start({
    bootstrap: bootstrap.length ? bootstrap : undefined,
    // Tabs share localStorage: one identity per name, so two tabs can call each other.
    storage: `libp2p-rtc-call:${params.get('name') || 'me'}`,
    // Like the rtc-node client: clearnet only (browsers have no Tor anyway).
    regular: { tor: false },
  });
}
