# services.libp2p-rtc-relay: a public libp2p-rtc relay (`rtc-node --is-relay`, src/bin/rtc-node).
# Clients add one of the addresses in /var/lib/libp2p-rtc-relay/addrs to their relay settings.
# With a nodetrust certificate it also serves /tls/ws on `wssPort`, for browsers.
# Its WebSocket and admin API listen on `wsListen` (loopback): `curl localhost:7700/admin`.
#
# By default the binary isn't built by Nix: the first start seeds the nightly release's static
# build into the state dir (checked against the release's SHA256SUMS), and from then on rtc-node
# replaces it with each new nightly and restarts itself. Set `package` to run a Nix build instead
# (it never updates itself).
{
  config,
  lib,
  pkgs,
  ...
}:
let
  cfg = config.services.libp2p-rtc-relay;
  stateDir = "/var/lib/libp2p-rtc-relay";
  release = "https://github.com/free-network/libp2p-rtc/releases/download/nightly";
  asset =
    {
      x86_64-linux = "rtc-node-linux-x86_64";
      aarch64-linux = "rtc-node-linux-aarch64";
    }
    .${pkgs.stdenv.hostPlatform.system}
      or (throw "services.libp2p-rtc-relay: no nightly build for ${pkgs.stdenv.hostPlatform.system}; set `package`");
  seeded = "${stateDir}/bin/rtc-node";
  seed = pkgs.writeShellScript "libp2p-rtc-relay-seed" ''
    set -euo pipefail
    [ -x ${seeded} ] && exit 0
    tmp=$(mktemp -d)
    trap 'rm -rf "$tmp"' EXIT
    cd "$tmp"
    curl -fsSL --retry 5 -o ${asset} ${release}/${asset}
    curl -fsSL --retry 5 -o SHA256SUMS ${release}/SHA256SUMS
    grep " ${asset}$" SHA256SUMS | sha256sum -c -
    install -D -m 0755 ${asset} ${seeded}
  '';
  rtcNode = if cfg.package == null then seeded else lib.getExe' cfg.package "rtc-node";
  optionalFlag =
    name: value:
    lib.optionals (value != null) [
      "--${name}"
      (toString value)
    ];
in
{
  options.services.libp2p-rtc-relay = {
    enable = lib.mkEnableOption "a public libp2p-rtc relay";
    package = lib.mkOption {
      type = lib.types.nullOr lib.types.package;
      default = null;
      description = "libp2p-rtc package providing `rtc-node`; null runs the self-updating nightly build.";
    };
    externalAddress = lib.mkOption {
      type = lib.types.str;
      example = "203.0.113.7";
      description = "Public IP address peers reach the relay on; it's advertised in the relay's addresses.";
    };
    port = lib.mkOption {
      type = lib.types.port;
      default = 4001;
      description = "UDP (QUIC) and TCP port.";
    };
    openFirewall = lib.mkOption {
      type = lib.types.bool;
      default = true;
      description = "Open `port` for UDP and TCP.";
    };
    maxCircuitBytes = lib.mkOption {
      type = lib.types.nullOr lib.types.ints.positive;
      default = null;
      description = "Bytes one circuit may carry (default: libp2p-rtc's RelayLimits).";
    };
    maxCircuitSecs = lib.mkOption {
      type = lib.types.nullOr lib.types.ints.positive;
      default = null;
      description = "How long one circuit may stay open, in seconds.";
    };
    maxCircuits = lib.mkOption {
      type = lib.types.nullOr lib.types.ints.positive;
      default = null;
      description = "Circuits the relay carries at once, across all peers.";
    };
    maxCircuitsPerPeer = lib.mkOption {
      type = lib.types.nullOr lib.types.ints.positive;
      default = null;
      description = "Circuits one peer may have open through the relay at once.";
    };
    maxReservations = lib.mkOption {
      type = lib.types.nullOr lib.types.ints.positive;
      default = null;
      description = "Peers that may hold a reservation (be reachable through the relay) at once.";
    };
    freeAllowance = lib.mkOption {
      type = lib.types.nullOr lib.types.ints.unsigned;
      default = null;
      description = "Bytes every peer may use before it has to repay (relaying or proof-of-work).";
    };
    powBytesPerHash = lib.mkOption {
      type = lib.types.nullOr lib.types.ints.positive;
      default = null;
      description = "Proof-of-work exchange rate: credit per expected SHA-256 hash.";
    };
    wssPort = lib.mkOption {
      type = lib.types.nullOr lib.types.port;
      default = 4443;
      description = ''
        TCP port for secure websockets (/tls/ws), with a certificate from a nodetrust issuer, so
        browsers can dial the relay. null turns nodetrust off.
      '';
    };
    nodetrustIssuer = lib.mkOption {
      type = lib.types.nullOr lib.types.str;
      default = null;
      example = "/ip4/203.0.113.7/tcp/25893/p2p/12D3KooW...";
      description = "nodetrust issue server (default: rtc-node's public one).";
    };
    wsListen = lib.mkOption {
      type = lib.types.str;
      default = "127.0.0.1:7700";
      description = "Address of the node's WebSocket and admin API.";
    };
    logLevel = lib.mkOption {
      type = lib.types.str;
      default = "info,libp2p_rtc=debug";
      description = "RUST_LOG filter.";
    };
  };

  config = lib.mkIf cfg.enable {
    systemd.services.libp2p-rtc-relay = {
      description = "libp2p-rtc relay";
      wantedBy = [ "multi-user.target" ];
      after = [ "network-online.target" ];
      wants = [ "network-online.target" ];
      environment.RUST_LOG = cfg.logLevel;
      path = lib.optionals (cfg.package == null) [
        pkgs.coreutils
        pkgs.curl
        pkgs.gnugrep
      ];
      serviceConfig = {
        ExecStartPre = lib.mkIf (cfg.package == null) "${seed}";
        ExecStart = lib.escapeShellArgs (
          [
            rtcNode
            "--is-relay"
          ]
          # A relay never dials by name, except for nodetrust: the issuer names its proof servers.
          ++ lib.optionals (cfg.wssPort == null) [
            "--dns"
            "false"
          ]
          ++ [
            "--ws-listen"
            cfg.wsListen
            "--state-dir"
            stateDir
            "--external-ip"
            cfg.externalAddress
            "--port"
            (toString cfg.port)
          ]
          ++ (
            if cfg.wssPort == null then
              [
                "--nodetrust"
                "false"
              ]
            else
              [
                "--wss-listen"
                "/ip4/0.0.0.0/tcp/${toString cfg.wssPort}/tls/ws"
                "--wss-listen"
                "/ip6/::/tcp/${toString cfg.wssPort}/tls/ws"
              ]
          )
          ++ optionalFlag "nodetrust-issuer" cfg.nodetrustIssuer
          ++ optionalFlag "max-circuit-bytes" cfg.maxCircuitBytes
          ++ optionalFlag "max-circuit-secs" cfg.maxCircuitSecs
          ++ optionalFlag "max-circuits" cfg.maxCircuits
          ++ optionalFlag "max-circuits-per-peer" cfg.maxCircuitsPerPeer
          ++ optionalFlag "max-reservations" cfg.maxReservations
          ++ optionalFlag "free-allowance" cfg.freeAllowance
          ++ optionalFlag "pow-bytes-per-hash" cfg.powBytesPerHash
        );
        DynamicUser = true;
        StateDirectory = "libp2p-rtc-relay";
        StateDirectoryMode = "0700";
        Restart = "on-failure";
        RestartSec = 5;
        # Sandboxing: it only needs its state dir and the network.
        NoNewPrivileges = true;
        ProtectSystem = "strict";
        ProtectHome = true;
        PrivateTmp = true;
        PrivateDevices = true;
        ProtectKernelTunables = true;
        ProtectKernelModules = true;
        ProtectControlGroups = true;
        RestrictNamespaces = true;
        LockPersonality = true;
        MemoryDenyWriteExecute = true;
        RestrictAddressFamilies = [
          "AF_INET"
          "AF_INET6"
          "AF_NETLINK" # interface watching
          "AF_UNIX"
        ];
        SystemCallArchitectures = "native";
      };
    };

    networking.firewall = lib.mkIf cfg.openFirewall {
      allowedUDPPorts = [ cfg.port ];
      allowedTCPPorts = [ cfg.port ] ++ lib.optional (cfg.wssPort != null) cfg.wssPort;
    };
  };
}
