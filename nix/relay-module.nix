# services.libp2p-rtc-relay: a public libp2p-rtc relay (`rtc-node --is-relay`, src/bin/rtc-node).
# Clients add one of the addresses in /var/lib/libp2p-rtc-relay/addrs to their relay settings.
# Its WebSocket and admin API listen on `wsListen` (loopback): `curl localhost:7700/admin`.
{
  config,
  lib,
  pkgs,
  ...
}:
let
  cfg = config.services.libp2p-rtc-relay;
  stateDir = "/var/lib/libp2p-rtc-relay";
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
      type = lib.types.package;
      description = "libp2p-rtc package providing `rtc-node`.";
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
      serviceConfig = {
        ExecStart = lib.escapeShellArgs (
          [
            (lib.getExe' cfg.package "rtc-node")
            "--is-relay"
            "--dns"
            "false" # a relay never dials by name
            "--ws-listen"
            cfg.wsListen
            "--state-dir"
            stateDir
            "--external-ip"
            cfg.externalAddress
            "--port"
            (toString cfg.port)
          ]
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
      allowedTCPPorts = [ cfg.port ];
    };
  };
}
