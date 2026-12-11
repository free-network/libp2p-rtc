# services.rtc-collector: the lag collector (collector/, plans/lag-watching.md). Nodes send their
# anonymous lag reports to its onion service; its address is in /var/lib/rtc-collector/onion-address
# once it has started. The dashboards listen on `httpListen` (loopback: put a proxy in front).
{
  config,
  lib,
  ...
}:
let
  cfg = config.services.rtc-collector;
in
{
  options.services.rtc-collector = {
    enable = lib.mkEnableOption "the libp2p-rtc lag collector";
    package = lib.mkOption {
      type = lib.types.package;
      description = "libp2p-rtc package providing `rtc-collector` (this flake's default package).";
    };
    httpListen = lib.mkOption {
      type = lib.types.str;
      default = "127.0.0.1:7702";
      description = "Address of the dashboards and /api/hourly.";
    };
    onionPort = lib.mkOption {
      type = lib.types.port;
      default = 7701;
      description = "Port reports come in on, on the onion address (Tor only: nothing to open).";
    };
    difficulty = lib.mkOption {
      type = lib.types.ints.between 0 40;
      default = 22;
      description = "Leading zero bits a report's proof-of-work needs; nodes learn it from the answers.";
    };
    logLevel = lib.mkOption {
      type = lib.types.str;
      default = "info";
      description = "RUST_LOG filter.";
    };
  };

  config = lib.mkIf cfg.enable {
    systemd.services.rtc-collector = {
      description = "libp2p-rtc lag collector";
      wantedBy = [ "multi-user.target" ];
      after = [ "network-online.target" ];
      wants = [ "network-online.target" ];
      environment.RUST_LOG = cfg.logLevel;
      serviceConfig = {
        ExecStart = lib.escapeShellArgs [
          (lib.getExe' cfg.package "rtc-collector")
          "--state-dir"
          "/var/lib/rtc-collector"
          "--http-listen"
          cfg.httpListen
          "--onion-port"
          (toString cfg.onionPort)
          "--difficulty"
          (toString cfg.difficulty)
        ];
        # Its own user, so Arti finds it in passwd; the state (onion key) persists.
        DynamicUser = true;
        StateDirectory = "rtc-collector";
        StateDirectoryMode = "0700";
        Restart = "always";
        RestartSec = 5;
        NoNewPrivileges = true;
        ProtectSystem = "strict";
        ProtectHome = true;
        PrivateTmp = true;
        PrivateDevices = true;
      };
    };
  };
}
