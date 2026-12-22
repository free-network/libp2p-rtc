# The chaos lab (plans/chaos-net.md): 21 rtc-nodes and 4 browser nodes in network namespaces of
# one VM, behind assorted NATs, under a seeded schedule of network and process faults, with an
# oracle checking every message afterwards. nix/chaos/lab.py builds the namespaces and runs it.
#
#   mode "smoke":   a short random run with a fixed seed, in the sandbox (nix flake check)
#   mode "nightly": every named scenario, a random run, reproduce and shrink; for CI and soaks,
#                   run as `nix run .#chaos` (the driver, outside the sandbox: it reads
#                   CHAOS_SEED, CHAOS_MINUTES, CHAOS_SCENARIO, CHAOS_ONLY, CHAOS_PREVIOUS)
{
  pkgs,
  package,
  web,
  mode ? "nightly",
  commit ? "",
}:
let
  inherit (pkgs) lib;
  chutney = pkgs.callPackage ./chutney.nix { };
  python = pkgs.python3.withPackages (ps: [ ps.playwright ]);
  tools = [
    pkgs.iproute2
    pkgs.nftables
    pkgs.conntrack-tools
    pkgs.tcpdump
    pkgs.curl
    pkgs.procps
    pkgs.util-linux
    pkgs.coreutils
    pkgs.systemd
    python
    package
  ];
  lab = pkgs.writeShellScriptBin "chaos-lab" ''
    export PATH=${lib.makeBinPath tools}:$PATH
    export RTC_CHAOS=${package}/bin/rtc-chaos
    export CHAOS_SCENARIOS=${./chaos/scenarios}
    export FAKETIME_LIB=${pkgs.libfaketime}/lib/libfaketime.so.1
    export CHAOS_COMMIT=${commit}
    exec ${python}/bin/python3 ${./chaos/lab.py} "$@"
  '';
in
pkgs.testers.runNixOSTest {
  name = "libp2p-rtc-chaos-${mode}";

  nodes.lab = {
    virtualisation = {
      memorySize = 12288;
      cores = 4;
      diskSize = 16384;
    };
    networking.firewall.enable = false;
    # Nodes resolve the names browsers dial relays and public nodes by (in hints, circuits name
    # them so): /etc/hosts, as nodetrust's names resolve outside. The name server only makes the
    # resolver config valid; nothing asks it.
    networking.nameservers = [ "198.51.100.254" ];
    networking.extraHosts = ''
      198.51.100.11 r1.local
      198.51.100.12 r2.local
      198.51.100.13 r3.local
      198.51.100.21 p1.local
      198.51.100.22 p2.local
      198.51.100.23 p3.local
    '';
    # The WAN: every public node's and NAT's uplink joins this bridge (lab.py); chutney listens on it.
    networking.bridges.wan.interfaces = [ ];
    networking.interfaces.wan.ipv4.addresses = [
      {
        address = "198.51.100.254";
        prefixLength = 24;
      }
    ];
    environment.systemPackages = tools ++ [ lab ];
    services.journald.settings.Journal.SystemMaxUse = "6G";
    # The memory-cap fault OOM-kills one node in its cgroup; the test framework's 2 would panic the VM.
    boot.kernel.sysctl."vm.panic_on_oom" = lib.mkForce 0;

    # A private Tor network, as in vm-test.nix: every node's Arti points at it.
    systemd.services.chutney = {
      wantedBy = [ "multi-user.target" ];
      after = [ "network-online.target" ];
      wants = [ "network-online.target" ];
      path = [ chutney ];
      environment = {
        CHUTNEY_DATA_DIR = "/var/lib/chutney";
        CHUTNEY_LISTEN_ADDRESS = "198.51.100.254";
      };
      script = ''
        chutney init --net-from-script-path ${./tor-net.py}
        chutney bootstrap
      '';
      serviceConfig = {
        Type = "oneshot";
        RemainAfterExit = true;
        StateDirectory = "chutney";
        WorkingDirectory = "/var/lib/chutney";
        TimeoutStartSec = "20min";
      };
    };

    # One unit per node, in its namespace: lab.py writes /run/chaos/env/<name> and starts it.
    systemd.services."rtc-node@" = {
      environment = {
        # tor_netdir warns every second that chutney's few relays make poor guards.
        RUST_LOG = "info,libp2p_rtc=debug,tor_netdir=error";
        ARTI_FS_DISABLE_PERMISSION_CHECKS = "yes";
      };
      serviceConfig = {
        NetworkNamespacePath = "/run/netns/%i";
        EnvironmentFile = "/run/chaos/env/%i";
        ExecStart = "${package}/bin/rtc-node $ARGS";
        Restart = "no";
        LimitNOFILE = 524288;
      };
    };
    systemd.services."chaos-agent@" = {
      serviceConfig = {
        NetworkNamespacePath = "/run/netns/%i";
        ExecStart = "${package}/bin/rtc-chaos agent --config /run/chaos/config/%i.json";
        Restart = "no";
      };
    };
    systemd.services."chaos-browser@" = {
      path = [ pkgs.coreutils ];
      environment = {
        PLAYWRIGHT_BROWSERS_PATH = "${pkgs.playwright-driver.browsers}";
        CHAOS_WEB = "${web}";
        CHAOS_BROWSER = "${./chaos/browser}";
        HOME = "/var/tmp/chaos-browser-%i";
      };
      serviceConfig = {
        NetworkNamespacePath = "/run/netns/%i";
        ExecStartPre = "${pkgs.coreutils}/bin/mkdir -p /var/tmp/chaos-browser-%i";
        ExecStart = "${python}/bin/python3 ${./chaos/lab.py} browser %i";
        Restart = "no";
      };
    };
  };

  testScript = ''
    import os, shlex
    from datetime import timedelta

    seed = int(os.environ.get("CHAOS_SEED", "1"))
    minutes = int(os.environ.get("CHAOS_MINUTES", "${if mode == "smoke" then "6" else "20"}"))
    scenario = os.environ.get("CHAOS_SCENARIO", "")
    only = os.environ.get("CHAOS_ONLY", "")
    out = "/var/tmp/chaos-out"

    lab.start()
    lab.wait_for_unit("chutney.service", timeout=timedelta(minutes=30))
    lab.succeed(f"rm -rf {out} && mkdir -p {out}")
    if scenario or only:
        # A replay: one run of a seed (and scenario, and fault subset).
        args = f"run --seed {seed} --minutes {minutes} --dir {out}/run"
        if scenario:
            path = scenario if scenario.startswith("/") else f"${./chaos/scenarios}/{scenario}.json"
            args += f" --scenario {shlex.quote(path)}"
        if only:
            args += f" --only {shlex.quote(only)}"
        command = f"${lab}/bin/chaos-lab {args}; if [ $? = 0 ]; then echo pass; else echo fail; fi > {out}/verdict"
    else:
        extra = "${if mode == "smoke" then "--scenarios none --shrink-minutes 0" else ""}"
        if os.environ.get("CHAOS_SCENARIOS"):
            extra += f" --scenarios {shlex.quote(os.environ['CHAOS_SCENARIOS'])}"
        if os.environ.get("CHAOS_SHRINK_MINUTES"):
            extra += f" --shrink-minutes {int(os.environ['CHAOS_SHRINK_MINUTES'])}"
        previous = os.environ.get("CHAOS_PREVIOUS", "")
        if previous:
            lab.copy_from_host(previous, "/var/tmp/previous-report.json")
            extra += " --previous /var/tmp/previous-report.json"
        command = f"${lab}/bin/chaos-lab nightly --seed {seed} --minutes {minutes} --out {out} {extra}"
    lab.succeed(f"systemd-run --unit chaos-main --property=Type=exec --property=TimeoutStartSec=infinity sh -c {shlex.quote(command)}")
    # Hours, for a nightly run with shrinking.
    lab.wait_until_fails("systemctl is-active chaos-main", timeout=timedelta(hours=8))
    print(lab.succeed("journalctl -u chaos-main --no-pager -o cat | tail -n 50"))
    # The shared dir outlives runs; a stale copy would nest this one inside it.
    lab.succeed("rm -rf /tmp/shared/chaos-out")
    lab.copy_from_machine(out, "")
    verdict = lab.succeed(f"cat {out}/verdict || echo broken").strip()
    print(f"chaos lab: {verdict}")
    assert verdict == "pass", f"chaos lab: {verdict}; see chaos-out/index.html"
  '';
}
