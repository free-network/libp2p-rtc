# End-to-end scenarios over real NATs.
#
#                 "internet" vlan 1, 198.51.100.0/24
#   relay .10 (signal server, rtc-node --is-relay via the NixOS module with a 4 MiB circuit quota and free allowance, public peer)
#      │
#   ┌──┴───────────────┬───────────────────┐
#   routerA .1 (cone)  routerB .2 (cone)   routerC .3 (symmetric)
#   10.10.2.0/24       10.10.3.0/24        10.10.4.0/24   (not 10.0.2.0/24: QEMU's user network on eth0)
#   alice .2           bob .2              carol .2
#
# Cone: Linux masquerade keeps the source port, so a mapping is reused for every destination
# and DCUtR can punch through. Symmetric: `random-fully` picks a new port per destination, so
# the address the relay observed is useless to the other peer and traffic stays relayed.
#
# Tor: the relay host also runs a private Tor network with chutney (4 authorities, 5 relays).
# Its Arti client config (authorities, fallback caches) is copied to alice and carol.
{ pkgs, package }:
let
  inherit (pkgs) lib;
  relayIp = "198.51.100.10";
  signal = "${relayIp}:7000";
  quota = 4 * 1024 * 1024;
  demo = "${package}/bin/rtc-demo";
  chutney = pkgs.callPackage ./chutney.nix { };
  artiConfig = "/etc/arti-test-network.toml";
  # Clearnet + onion service, or onion-only, both pointed at the private Tor network.
  torFlags =
    name: onionOnly:
    "--onion-dir /var/lib/rtc-${name} --tor-config ${artiConfig}"
    + lib.optionalString onionOnly " --onion-only";

  common = {
    networking.firewall.enable = false;
    # libp2p's DNS transport refuses a resolver config without nameservers; never queried here.
    networking.nameservers = [ relayIp ];
    environment.systemPackages = [ package ];
    virtualisation.memorySize = 512;
  };

  router =
    {
      wan,
      lanVlan,
      symmetric,
    }:
    {
      imports = [ common ];
      virtualisation.vlans = [
        1
        lanVlan
      ];
      networking.interfaces.eth1.ipv4.addresses = lib.mkForce [
        {
          address = wan;
          prefixLength = 24;
        }
      ];
      networking.interfaces.eth2.ipv4.addresses = lib.mkForce [
        {
          address = "10.10.${toString lanVlan}.1";
          prefixLength = 24;
        }
      ];
      boot.kernel.sysctl."net.ipv4.ip_forward" = 1;
      networking.nftables.enable = true;
      networking.nftables.ruleset = ''
        table ip nat {
          chain postrouting {
            type nat hook postrouting priority srcnat;
            oifname "eth1" masquerade ${lib.optionalString symmetric "random,fully-random"}
          }
        }
        table inet filter {
          # Like any home router's firewall: drop unsolicited packets from the WAN. Without this,
          # a peer's punch packet that arrives before ours has left creates a conntrack entry
          # for the router itself, our outgoing packet then clashes with it, masquerade picks a
          # new port, and the cone NAT acts symmetric for that peer (hole punching fails).
          # Dropped packets are never confirmed into conntrack, so there's nothing to clash with.
          chain input {
            type filter hook input priority filter; policy accept;
            iifname "eth1" ct state new drop
          }
          chain forward {
            type filter hook forward priority filter; policy drop;
            iifname "eth2" oifname "eth1" accept
            iifname "eth1" oifname "eth2" ct state established,related accept
          }
        }
      '';
    };

  client =
    { lanVlan, name }:
    {
      imports = [ common ];
      virtualisation.vlans = [ lanVlan ];
      networking.interfaces.eth1.ipv4.addresses = lib.mkForce [
        {
          address = "10.10.${toString lanVlan}.2";
          prefixLength = 24;
        }
      ];
      networking.defaultGateway = {
        address = "10.10.${toString lanVlan}.1";
        interface = "eth1";
      };
      # Started by the test script once the relay (and for Tor, the Tor network) is up.
      systemd.services =
        let
          serve = name: flags: {
            environment.RUST_LOG = "info";
            serviceConfig.ExecStart = "${demo} serve --signal ${signal} --name ${name} ${flags}";
          };
        in
        {
          rtc-serve = serve name "--relay";
          rtc-serve-tor = serve "${name}-tor" (torFlags "${name}-tor" false);
          rtc-serve-hidden = serve "${name}-hidden" (torFlags "${name}-hidden" true);
        };
    };
in
pkgs.testers.runNixOSTest {
  name = "libp2p-rtc";

  nodes = {
    relay =
      let
        service = after: args: {
          wantedBy = [ "multi-user.target" ];
          after = [ "network-online.target" ] ++ after;
          wants = [ "network-online.target" ];
          serviceConfig.ExecStart = "${demo} ${args}";
        };
      in
      {
        imports = [
          common
          ./relay-module.nix
        ];
        environment.systemPackages = [ pkgs.jq ];
        virtualisation.vlans = [ 1 ];
        services.libp2p-rtc-relay = {
          enable = true;
          inherit package;
          externalAddress = relayIp;
          maxCircuitBytes = quota;
          # Channels resume on a fresh circuit when one hits its quota; what stops a peer is
          # running out of credit.
          freeAllowance = quota;
        };
        networking.interfaces.eth1.ipv4.addresses = lib.mkForce [
          {
            address = relayIp;
            prefixLength = 24;
          }
        ];
        virtualisation.memorySize = lib.mkForce 1024; # nine tor processes
        systemd.services.chutney = {
          wantedBy = [ "multi-user.target" ];
          after = [ "network-online.target" ];
          wants = [ "network-online.target" ];
          path = [ chutney ];
          environment = {
            CHUTNEY_DATA_DIR = "/var/lib/chutney";
            CHUTNEY_LISTEN_ADDRESS = relayIp; # reachable from behind the NATs
          };
          # Leaves the tor processes running; writes nodes/arti.toml for embedded Arti clients.
          script = ''
            chutney init --net-from-script-path ${./tor-net.py}
            chutney bootstrap
          '';
          serviceConfig = {
            Type = "oneshot";
            RemainAfterExit = true;
            StateDirectory = "chutney";
            WorkingDirectory = "/var/lib/chutney";
            TimeoutStartSec = "15min";
          };
        };
        systemd.services.rtc-signal = service [ ] "signal --listen 0.0.0.0:7000";
        systemd.services.rtc-public = service [
          "rtc-signal.service"
        ] "serve --signal ${signal} --name public";
      };
    routerA = router {
      wan = "198.51.100.1";
      lanVlan = 2;
      symmetric = false;
    };
    routerB = router {
      wan = "198.51.100.2";
      lanVlan = 3;
      symmetric = false;
    };
    routerC = router {
      wan = "198.51.100.3";
      lanVlan = 4;
      symmetric = true;
    };
    alice = client {
      lanVlan = 2;
      name = "alice";
    };
    bob = client {
      lanVlan = 3;
      name = "bob";
    };
    carol = client {
      lanVlan = 4;
      name = "carol";
    };
  };

  testScript = ''
    def send(to, size, expect):
        return alice.succeed(
            f"${demo} send --signal ${signal} --to {to} --bytes {size} --expect {expect} 2>&1"
        )

    start_all()
    relay.wait_for_unit("rtc-public.service")
    # The relay module writes its dialable addresses (QUIC first); publish that one as "relay".
    relay.wait_until_succeeds("test -s /var/lib/libp2p-rtc-relay/addrs")
    relay.wait_for_unit("rtc-signal.service")
    relay.wait_until_succeeds(
        "exec 3<>/dev/tcp/127.0.0.1/7000; echo \"PUT relay $(head -1 /var/lib/libp2p-rtc-relay/addrs)\" >&3; head -1 <&3 | grep -q OK"
    )
    relay.wait_until_succeeds("journalctl -u rtc-public | grep -q 'published as public'")

    with subtest("NAT sanity: clients reach out, nothing reaches in"):
        for client in (alice, bob, carol):
            client.wait_until_succeeds("ping -c1 -W1 ${relayIp}")
        relay.fail("ping -c1 -W1 10.10.2.2")

    for client in (bob, carol):
        client.succeed("systemctl start rtc-serve")
    for client, name in ((bob, "bob"), (carol, "carol")):
        client.wait_until_succeeds(f"journalctl -u rtc-serve | grep -q 'published as {name}'")

    with subtest("direct: alice behind NAT dials a public peer"):
        print(send("public", 1024 * 1024, "direct"))

    with subtest("hole punch: alice and bob, both behind cone NATs"):
        print(send("bob", 8 * 1024 * 1024, "direct"))

    with subtest("symmetric NAT: hole punching fails, alice reaches carol through the relay"):
        print(send("carol", 1024 * 1024, "relayed"))
        carol.wait_until_succeeds("journalctl -u rtc-serve | grep -q HolePunchFailed")

    with subtest("metered relay: a transfer beyond the free allowance is cut off"):
        print(send("carol", 2 * ${toString quota}, "fail"))

    relay.wait_for_unit("chutney.service", timeout=900)
    arti_config = relay.succeed("cat /var/lib/chutney/nodes/arti.toml")
    for client in (alice, carol):
        client.succeed(f"cat > ${artiConfig} <<'EOF'\n{arti_config}\nEOF")
    for unit, name in (("rtc-serve-tor", "carol-tor"), ("rtc-serve-hidden", "carol-hidden")):
        carol.succeed(f"systemctl start {unit}")
        carol.wait_until_succeeds(f"journalctl -u {unit} | grep -q 'published as {name}'", timeout=300)

    def send_tor(to, flags):
        # The onion descriptor takes a while to publish, so retry until it's reachable.
        return alice.wait_until_succeeds(
            f"${demo} send --signal ${signal} --to {to} --bytes 1048576 --expect tor {flags} 2>&1",
            timeout=600,
        )

    with subtest("tor fallback: carol's clearnet addresses are unreachable, her onion service isn't"):
        print(send_tor("carol-tor", "${torFlags "alice-tor" false}"))

    with subtest("onion-only: only onion addresses are published, and the transfer goes over Tor"):
        published = alice.succeed(
            "exec 3<>/dev/tcp/${relayIp}/7000; echo 'GET carol-hidden' >&3; head -1 <&3"
        )
        assert "/onion3/" in published and "/ip4/" not in published, published
        print(send_tor("carol-hidden", "${torFlags "alice-hidden" true}"))

    with subtest("onion relay: a peer without Tor reaches onion-only carol through the relay's pipe"):
        # Point the relay's Tor at the private network (rtc-node reads config.json at start).
        relay.succeed(f"cat > ${artiConfig} <<'EOF'\n{arti_config}\nEOF")
        relay.succeed(
            "cd /var/lib/libp2p-rtc-relay && { cat config.json 2>/dev/null || echo '{}'; } "
            "| jq '. + {\"tor-config\": \"${artiConfig}\"}' > config.json.new && mv config.json.new config.json"
        )
        relay.succeed("systemctl restart libp2p-rtc-relay")
        relay.wait_until_succeeds("journalctl -u libp2p-rtc-relay | grep -q 'connected to the Tor network'", timeout=300)
        # Alice's own Tor isn't on the private network: only the relay can reach carol.
        print(alice.wait_until_succeeds(
            "${demo} send --signal ${signal} --to carol-hidden --bytes 1048576 --expect piped --via-relay 2>&1",
            timeout=600,
        ))
  '';
}
