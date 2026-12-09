# End-to-end scenarios over real NATs.
#
#                 "internet" vlan 1, 198.51.100.0/24
#   relay .10 (signal server, relay with a 4 MiB circuit quota, public peer)
#      │
#   ┌──┴───────────────┬───────────────────┐
#   routerA .1 (cone)  routerB .2 (cone)   routerC .3 (symmetric)
#   10.10.2.0/24       10.10.3.0/24        10.10.4.0/24   (not 10.0.2.0/24: QEMU's user network on eth0)
#   alice .2           bob .2              carol .2
#
# Cone: Linux masquerade keeps the source port, so a mapping is reused for every destination
# and DCUtR can punch through. Symmetric: `random-fully` picks a new port per destination, so
# the address the relay observed is useless to the other peer and traffic stays relayed.
{ pkgs, package }:
let
  inherit (pkgs) lib;
  relayIp = "198.51.100.10";
  signal = "${relayIp}:7000";
  quota = 4 * 1024 * 1024;
  demo = lib.getExe package;

  common = {
    networking.firewall.enable = false;
    # libp2p's DNS transport refuses a resolver config without nameservers; never queried here.
    networking.nameservers = [ relayIp ];
    environment.systemPackages = [ package ];
    virtualisation.memorySize = 512;
  };

  router =
    { wan, lanVlan, symmetric }:
    {
      imports = [ common ];
      virtualisation.vlans = [ 1 lanVlan ];
      networking.interfaces.eth1.ipv4.addresses = lib.mkForce [
        { address = wan; prefixLength = 24; }
      ];
      networking.interfaces.eth2.ipv4.addresses = lib.mkForce [
        { address = "10.10.${toString lanVlan}.1"; prefixLength = 24; }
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
        { address = "10.10.${toString lanVlan}.2"; prefixLength = 24; }
      ];
      networking.defaultGateway = {
        address = "10.10.${toString lanVlan}.1";
        interface = "eth1";
      };
      # Started by the test script once the relay is up.
      systemd.services.rtc-serve = {
        environment.RUST_LOG = "info";
        serviceConfig.ExecStart = "${demo} serve --signal ${signal} --name ${name} --relay";
      };
    };
in
pkgs.testers.runNixOSTest {
  name = "libp2p-rtc";

  nodes = {
    relay = {
      imports = [ common ];
      virtualisation.vlans = [ 1 ];
      networking.interfaces.eth1.ipv4.addresses = lib.mkForce [
        { address = relayIp; prefixLength = 24; }
      ];
      systemd.services =
        let
          service = after: args: {
            wantedBy = [ "multi-user.target" ];
            after = [ "network-online.target" ] ++ after;
            wants = [ "network-online.target" ];
            serviceConfig.ExecStart = "${demo} ${args}";
          };
        in
        {
          rtc-signal = service [ ] "signal --listen 0.0.0.0:7000";
          rtc-relay = service [ "rtc-signal.service" ]
            "relay --signal ${signal} --port 4001 --external ${relayIp} --max-circuit-bytes ${toString quota}";
          rtc-public = service [ "rtc-signal.service" ] "serve --signal ${signal} --name public";
        };
    };
    routerA = router { wan = "198.51.100.1"; lanVlan = 2; symmetric = false; };
    routerB = router { wan = "198.51.100.2"; lanVlan = 3; symmetric = false; };
    routerC = router { wan = "198.51.100.3"; lanVlan = 4; symmetric = true; };
    alice = client { lanVlan = 2; name = "alice"; };
    bob = client { lanVlan = 3; name = "bob"; };
    carol = client { lanVlan = 4; name = "carol"; };
  };

  testScript = ''
    def send(to, size, expect):
        return alice.succeed(
            f"${demo} send --signal ${signal} --to {to} --bytes {size} --expect {expect} 2>&1"
        )

    start_all()
    relay.wait_for_unit("rtc-public.service")
    relay.wait_until_succeeds("journalctl -u rtc-relay | grep -q 'relay: .* up'")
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

    with subtest("metered relay: a transfer over the circuit quota is cut off"):
        print(send("carol", 2 * ${toString quota}, "fail"))
  '';
}
