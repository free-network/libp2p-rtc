#!/usr/bin/env python3
"""The chaos lab (plans/chaos-net.md), inside the lab VM (nix/chaos.nix), as root.

  lab.py run --seed S --minutes M --dir DIR [--scenario FILE] [--only ID,...]
      one run: topology, nodes, agents, the fault schedule, then everything collected in DIR
  lab.py nightly --seed S --minutes M --out DIR [--previous report.json] [--shrink-minutes N]
      every named scenario, one random run, then reproduce and shrink what failed; reports in DIR
  lab.py browser NAME
      a browser node's host (run by chaos-browser@NAME in NAME's namespace)

Faults and the topology are `ip`, `tc`, `nft`, `conntrack` and `systemctl`: CLI tools, so this
shells out on purpose.
"""

import argparse
import json
import os
import random
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path

RUN = Path("/run/chaos")
STATE = Path("/var/lib/chaos")
CHUTNEY = Path("/var/lib/chutney")
RTC_CHAOS = os.environ.get("RTC_CHAOS", "rtc-chaos")
SCENARIOS = Path(os.environ.get("CHAOS_SCENARIOS", Path(__file__).parent / "scenarios"))
WAN = "198.51.100"
CHUTNEY_IP = f"{WAN}.254"
# Drain after the run: longer than the 60 s resume timeout, so stalled channels end.
DRAIN_S = 150
# The mesh check and the last flow sample; agents that take longer count as incomplete.
FINISH_S = 600

# --- Topology ---

# NAT routers: kind, WAN address, LAN prefix, and the router they sit behind (CGNAT).
NATS = {
    "na": ("cone", f"{WAN}.41", "10.1.0", None),
    "nb": ("cone", f"{WAN}.42", "10.2.0", None),
    "nc": ("cone", f"{WAN}.43", "10.3.0", None),
    "ns1": ("symmetric", f"{WAN}.44", "10.4.0", None),
    "ns2": ("symmetric", f"{WAN}.45", "10.5.0", None),
    "ns3": ("symmetric", f"{WAN}.46", "10.6.0", None),
    "nu": ("tcponly", f"{WAN}.47", "10.7.0", None),
    "ncg": ("cgnat", f"{WAN}.48", "100.64.0", None),
    "nh1": ("cone", "100.64.0.11", "10.8.0", "ncg"),
    "nh2": ("cone", "100.64.0.12", "10.9.0", "ncg"),
    "nt1": ("cone", f"{WAN}.49", "10.10.0", None),
    "nt2": ("cone", f"{WAN}.50", "10.11.0", None),
    "nt3": ("toronly", f"{WAN}.51", "10.12.0", None),
}

# name: (class, parent NAT or None for the WAN, WAN address if public, flags)
NODES = {
    "r1": ("relay", None, f"{WAN}.11", {}),
    "r2": ("relay", None, f"{WAN}.12", {}),
    "r3": ("relay", None, f"{WAN}.13", {}),
    "p1": ("public", None, f"{WAN}.21", {}),
    "p2": ("public", None, f"{WAN}.22", {}),
    "p3": ("public", None, f"{WAN}.23", {}),
    "b1": ("public", None, f"{WAN}.31", {"browser": True}),
    "c1": ("cone", "na", None, {}),
    "c2": ("cone", "na", None, {}),
    "c3": ("cone", "nb", None, {}),
    "c4": ("cone", "nb", None, {}),
    "c5": ("cone", "nc", None, {}),
    "b2": ("cone", "nc", None, {"browser": True}),
    "s1": ("symmetric", "ns1", None, {}),
    "s2": ("symmetric", "ns2", None, {}),
    "s3": ("symmetric", "ns3", None, {}),
    "b3": ("symmetric", "ns3", None, {"browser": True}),
    "u1": ("tcponly", "nu", None, {}),
    "u2": ("tcponly", "nu", None, {}),
    "b4": ("tcponly", "nu", None, {"browser": True}),
    "d1": ("cgnat", "nh1", None, {}),
    "d2": ("cgnat", "nh2", None, {}),
    "t1": ("tor", "nt1", None, {"onion_only": True}),
    "t2": ("tor", "nt2", None, {"onion_only": True}),
    "t3": ("tor", "nt3", None, {}),
}
RELAYS = ["r1", "r2", "r3"]
NATIVE = [n for n, (_, _, _, f) in NODES.items() if not f.get("browser")]
BROWSERS = [n for n, (_, _, _, f) in NODES.items() if f.get("browser")]
# Workload roles.
PUBLISHERS = {"p1": {"mirrors": 1}, "c1": {}, "b1": {}}
SLOW = {"c4": 10_000, "s2": 10_000}
NO_RECV_CREDIT = {"u1"}
CHURN = {"p2": 300, "c3": 300, "d1": 300}


def sh(cmd, check=True, quiet=False):
    r = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if check and r.returncode != 0:
        raise RuntimeError(f"`{cmd}` failed ({r.returncode}): {r.stderr.strip()}")
    if not quiet and r.returncode != 0:
        log(f"`{cmd}`: {r.stderr.strip()}")
    return r.stdout


def ns(name, cmd, check=True):
    return sh(f"ip netns exec {name} {cmd}", check)


def log(msg):
    print(f"[lab {time.strftime('%H:%M:%S')}] {msg}", flush=True)


def now_ms():
    return int(time.time() * 1000)


def lan_addrs():
    """Each NAT's children, with their LAN addresses (router .1, children from .2)."""
    out = {}
    for parent in NATS:
        children = [n for n, v in NATS.items() if v[3] == parent] + [n for n, v in NODES.items() if v[1] == parent]
        prefix = NATS[parent][2]
        for i, child in enumerate(children):
            if NATS.get(child):
                out[child] = NATS[child][1]  # a nested router keeps its fixed CGNAT address
            else:
                out[child] = f"{prefix}.{i + 2}"
    return out


def uplink(name):
    """The namespace an uplink's other end is in, and that end's name."""
    parent = NODES[name][1] if name in NODES else NATS[name][3]
    return (parent or "", f"v-{name}")


def setup_topology():
    sh("ip link add wan type bridge", check=False, quiet=True)
    sh(f"ip addr add {CHUTNEY_IP}/24 dev wan", check=False, quiet=True)
    sh("ip link set wan up")
    addrs = lan_addrs()
    # Routers first, top-level before nested, then the nodes.
    order = [n for n, v in NATS.items() if v[3] is None] + [n for n, v in NATS.items() if v[3]] + list(NODES)
    for name in order:
        sh(f"ip netns add {name}")
        ns(name, "ip link set lo up")
        parent, peer = uplink(name)
        sh(f"ip link add {peer} type veth peer name up-{name}")
        sh(f"ip link set up-{name} netns {name}")
        ns(name, f"ip link set up-{name} name up")
        if parent:
            sh(f"ip link set {peer} netns {parent}")
            ns(parent, f"ip link set {peer} master lan up")
        else:
            sh(f"ip link set {peer} master wan up")
        addr = NATS[name][1] if name in NATS and not NATS[name][3] else (NODES[name][2] if name in NODES and NODES[name][2] else addrs[name])
        ns(name, f"ip addr add {addr}/24 dev up")
        ns(name, "ip link set dev up up")
        if parent:
            ns(name, f"ip route add default via {NATS[parent][2]}.1")
        if name in NATS:
            setup_router(name)
    # The CGNAT's home routers route through it, which knows their LANs through them.
    for name, (_, _, prefix, parent) in NATS.items():
        if parent:
            ns(parent, f"ip route add {prefix}.0/24 via {NATS[name][1]}", check=False)


def setup_router(name):
    kind, _, prefix, _ = NATS[name]
    ns(name, "ip link add lan type bridge")
    ns(name, f"ip addr add {prefix}.1/24 dev lan")
    ns(name, "ip link set lan up")
    ns(name, "sysctl -qw net.ipv4.ip_forward=1")
    masquerade = "masquerade random,fully-random" if kind == "symmetric" else "masquerade"
    lan_filter = {
        "tcponly": 'iifname "lan" meta l4proto udp drop',
        # Only Tor gets out: the clearnet is blackholed both ways.
        "toronly": f'iifname "lan" ip daddr != {CHUTNEY_IP} drop',
    }.get(kind, "")
    # As in nix/vm-test.nix: a home router's firewall drops unsolicited packets from the WAN.
    ruleset = f"""
table ip nat {{
  chain postrouting {{ type nat hook postrouting priority srcnat; oifname "up" {masquerade}; }}
}}
table inet filter {{
  chain input {{ type filter hook input priority filter; policy accept; iifname "up" ct state new drop; }}
  chain forward {{
    type filter hook forward priority filter; policy drop;
    {lan_filter}
    iifname "lan" oifname "up" accept
    iifname "up" oifname "lan" ct state established,related accept
  }}
}}
"""
    path = RUN / "nft" / f"{name}.nft"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(ruleset)
    ns(name, f"nft -f {path}")


def teardown_topology():
    for name in list(NODES) + list(NATS):
        sh(f"ip netns del {name}", check=False, quiet=True)
    sh("nft delete table bridge chaos", check=False, quiet=True)


# --- Nodes ---


def node_args(name, relay_addrs):
    cls, _, addr, flags = NODES[name]
    args = [
        f"--state-dir {STATE / name}",
        "--ws-listen 127.0.0.1:7700",
        "--nodetrust false",
        "--auto-update false",
        "--crash-reports false",
        "--upnp false",
        "--report false",
        f"--tor-config {RUN / 'arti.toml'}",
        "--port 4001",
    ]
    args += [f"--bootstrap {a}" for a in relay_addrs]
    if cls == "relay":
        i = RELAYS.index(name) + 1
        args += [
            "--is-relay true",
            f"--external-ip {addr}",
            "--listen /ip4/0.0.0.0/udp/4001/quic-v1",
            "--listen /ip4/0.0.0.0/tcp/4001",
            "--listen /ip4/0.0.0.0/tcp/4002/ws",
            f"--external-addr /dns4/r{i}.local/tcp/4002/ws",
        ]
        # r2 is the metered one; the others let peers relay a lot before they pay.
        args += ["--max-circuit-bytes 8388608", "--free-allowance 16777216"] if name == "r2" else ["--free-allowance 1073741824"]
        # The default 16 circuits (4 a peer) run out here: browsers can't punch holes, so theirs
        # stay up. Raised, so the mesh check tests correctness rather than relay capacity.
        args += ["--max-circuits 64", "--max-circuits-per-peer 8"]
    elif addr:
        # Browsers reach public nodes over websockets, as they would over nodetrust's wss: a
        # plain /ws on a `.local` name (platform::browser_dialable) stands in for it here.
        args += [
            f"--external-ip {addr}",
            "--listen /ip4/0.0.0.0/udp/4001/quic-v1",
            "--listen /ip4/0.0.0.0/tcp/4001",
            "--listen /ip4/0.0.0.0/tcp/4002/ws",
            f"--external-addr /dns4/{name}.local/tcp/4002/ws",
        ]
    if flags.get("onion_only"):
        args.append("--onion-only true")
    return " ".join(args)


def admin(name, path, method="GET", body=None):
    data = f"-X {method} -H 'content-type: application/json' -d '{json.dumps(body)}'" if body is not None else ""
    out = ns(name, f"curl -sf --max-time 5 {data} http://127.0.0.1:7700{path}", check=False)
    return json.loads(out) if out.strip() else None


def wait_for(what, check, timeout=180):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            value = check()
            if value:
                return value
        except Exception:
            pass
        time.sleep(1)
    raise RuntimeError(f"timed out waiting for {what}")


def start_node(name, relay_addrs):
    env = RUN / "env" / name
    env.parent.mkdir(parents=True, exist_ok=True)
    env.write_text(f"ARGS={node_args(name, relay_addrs)}\n")
    (STATE / name).mkdir(parents=True, exist_ok=True)
    sh(f"mount -t tmpfs -o size=256m tmpfs {STATE / name}", check=False, quiet=True)
    sh(f"systemctl start rtc-node@{name}")


def relay_addrs():
    out = []
    for name in RELAYS:
        peer = wait_for(f"{name}'s admin API", lambda: (admin(name, "/admin") or {}).get("status", {}).get("peer_id"))
        addr = NODES[name][2]
        out += [f"/ip4/{addr}/udp/4001/quic-v1/p2p/{peer}", f"/ip4/{addr}/tcp/4001/p2p/{peer}"]
    return out


# --- Faults ---

# kind: (weight, targets it applies to: "node", "native", "router", "relay", "browser", "wan", "lab")
KINDS = {
    "latency": (8, "node router wan"),
    "loss": (8, "node router wan"),
    "loss-bursty": (5, "node router"),
    "reorder": (3, "node router"),
    "duplicate": (2, "node router"),
    "corrupt": (2, "node router"),
    "rate": (5, "node router"),
    "bufferbloat": (3, "router"),
    "mtu": (2, "node router"),
    "pmtu-blackhole": (2, "router"),
    "flap": (5, "node router"),
    "blackhole": (5, "node router"),
    "reject": (3, "node router"),
    "oneway": (3, "node router"),
    "udp-block": (3, "node router"),
    "partition": (3, "wan"),
    "outage-45": (2, "router"),
    "outage-75": (2, "router"),
    "nat-rebind": (3, "router"),
    "ip-change": (2, "router"),
    "kill": (4, "native"),
    "freeze": (3, "native"),
    "restart": (3, "native"),
    "relay-kill": (3, "relay"),
    "browser-freeze": (2, "browser"),
    "browser-cpu": (2, "browser"),
    "browser-offline": (2, "browser"),
    "browser-reload": (2, "browser"),
    "cpu": (3, "native"),
    "mem": (2, "native"),
    "disk-full": (2, "native"),
    "fd-limit": (2, "native"),
    "relay-quota": (2, "relay"),
    "replicate-rate": (2, "relay"),
    "clock-skew": (2, "native"),
    "tor-freeze": (2, "lab"),
}
# Instant faults: applied once, nothing to heal.
INSTANT = {"nat-rebind", "ip-change", "restart", "browser-reload"}
FIXED_DURATION = {"outage-45": 45, "outage-75": 75}


def targets_for(spec, rng):
    pools = {
        "node": [n for n in NODES],
        "native": NATIVE,
        "router": list(NATS),
        "relay": RELAYS,
        "browser": BROWSERS,
        "wan": ["wan"],
        "lab": ["chutney"],
    }
    pool = [t for s in spec.split() for t in pools[s]]
    return [rng.choice(pool)]


def schedule(seed, minutes, max_concurrent=3):
    """A random timeline: faults start in [30 s, run end − 30 s], at most `max_concurrent` at
    once, each healed. Times are seconds from the start."""
    rng = random.Random(seed)
    end = minutes * 60 - 30
    faults, t, n = [], 30.0, 0
    kinds, weights = list(KINDS), [KINDS[k][0] for k in KINDS]
    while t < end:
        kind = rng.choices(kinds, weights)[0]
        duration = 0 if kind in INSTANT else FIXED_DURATION.get(kind, rng.randint(5, 90))
        if t + duration > end:
            break
        active = [f for f in faults if f["at"] <= t < f["at"] + f["duration"]]
        if len(active) < max_concurrent:
            n += 1
            faults.append({"id": f"f{n}", "kind": kind, "targets": targets_for(KINDS[kind][1], rng), "at": round(t, 1), "duration": duration, "params": params_for(kind, rng)})
        # Leave quiet stretches now and then, so liveness has fault-free time to be judged in.
        t += rng.expovariate(1 / 25) + (60 if rng.random() < 0.15 else 0)
    return faults


def params_for(kind, rng):
    return {
        "latency": lambda: {"delay": rng.choice([20, 80, 200, 400, 800]), "jitter": rng.choice([0, 10, 50, 100])},
        "loss": lambda: {"pct": rng.choice([1, 3, 10, 30])},
        "loss-bursty": lambda: {"p": rng.choice([1, 3, 5]), "r": rng.choice([10, 30])},
        "reorder": lambda: {"pct": rng.choice([5, 25]), "delay": 50},
        "duplicate": lambda: {"pct": rng.choice([1, 5])},
        "corrupt": lambda: {"pct": rng.choice([0.1, 1])},
        "rate": lambda: {"kbit": rng.choice([64, 256, 1000, 10000])},
        "partition": lambda: {"seed": rng.randrange(1 << 30)},
        "cpu": lambda: {"quota": "5%"},
        "mem": lambda: {"max": "96M"},
        "clock-skew": lambda: {"offset": rng.choice(["+5m", "-5m", "+90s"])},
        "browser-cpu": lambda: {"rate": 6},
    }.get(kind, lambda: {})()


def netem(target, spec, direction="both"):
    """netem on `target`'s uplink: `out` from it, `in` towards it. The WAN: every uplink."""
    if target == "wan":
        for name in [n for n in list(NODES) + list(NATS) if uplink(n)[0] == ""]:
            netem(name, spec, direction)
        return
    parent, peer = uplink(target)
    if direction in ("both", "out"):
        ns(target, f"tc qdisc replace dev up root netem {spec}")
    if direction in ("both", "in"):
        (lambda c: ns(parent, c) if parent else sh(c))(f"tc qdisc replace dev {peer} root netem {spec}")


def netem_clear(target):
    if target == "wan":
        for name in [n for n in list(NODES) + list(NATS) if uplink(n)[0] == ""]:
            netem_clear(name)
        return
    parent, peer = uplink(target)
    ns(target, "tc qdisc del dev up root", check=False)
    (lambda c: ns(parent, c, check=False) if parent else sh(c, check=False, quiet=True))(f"tc qdisc del dev {peer} root")


def nft_target(target, rules):
    ns(target, f"nft add table inet chaos")
    ns(target, "nft 'add chain inet chaos in { type filter hook input priority -10; }'")
    ns(target, "nft 'add chain inet chaos out { type filter hook output priority -10; }'")
    ns(target, "nft 'add chain inet chaos fwd { type filter hook forward priority -10; }'")
    for rule in rules:
        ns(target, f"nft '{rule}'")


def nft_clear(target):
    ns(target, "nft delete table inet chaos", check=False)


def browser_ctl(name, command):
    import socket

    with socket.socket(socket.AF_UNIX) as s:
        s.settimeout(10)
        s.connect(str(RUN / "ctl" / f"{name}.sock"))
        s.sendall(command.encode() + b"\n")
        return s.recv(100).decode()


class Lab:
    def __init__(self, dir):
        self.dir = Path(dir)
        self.expected_down = set()
        self.crashes = []
        self.done = threading.Event()
        self.ip_changes = 0

    def apply(self, f):
        kind, target, p = f["kind"], f["targets"][0], f.get("params", {})
        if kind == "latency":
            netem(target, f"delay {p.get('delay', 200)}ms {p.get('jitter', 0)}ms")
        elif kind == "loss":
            netem(target, f"loss {p.get('pct', 10)}%")
        elif kind == "loss-bursty":
            netem(target, f"loss gemodel {p.get('p', 3)}% {p.get('r', 30)}%")
        elif kind == "reorder":
            netem(target, f"delay {p.get('delay', 50)}ms reorder {p.get('pct', 25)}%")
        elif kind == "duplicate":
            netem(target, f"duplicate {p.get('pct', 5)}%")
        elif kind == "corrupt":
            netem(target, f"corrupt {p.get('pct', 1)}%")
        elif kind == "rate":
            netem(target, f"rate {p.get('kbit', 256)}kbit limit 200")
        elif kind == "bufferbloat":
            netem(target, "rate 1mbit limit 10000")
        elif kind == "mtu":
            self.mtu(target, 1280)
        elif kind == "pmtu-blackhole":
            self.mtu(target, 1280)
            nft_target(target, [f"add rule inet chaos {c} icmp type destination-unreachable icmp code frag-needed drop" for c in ("in", "out", "fwd")])
        elif kind == "flap":
            ns(target, "ip link set dev up down")
        elif kind in ("blackhole", "outage-45", "outage-75"):
            nft_target(target, ['add rule inet chaos in iifname "up" drop', 'add rule inet chaos out oifname "up" drop', 'add rule inet chaos fwd iifname "up" drop', 'add rule inet chaos fwd oifname "up" drop'])
        elif kind == "reject":
            nft_target(target, ['add rule inet chaos in iifname "up" meta l4proto tcp reject with tcp reset', 'add rule inet chaos in iifname "up" reject', 'add rule inet chaos fwd iifname "up" meta l4proto tcp reject with tcp reset', 'add rule inet chaos fwd iifname "up" reject'])
        elif kind == "oneway":
            netem(target, "loss 100%", direction="in")
        elif kind == "udp-block":
            nft_target(target, [f'add rule inet chaos {c} meta l4proto udp drop' for c in ("in", "out", "fwd")])
        elif kind == "partition":
            self.partition(p.get("seed", 1))
        elif kind == "nat-rebind":
            ns(target, "conntrack -F", check=False)
        elif kind == "ip-change":
            self.ip_changes += 1
            old = NATS[target][1]
            new = f"{WAN}.{100 + self.ip_changes}" if not NATS[target][3] else f"100.64.0.{100 + self.ip_changes}"
            ns(target, f"ip addr add {new}/24 dev up")
            ns(target, f"ip addr del {old}/24 dev up")
            parent = NATS[target][3]
            if parent:
                ns(target, f"ip route replace default via {NATS[parent][2]}.1")
            ns(target, "conntrack -F", check=False)
            f["note"] = f"{old} → {new}"
        elif kind in ("kill", "relay-kill"):
            self.expected_down.add(target)
            sh(f"systemctl kill -s KILL rtc-node@{target}", check=False)
        elif kind == "freeze":
            sh(f"systemctl kill -s STOP rtc-node@{target}")
        elif kind == "restart":
            self.expected_down.add(target)
            sh(f"systemctl restart rtc-node@{target}")
            self.expected_down.discard(target)
        elif kind == "browser-freeze":
            browser_ctl(target, "freeze")
        elif kind == "browser-cpu":
            browser_ctl(target, f"cpu {p.get('rate', 6)}")
        elif kind == "browser-offline":
            browser_ctl(target, "offline 1")
        elif kind == "browser-reload":
            browser_ctl(target, "reload")
        elif kind == "cpu":
            sh(f"systemctl set-property --runtime rtc-node@{target} CPUQuota={p.get('quota', '5%')}")
        elif kind == "mem":
            self.expected_down.add(target)  # an OOM kill is what this fault does
            sh(f"systemctl set-property --runtime rtc-node@{target} MemoryMax={p.get('max', '96M')}")
        elif kind == "disk-full":
            sh(f"fallocate -l $(df --output=avail -B1 {STATE / target} | tail -1) {STATE / target}/fill", check=False)
        elif kind == "fd-limit":
            pid = sh(f"systemctl show -p MainPID --value rtc-node@{target}").strip()
            sh(f"prlimit --pid {pid} --nofile=128:128", check=False)
        elif kind == "relay-quota":
            admin(target, "/admin/config", "PATCH", {"max-circuit-bytes": 1048576, "free-allowance": 2097152})
        elif kind == "replicate-rate":
            admin(target, "/admin/config", "PATCH", {"replicate-rate": 20000})
        elif kind == "clock-skew":
            dropin = Path(f"/run/systemd/system/rtc-node@{target}.service.d/skew.conf")
            dropin.parent.mkdir(parents=True, exist_ok=True)
            dropin.write_text(f"[Service]\nEnvironment=LD_PRELOAD={os.environ['FAKETIME_LIB']} FAKETIME={p.get('offset', '+5m')}\n")
            sh("systemctl daemon-reload")
            self.expected_down.add(target)
            sh(f"systemctl restart rtc-node@{target}")
            self.expected_down.discard(target)
        elif kind == "tor-freeze":
            sh("pkill -STOP -x tor", check=False)
        else:
            raise ValueError(f"unknown fault {kind}")

    def heal(self, f):
        kind, target, p = f["kind"], f["targets"][0], f.get("params", {})
        if kind in ("latency", "loss", "loss-bursty", "reorder", "duplicate", "corrupt", "rate", "bufferbloat", "oneway"):
            netem_clear(target)
        elif kind == "mtu":
            self.mtu(target, 1500)
        elif kind == "pmtu-blackhole":
            self.mtu(target, 1500)
            nft_clear(target)
        elif kind == "flap":
            ns(target, "ip link set dev up up")
            parent = uplink(target)[0]
            if parent:
                ns(target, f"ip route replace default via {NATS[parent][2]}.1")
            for child, (_, _, prefix, cparent) in NATS.items():
                if cparent == target:
                    ns(target, f"ip route replace {prefix}.0/24 via {NATS[child][1]}", check=False)
        elif kind in ("blackhole", "outage-45", "outage-75", "reject", "udp-block"):
            nft_clear(target)
        elif kind == "partition":
            sh("nft delete table bridge chaos", check=False)
        elif kind in ("kill", "relay-kill"):
            sh(f"systemctl start rtc-node@{target}")
            self.expected_down.discard(target)
        elif kind == "freeze":
            sh(f"systemctl kill -s CONT rtc-node@{target}")
        elif kind == "browser-freeze":
            browser_ctl(target, "thaw")
        elif kind == "browser-cpu":
            browser_ctl(target, "cpu 1")
        elif kind == "browser-offline":
            browser_ctl(target, "offline 0")
        elif kind == "cpu":
            sh(f"systemctl set-property --runtime rtc-node@{target} CPUQuota=")
        elif kind == "mem":
            sh(f"systemctl set-property --runtime rtc-node@{target} MemoryMax=infinity")
            if sh(f"systemctl is-active rtc-node@{target}", check=False).strip() != "active":
                sh(f"systemctl start rtc-node@{target}")
            self.expected_down.discard(target)
        elif kind == "disk-full":
            sh(f"rm -f {STATE / target}/fill")
        elif kind == "fd-limit":
            pid = sh(f"systemctl show -p MainPID --value rtc-node@{target}").strip()
            sh(f"prlimit --pid {pid} --nofile=524288:524288", check=False)
        elif kind in ("relay-quota", "replicate-rate"):
            keys = ["max-circuit-bytes", "free-allowance"] if kind == "relay-quota" else ["replicate-rate"]
            admin(target, "/admin/config", "PATCH", {k: None for k in keys})
        elif kind == "clock-skew":
            Path(f"/run/systemd/system/rtc-node@{target}.service.d/skew.conf").unlink(missing_ok=True)
            sh("systemctl daemon-reload")
            self.expected_down.add(target)
            sh(f"systemctl restart rtc-node@{target}")
            self.expected_down.discard(target)
        elif kind == "tor-freeze":
            sh("pkill -CONT -x tor", check=False)

    def mtu(self, target, mtu):
        parent, peer = uplink(target)
        ns(target, f"ip link set dev up mtu {mtu}")
        (lambda c: ns(parent, c) if parent else sh(c))(f"ip link set {peer} mtu {mtu}")

    def partition(self, seed):
        """Splits the WAN in two halves, each with a relay: the bridge drops between them."""
        top = [n for n in list(NODES) + list(NATS) if uplink(n)[0] == ""]
        rng = random.Random(seed)
        rest = [n for n in top if n not in RELAYS]
        rng.shuffle(rest)
        a = ["r1"] + rest[: len(rest) // 2]
        b = ["r2", "r3"] + rest[len(rest) // 2 :]
        ports = lambda side: ", ".join(f'"v-{n}"' for n in side)
        sh("nft add table bridge chaos")
        sh("nft 'add chain bridge chaos fwd { type filter hook forward priority -10; }'")
        sh(f"nft 'add rule bridge chaos fwd iifname {{ {ports(a)} }} oifname {{ {ports(b)} }} drop'")
        sh(f"nft 'add rule bridge chaos fwd iifname {{ {ports(b)} }} oifname {{ {ports(a)} }} drop'")

    # --- Watching ---

    def watch(self):
        """Memory every 10 s; a node down that no fault took down is a crash (restarted, recorded)."""
        mem = open(self.dir / "mem.jsonl", "a")
        while not self.done.wait(5):
            for name in NATIVE:
                unit = f"rtc-node@{name}"
                state = sh(f"systemctl show -p ActiveState --value {unit}", check=False).strip()
                if state != "active" and name not in self.expected_down:
                    what = sh(f"journalctl -u {unit} -n 30 --no-pager -o cat", check=False).strip().splitlines()
                    detail = next((l for l in what if "panicked" in l), what[-1] if what else state)
                    self.crashes.append({"node": name, "at": now_ms(), "what": f"rtc-node went {state}: {detail}"})
                    log(f"{name} crashed: {detail}")
                    sh(f"systemctl reset-failed {unit}", check=False)
                    sh(f"systemctl start {unit}", check=False)
                current = sh(f"systemctl show -p MemoryCurrent --value {unit}", check=False).strip()
                if current.isdigit():
                    mem.write(json.dumps({"t": now_ms(), "node": name, "bytes": int(current)}) + "\n")
            for name in BROWSERS:
                state = sh(f"systemctl show -p ActiveState --value chaos-browser@{name}", check=False).strip()
                if state != "active":
                    self.crashes.append({"node": name, "at": now_ms(), "what": f"the browser host went {state}"})
                    log(f"browser {name} went {state}")
                    sh(f"systemctl reset-failed chaos-browser@{name}", check=False)
                    sh(f"systemctl start chaos-browser@{name}", check=False)
            # CPU per unit, to tell who overloads the lab when it is.
            shown = sh("systemctl show -p Id,CPUUsageNSec 'rtc-node@*' 'chaos-agent@*' 'chaos-browser@*'", check=False, quiet=True)
            for block in shown.strip().split("\n\n"):
                fields = dict(line.split("=", 1) for line in block.splitlines() if "=" in line)
                if fields.get("CPUUsageNSec", "").isdigit():
                    mem.write(json.dumps({"t": now_ms(), "unit": fields["Id"], "cpu_ns": int(fields["CPUUsageNSec"])}) + "\n")
            load = float(Path("/proc/loadavg").read_text().split()[0])
            mem.write(json.dumps({"t": now_ms(), "load": load, "cores": os.cpu_count()}) + "\n")
            mem.flush()


def agent_config(name, seed, run_until, drain_until, mesh):
    flags = NODES[name][3]
    return {
        "name": name,
        "node": "127.0.0.1:7700",
        "dir": str(RUN),
        "seed": seed,
        "recv_credit": name not in NO_RECV_CREDIT,
        "slow_rate": SLOW.get(name),
        "run_until": run_until,
        "drain_until": drain_until,
        "rel_channels": 2 if flags.get("browser") else 3,
        "live_peers": 1,
        "raw_every_secs": None if flags.get("browser") else 180,
        "publish": PUBLISHERS.get(name),
        "subscribe": [p for p in random.Random(f"{seed}{name}").sample(sorted(PUBLISHERS), 2) if p != name],
        "churn_every_secs": CHURN.get(name),
        "mesh": mesh.get(name, []),
        "bootstrap": [],
    }


def run(seed, minutes, dir, scenario=None, only=None):
    """One run, everything collected in `dir`. Returns the timeline."""
    dir = Path(dir)
    dir.mkdir(parents=True, exist_ok=True)
    cleanup()
    for sub in ("agents", "peers", "tickets", "config", "ctl", "env", "pcap"):
        (RUN / sub).mkdir(parents=True, exist_ok=True)
    (RUN / "agents").rmdir()
    (dir / "agents").mkdir(exist_ok=True)
    (RUN / "agents").symlink_to(dir / "agents")
    if scenario:
        spec = json.loads(Path(scenario).read_text())
        faults, minutes = spec["faults"], spec.get("minutes", minutes)
        name = spec.get("name", Path(scenario).stem)
    else:
        faults, name = schedule(seed, minutes), None
    if only is not None:
        faults = [f for f in faults if f["id"] in only]
    log(f"run seed={seed} minutes={minutes} scenario={name} faults={len(faults)}")

    setup_topology()
    shutil.copy(CHUTNEY / "nodes" / "arti.toml", RUN / "arti.toml")
    for name_ in RELAYS:
        start_node(name_, [])
    addrs = relay_addrs()
    for name_ in NATIVE:
        if name_ not in RELAYS:
            start_node(name_, addrs)
    for name_ in NATIVE:
        wait_for(f"{name_}'s admin API", lambda n=name_: admin(n, "/admin/flow") is not None, timeout=240)
    for name_ in list(NODES):
        sh(f"ip netns exec {name_} tcpdump -i up -s 128 -w {RUN / 'pcap' / name_}.pcap -C 8 -W 2 >/dev/null 2>&1 &", check=False)

    started = now_ms()
    run_until = started + minutes * 60_000
    drain_until = run_until + DRAIN_S * 1000
    rng = random.Random(seed)
    names = list(NODES)
    # A Tor-only node dials onions only, and a browser has no onion: it opens to them instead.
    mesh = {n: rng.sample([m for m in names if m != n and not (n[0] == "t" and m[0] == "b")], 4) for n in names}
    relay_ws = [f"/dns4/r{i + 1}.local/tcp/4002/ws/p2p/{a.split('/p2p/')[1]}" for i, a in enumerate(addrs[::2])]
    for name_ in names:
        cfg = agent_config(name_, seed, run_until, drain_until, mesh)
        cfg["bootstrap"] = relay_ws
        (RUN / "config" / f"{name_}.json").write_text(json.dumps(cfg))
    nodes = {n: {"class": c, "browser": bool(f.get("browser")), "slow": n in SLOW, "nat": p} for n, (c, p, _, f) in NODES.items()}
    (dir / "nodes.json").write_text(json.dumps(nodes, indent=1))
    for name_ in NATIVE:
        sh(f"systemctl start chaos-agent@{name_}")
    for name_ in BROWSERS:
        sh(f"systemctl start chaos-browser@{name_}")

    lab = Lab(dir)
    watcher = threading.Thread(target=lab.watch, daemon=True)
    watcher.start()
    timeline = {
        "seed": seed,
        "scenario": name,
        "only": only,
        "started": started,
        "run_until": run_until,
        "drain_until": drain_until,
        "faults": [],
        "t_ms": 30_000,
        "commit": os.environ.get("CHAOS_COMMIT", ""),
    }
    events = sorted([(f["at"], 0, f) for f in faults] + [(f["at"] + f["duration"], 1, f) for f in faults if f["kind"] not in INSTANT], key=lambda e: (e[0], e[1]))
    applied = {}
    for at, heal, f in events:
        time.sleep(max(0, started / 1000 + at - time.time()))
        try:
            if heal:
                lab.heal(f)
                applied[f["id"]]["end"] = now_ms()
            else:
                log(f"fault {f['id']} {f['kind']} on {f['targets']} for {f['duration']} s")
                lab.apply(f)
                applied[f["id"]] = {"id": f["id"], "kind": f["kind"], "targets": f["targets"], "start": now_ms(), "end": now_ms(), "note": f.get("note", ""), "params": f.get("params", {})}
        except Exception as e:
            log(f"fault {f['id']} {'heal' if heal else 'apply'} failed: {e}")
            applied.setdefault(f["id"], {"id": f["id"], "kind": f["kind"], "targets": f["targets"], "start": now_ms(), "end": now_ms(), "note": ""})["note"] += f" (failed: {e})"
        timeline["faults"] = list(applied.values())
        (dir / "timeline.json").write_text(json.dumps(timeline, indent=1))
    (dir / "timeline.json").write_text(json.dumps(timeline, indent=1))

    # The agents drain and run the mesh check by themselves.
    deadline = drain_until / 1000 + FINISH_S
    while time.time() < deadline and not all(agent_done(dir, n) for n in names):
        time.sleep(5)
    # Agents keep their nodes serving until every one is done: others' mesh checks reach them.
    (RUN / "stop").touch()
    time.sleep(5)
    lab.done.set()
    watcher.join()
    timeline["ended"] = now_ms()
    (dir / "timeline.json").write_text(json.dumps(timeline, indent=1))
    collect(dir, lab)
    cleanup()
    return timeline


def agent_done(dir, name):
    path = dir / "agents" / f"{name}.jsonl"
    if not path.exists():
        return False
    with open(path, "rb") as f:
        f.seek(max(0, path.stat().st_size - 4096))
        return b'"done"' in f.read()


def collect(dir, lab):
    journals = dir / "journals"
    journals.mkdir(exist_ok=True)
    for name in NATIVE:
        sh(f"journalctl -u rtc-node@{name} -o short-unix --no-pager > {journals / name}.log", check=False)
        sh(f"journalctl -u chaos-agent@{name} -o short-unix --no-pager > {journals / name}.agent.log", check=False)
        text = (journals / f"{name}.log").read_text(errors="replace")
        for line in text.splitlines():
            if "panicked" in line:
                at = int(float(line.split()[0]) * 1000) if line.split() and line.split()[0].replace(".", "").isdigit() else now_ms()
                lab.crashes.append({"node": name, "at": at, "what": line.split(": ", 1)[-1]})
    for name in BROWSERS:
        sh(f"journalctl -u chaos-browser@{name} -o short-unix --no-pager > {journals / name}.log", check=False)
        for line in (journals / f"{name}.log").read_text(errors="replace").splitlines():
            if "panicked" in line or "page crashed" in line:
                lab.crashes.append({"node": name, "at": int(float(line.split()[0]) * 1000), "what": line.split(": ", 1)[-1]})
    (dir / "crashes.json").write_text(json.dumps(lab.crashes, indent=1))
    pcaps = dir / "pcaps"
    pcaps.mkdir(exist_ok=True)
    sh("pkill -x tcpdump", check=False)
    time.sleep(1)
    for name in NODES:
        files = sorted((RUN / "pcap").glob(f"{name}.pcap*"), key=lambda p: p.stat().st_mtime)
        if files:
            shutil.copy(files[-1], pcaps / f"{name}.pcap")
    # The agents dir is a symlink into `dir`: replace it with the real one.
    (RUN / "agents").unlink(missing_ok=True)


def cleanup():
    for unit in ("chaos-agent@*", "chaos-browser@*", "rtc-node@*"):
        sh(f"systemctl stop '{unit}'", check=False, quiet=True)
        sh(f"systemctl reset-failed '{unit}'", check=False, quiet=True)
    sh("pkill -x tcpdump", check=False, quiet=True)
    sh("pkill -CONT -x tor", check=False, quiet=True)
    for dropin in Path("/run/systemd/system").glob("rtc-node@*.service.d"):
        shutil.rmtree(dropin, ignore_errors=True)
    sh("systemctl daemon-reload", check=False)
    teardown_topology()
    for name in NATIVE:
        sh(f"umount {STATE / name}", check=False, quiet=True)
    shutil.rmtree(STATE, ignore_errors=True)
    if (RUN / "agents").is_symlink():
        (RUN / "agents").unlink()
    shutil.rmtree(RUN, ignore_errors=True)


# --- Nightly: scenarios, a random run, reproduce and shrink ---


def check(dir, out, previous=None, repro=None):
    cmd = f"{RTC_CHAOS} check --dir {dir} --out {out}"
    if previous:
        cmd += f" --previous {previous}"
    if repro:
        cmd += f" --repro {repro}"
    r = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if r.returncode == 2:
        raise RuntimeError(f"check failed: {r.stderr}")
    report = json.loads((Path(out) / "report.json").read_text())
    return {f["signature"] for f in report["findings"]}, report


def shrink(seed, minutes, scenario, timeline, signature, budget_s, work):
    """Delta debugging over the run's faults: the smallest set that still shows `signature`."""
    ids = [f["id"] for f in timeline["faults"]]
    deadline = time.time() + budget_s
    trial = 0

    def fails(subset):
        nonlocal trial
        trial += 1
        d = work / f"shrink-{signature[:40]}-{trial}"
        log(f"shrink {signature}: trying {len(subset)} of {len(ids)} faults")
        run(seed, minutes, d, scenario, only=subset)
        found, _ = check(d, d / "report")
        return signature in found

    n = 2
    while len(ids) >= 2 and time.time() < deadline:
        chunk = max(1, len(ids) // n)
        subsets = [ids[i : i + chunk] for i in range(0, len(ids), chunk)]
        reduced = False
        for s in subsets:
            complement = [i for i in ids if i not in s]
            if time.time() < deadline and fails(complement):
                ids, n, reduced = complement, max(n - 1, 2), True
                break
        if not reduced:
            if n >= len(ids):
                break
            n = min(len(ids), n * 2)
    return ids


def scenario_of(timeline, ids):
    """A named-scenario file for the faults `ids` of `timeline`: times relative to its start."""
    started = timeline["started"]
    faults = [
        {"id": f["id"], "kind": f["kind"], "targets": f["targets"], "at": round((f["start"] - started) / 1000, 1), "duration": round((f["end"] - f["start"]) / 1000), "params": f.get("params", {})}
        for f in timeline["faults"]
        if f["id"] in ids
    ]
    last = max([f["at"] + f["duration"] for f in faults], default=60)
    return {"name": "shrunk", "seed": timeline["seed"], "minutes": max(2, int(last // 60) + 2), "faults": faults}


def nightly(seed, minutes, out, previous=None, shrink_minutes=60):
    out = Path(out)
    work = out / "work"
    work.mkdir(parents=True, exist_ok=True)
    runs = []
    for scenario in sorted(SCENARIOS.glob("*.json")):
        runs.append((scenario.stem, seed, None, scenario))
    runs.append(("random", seed, minutes, None))
    results = []
    for name, s, m, scenario in runs:
        d = work / name
        try:
            timeline = run(s, m or minutes, d, scenario)
        except Exception as e:
            log(f"{name}: the run broke: {e}")
            cleanup()
            results.append({"name": name, "verdict": "broken", "error": str(e)})
            continue
        found, report = check(d, out / name, previous if name == "random" else None)
        repro = {}
        if found:
            log(f"{name}: {len(found)} finding(s); rerunning the seed")
            again = work / f"{name}-again"
            run(s, m or minutes, again, scenario)
            found_again, _ = check(again, again / "report")
            budget = shrink_minutes * 60
            for sig in found:
                both = sig in found_again
                repro[sig] = {"reproduced": "2/2" if both else "1/2 (flaky)"}
                if both and budget > 0:
                    started = time.time()
                    ids = shrink(s, m or minutes, scenario, timeline, sig, budget, work)
                    budget -= time.time() - started
                    repro[sig]["only"] = ids
                    repro[sig]["scenario"] = scenario_of(timeline, ids)
            (out / name).mkdir(parents=True, exist_ok=True)
            (out / name / "repro.json").write_text(json.dumps(repro, indent=1))
            found, report = check(d, out / name, previous if name == "random" else None, out / name / "repro.json")
        # Raw data next to the report; packet captures only of nodes in a finding.
        raw = out / name / "raw"
        shutil.rmtree(raw, ignore_errors=True)
        shutil.copytree(d, raw, ignore=shutil.ignore_patterns("report", "pcaps"))
        involved = {n for f in report["findings"] for i in f["instances"] for n in i["nodes"]}
        (raw / "pcaps").mkdir(exist_ok=True)
        for node in involved:
            if (d / "pcaps" / f"{node}.pcap").exists():
                shutil.copy(d / "pcaps" / f"{node}.pcap", raw / "pcaps")
        results.append({"name": name, "verdict": report["verdict"], "findings": len(report["findings"]), "seed": s})
    shutil.rmtree(work, ignore_errors=True)
    index(out, results)
    verdict = "pass" if all(r["verdict"] == "pass" for r in results) else "fail"
    (out / "verdict").write_text(verdict + "\n")
    return verdict


def index(out, results):
    """The top page: every run, its verdict, a link to its report; and the CI summary."""
    rows = "".join(f'<tr><td><a href="{r["name"]}/index.html">{r["name"]}</a></td><td class="{r["verdict"]}">{r["verdict"]}</td><td>{r.get("findings", "")}</td><td>{r.get("error", "")}</td></tr>' for r in results)
    (out / "index.html").write_text(
        "<!DOCTYPE html><html lang=en><meta charset=utf-8><title>Chaos lab</title><style>body{font:14px system-ui;margin:2rem auto;max-width:800px}"
        "td,th{border:1px solid #ddd;padding:4px 10px}table{border-collapse:collapse}.pass{color:#1a7f37}.fail,.broken{color:#b00020}</style>"
        f"<h1>Chaos lab</h1><table><tr><th>run</th><th>verdict</th><th>findings</th><th></th></tr>{rows}</table>"
    )
    summary = "".join((out / r["name"] / "summary.md").read_text() + "\n" for r in results if (out / r["name"] / "summary.md").exists())
    broken = "".join(f"- **{r['name']}** broke: {r['error']}\n" for r in results if r["verdict"] == "broken")
    (out / "summary.md").write_text(broken + summary)


# --- The browser host ---


def browser(name):
    """Serves the agent page and the SDK on 127.0.0.1:8090 in this namespace, runs Chromium on it,
    writes the page's records, and takes fault commands on /run/chaos/ctl/<name>.sock."""
    import asyncio
    import http.server
    import socketserver

    from playwright.async_api import async_playwright

    web = Path(os.environ["CHAOS_WEB"])
    page_dir = Path(os.environ["CHAOS_BROWSER"])
    cfg = json.loads((RUN / "config" / f"{name}.json").read_text())
    records = open(RUN / "agents" / f"{name}.jsonl", "a")
    lock = threading.Lock()

    class Handler(http.server.SimpleHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def send_body(self, body, ctype="application/json"):
            self.send_response(200)
            self.send_header("content-type", ctype)
            self.send_header("cache-control", "no-store")
            self.end_headers()
            self.wfile.write(body.encode())

        def do_GET(self):
            path = self.path.split("?")[0]
            if path == "/config":
                return self.send_body(json.dumps(cfg))
            if path == "/peers":
                peers = []
                for p in (RUN / "peers").glob("*.json"):
                    try:
                        peers.append(json.loads(p.read_text()))
                    except ValueError:
                        pass
                return self.send_body(json.dumps(peers))
            if path.startswith("/ticket/"):
                t = RUN / "tickets" / f"{path.rsplit('/', 1)[1]}.json"
                ticket = json.loads(t.read_text())["ticket"] if t.exists() else ""
                return self.send_body(ticket, "text/plain")
            if path in ("/agent.html", "/agent.js"):
                self.directory = str(page_dir)
            elif path.startswith("/sdk/"):
                self.directory = str(web)
                self.path = self.path[len("/sdk") :]
            return super().do_GET()

        def guess_type(self, path):
            return "text/javascript" if str(path).endswith(".js") else super().guess_type(path)

    server = socketserver.ThreadingTCPServer(("127.0.0.1", 8090), Handler)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()

    def write_json(path, value):
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(value))
        tmp.rename(path)

    def record(r):
        with lock:
            records.write(json.dumps(r) + "\n")
            records.flush()

    async def main():
        public = [n for n, (c, _, a, f) in NODES.items() if a and not f.get("browser") and c != "relay"]
        rules = ", ".join([f"MAP r{i + 1}.local {NODES[r][2]}" for i, r in enumerate(RELAYS)] + [f"MAP {n}.local {NODES[n][2]}" for n in public])
        async with async_playwright() as p:
            chromium = await p.chromium.launch(args=[f"--host-resolver-rules={rules}", "--no-sandbox"])
            context = await chromium.new_context()
            page = await context.new_page()
            await page.expose_function("chaosLog", record)
            await page.expose_function("chaosPeer", lambda peer, hint: write_json(RUN / "peers" / f"{name}.json", {"name": name, "peer": peer, "hint": hint}))
            await page.expose_function("chaosTicket", lambda ticket: write_json(RUN / "tickets" / f"{name}.json", {"ticket": ticket}))
            page.on("console", lambda m: print(f"console {m.type}: {m.text}", flush=True))
            page.on("pageerror", lambda e: print(f"page error: {e}", flush=True))
            page.on("crash", lambda _: print("page crashed", flush=True))
            cdp = await context.new_cdp_session(page)
            await page.goto("http://127.0.0.1:8090/agent.html")

            async def control(reader, writer):
                command = (await reader.readline()).decode().split()
                try:
                    if command[0] == "freeze":
                        await cdp.send("Page.setWebLifecycleState", {"state": "frozen"})
                    elif command[0] == "thaw":
                        await cdp.send("Page.setWebLifecycleState", {"state": "active"})
                    elif command[0] == "cpu":
                        await cdp.send("Emulation.setCPUThrottlingRate", {"rate": float(command[1])})
                    elif command[0] == "offline":
                        await context.set_offline(command[1] == "1")
                    elif command[0] == "reload":
                        await page.reload()
                    writer.write(b"ok\n")
                except Exception as e:
                    writer.write(f"error {e}\n".encode())
                await writer.drain()
                writer.close()

            sock = RUN / "ctl" / f"{name}.sock"
            sock.unlink(missing_ok=True)
            await asyncio.start_unix_server(control, path=str(sock))
            await asyncio.Event().wait()

    asyncio.run(main())


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    r = sub.add_parser("run")
    r.add_argument("--seed", type=int, required=True)
    r.add_argument("--minutes", type=int, default=20)
    r.add_argument("--dir", required=True)
    r.add_argument("--scenario")
    r.add_argument("--only")
    n = sub.add_parser("nightly")
    n.add_argument("--seed", type=int, required=True)
    n.add_argument("--minutes", type=int, default=20)
    n.add_argument("--out", required=True)
    n.add_argument("--previous")
    n.add_argument("--shrink-minutes", type=int, default=60)
    n.add_argument("--scenarios", help="only these named scenarios (comma-separated); 'none' for none")
    b = sub.add_parser("browser")
    b.add_argument("name")
    args = parser.parse_args()
    if args.command == "run":
        run(args.seed, args.minutes, args.dir, args.scenario, args.only.split(",") if args.only else None)
        found, _ = check(args.dir, Path(args.dir) / "report")
        log(f"report: {Path(args.dir) / 'report' / 'index.html'} ({len(found)} findings)")
        sys.exit(1 if found else 0)
    elif args.command == "nightly":
        global SCENARIOS
        if args.scenarios == "none":
            SCENARIOS = Path("/nonexistent")
        elif args.scenarios:
            keep = args.scenarios.split(",")
            tmp = Path("/tmp/chaos-scenarios")
            shutil.rmtree(tmp, ignore_errors=True)
            tmp.mkdir()
            for k in keep:
                shutil.copy(SCENARIOS / f"{k}.json", tmp)
            SCENARIOS = tmp
        verdict = nightly(args.seed, args.minutes, args.out, args.previous, args.shrink_minutes)
        log(f"verdict: {verdict}")
    elif args.command == "browser":
        browser(args.name)


if __name__ == "__main__":
    main()
