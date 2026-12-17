#!/usr/bin/env python3
"""Run a restartable NU8 fork of public Testnet on one host.

Stdlib only (Python 3.11+ for tomllib). Runs on the fork host as root.

The host keeps a public Testnet archive node (the seed) and a ztreamer index of it
running all the time. A reset stops both, clones their state into a new fork
generation, and starts the fork from the seed's tip with a new network name and
magic. NU8 activates a few blocks above the tip. By default the fork disables
proof of work, and a timer mines one block every `block_interval_seconds`. With
`proof_of_work = true`, this host and the `[[remote]]` hosts mine with zakurad's
internal miner instead, and a reset copies the new generation's state to the remotes.

    ./nu8fork.py install         # write the config files and systemd units
    ./nu8fork.py reset           # start a new fork generation from the seed
    ./nu8fork.py status          # seed and fork tips, NU8 status
    ./nu8fork.py fund ADDRESS    # pay a PQ or transparent address from coinbase
    ./nu8fork.py faucet          # serve the rate-limited web faucet (a systemd unit)

See README.md for the runbook.
"""

from __future__ import annotations

import argparse
import base64
import concurrent.futures
import datetime
import json
import random
import shlex
import shutil
import subprocess
import sys
import time
import tomllib
import urllib.request
from pathlib import Path

import faucet
import rpc_filter

ETC = Path("/etc/nu8-fork")
SYSTEMD = Path("/etc/systemd/system")

# The measured Testnet NSM value balance immediately before NU7. Keeping it makes the
# fork's NSM accounting match public Testnet's; see deploy/nu7-fork/fork.py.
TESTNET_INITIAL_NSM_VALUE_BALANCE = 55_768_414_957

SEED_UNIT = "nu8-seed"
SEED_ZTREAMER_UNIT = "nu8-seed-ztreamer"
FORK_UNIT = "nu8-fork"
FORK_ZTREAMER_UNIT = "nu8-fork-ztreamer"
MINER_UNIT = "nu8-fork-miner"
FAUCET_UNIT = "nu8-fork-faucet"
DEVNET_FAUCET_UNIT = "pqnet-faucet"
RPC_FILTER_UNIT = "nu8-fork-rpc-filter"

# Blocks before a coinbase output can be spent. A reset mines this many at once, so the
# faucet can pay from the first coinbase immediately.
COINBASE_MATURITY = 100


class ForkError(RuntimeError):
    """A failure the operator has to act on."""


def load_config(path: Path) -> dict:
    """Read the host configuration (fork.toml)."""
    with path.open("rb") as fh:
        return tomllib.load(fh)


# --------------------------------------------------------------------------- #
# Generations
# --------------------------------------------------------------------------- #

def network_name(config: dict, generation: int) -> str:
    """The network name of `generation`. It also names the node's state directory."""
    return f"{config['fork']['name_prefix']}{generation}"


def network_magic(config: dict, generation: int) -> list[int]:
    """The network magic of `generation`: the configured prefix, then the generation."""
    prefix = list(config["fork"]["magic_prefix"])
    if len(prefix) != 2 or not 0 < generation < 0x10000:
        raise ForkError("magic_prefix must be two bytes and the generation below 65536")
    return prefix + [generation >> 8, generation & 0xFF]


def generation_dir(config: dict, generation: int) -> Path:
    return Path(config["paths"]["root"]) / "fork" / f"gen-{generation}"


def current_record_path(config: dict) -> Path:
    return Path(config["paths"]["root"]) / "fork" / "current.json"


def current_generation(config: dict) -> dict | None:
    """The record of the running generation, or None before the first reset."""
    path = current_record_path(config)
    return json.loads(path.read_text()) if path.is_file() else None


def proof_of_work(config: dict) -> bool:
    """Whether the fork mines with proof of work instead of the `generate` timer."""
    return config["fork"].get("proof_of_work", False)


def remotes(config: dict) -> list[dict]:
    """The other mining hosts of a proof-of-work fork, each with a `name` and a `host`.
    Refuses a config where a fork without proof of work would take peers."""
    hosts = config.get("remote", [])
    loopback = config["node"]["p2p"].startswith("127.")
    if not proof_of_work(config) and (hosts or not loopback):
        raise ForkError("[[remote]] hosts and a public [node] p2p need proof_of_work = true: "
                        "without proof of work, any peer could replace the chain")
    if proof_of_work(config) and (loopback or not config["node"].get("host")):
        raise ForkError("a proof-of-work fork takes peers: set [node] p2p to a public "
                        "address and [node] host to this host's public address")
    return hosts


def p2p_peers(config: dict, own_host: str | None) -> list[str]:
    """Every mining host's P2P address except `own_host`'s. All of them listen on the
    primary's P2P port."""
    port = config["node"]["p2p"].rpartition(":")[2]
    hosts = [config["node"]["host"], *(remote["host"] for remote in remotes(config))]
    return [f"{host}:{port}" for host in hosts if host != own_host]


# --------------------------------------------------------------------------- #
# Rendering
# --------------------------------------------------------------------------- #

def toml_value(value) -> str:
    """Render a TOML scalar, list or inline table."""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, str):
        return json.dumps(value)
    if isinstance(value, list):
        return "[" + ", ".join(toml_value(item) for item in value) + "]"
    if isinstance(value, dict):
        return "{ " + ", ".join(f"{key} = {toml_value(item)}"
                                for key, item in value.items()) + " }"
    raise TypeError(f"cannot render {value!r}")


def render_seed_config(config: dict) -> str:
    """The seed: a public Testnet archive node that follows the public network."""
    seed = config["seed"]
    cache = Path(config["paths"]["root"]) / "seed" / "zakura"
    v2_host, _, v2_port = seed["p2p"].rpartition(":")
    return "\n".join([
        "# Written by deploy/nu8-fork/nu8fork.py install.",
        "[network]",
        'network = "Testnet"',
        f"listen_addr = {toml_value(seed['p2p'])}",
        f"cache_dir = {toml_value(str(cache))}",
        "",
        "[network.zakura]",
        f"listen_addr = {toml_value(f'{v2_host}:{int(v2_port) + 1}')}",
        "",
        "[state]",
        f"cache_dir = {toml_value(str(cache))}",
        'storage_mode = "archive"',
        # Write the non-finalized backup on every commit, so the tip a reset reads over
        # RPC is the tip the stopped node leaves on disk.
        "debug_skip_non_finalized_state_backup_task = true",
        "",
        "[rpc]",
        f"listen_addr = {toml_value(seed['rpc'])}",
        "enable_cookie_auth = false",
        "",
        "[tracing]",
        "use_color = false",
        "",
    ])


def fork_parameters(config: dict, record: dict) -> dict:
    """The fork's network parameters: public Testnet, plus its identity and NU8."""
    return {
        "network_name": record["name"],
        "network_magic": record["magic"],
        "checkpoints": True,
        "initial_nsm_value_balance": TESTNET_INITIAL_NSM_VALUE_BALANCE,
        "inherit_activation_heights": True,
        "activation_heights": {"NU8": record["nu8_height"]},
        "disable_pow": not proof_of_work(config),
        "allow_unshielded_coinbase_spends": True,
    }


def render_fork_config(config: dict, record: dict, remote: dict | None = None) -> str:
    """The fork node of one generation: this host's, or with `remote`, that host's.

    A remote keeps only a loopback RPC listener. With proof of work, every node mines
    with the internal miner, tagged with its own name so no two search the same work.
    """
    node = config["node"]
    cache = str(generation_dir(config, record["generation"]) / "zakura")
    if remote is None:
        peers = p2p_peers(config, config["node"].get("host")) if proof_of_work(config) else []
        rpc_lines = [f"listen_addr = {toml_value(node['rpc'])}",
                     "enable_cookie_auth = false",
                     f"admin_listen_addr = {toml_value(node['admin_rpc'])}",
                     f"cookie_dir = {toml_value(cache)}"]
        tag = node.get("name", "primary")
        listen = node["p2p"]
    else:
        peers = p2p_peers(config, remote["host"])
        rpc_lines = [f"listen_addr = {toml_value(node['rpc'])}", "enable_cookie_auth = false"]
        tag = remote["name"]
        # [node] p2p may name the primary's own address, which a remote can't bind.
        listen = f"0.0.0.0:{node['p2p'].rpartition(':')[2]}"
    mining = [f"miner_address = {toml_value(config['fork']['miner_address'])}"]
    if proof_of_work(config):
        mining += ["internal_miner = true", f"extra_coinbase_data = {toml_value(tag)}"]
    return "\n".join([
        f"# Written by deploy/nu8-fork/nu8fork.py reset for generation {record['generation']}.",
        "[network]",
        f"network = {toml_value(fork_parameters(config, record))}",
        f"listen_addr = {toml_value(listen)}",
        f"cache_dir = {toml_value(cache)}",
        f"initial_testnet_peers = {toml_value(peers)}",
        'p2p_stack = "legacy"',
        "",
        "[state]",
        f"cache_dir = {toml_value(cache)}",
        'storage_mode = "archive"',
        "",
        "[rpc]",
        *rpc_lines,
        "",
        "[mining]",
        *mining,
        "",
        "[consensus]",
        "checkpoint_sync = true",
        "vct_fast_sync = false",
        "",
        "[tracing]",
        "use_color = false",
        "",
    ])


def service(description: str, exec_start: str, *, after: str = "network-online.target",
            kind: str = "simple") -> str:
    """A systemd service unit."""
    restart = "" if kind == "oneshot" else "Restart=on-failure\nRestartSec=10\n"
    install = "" if kind == "oneshot" else "\n[Install]\nWantedBy=multi-user.target\n"
    return (f"[Unit]\nDescription={description}\nAfter={after}\nWants={after}\n\n"
            f"[Service]\nType={kind}\nExecStart={exec_start}\n{restart}"
            f"TimeoutStopSec=600\nLimitNOFILE=1048576\n{install}")


def fork_node_unit(config: dict) -> str:
    """The fork node's unit, on this host and on every remote."""
    return service("NU8 fork node",
                   f"{config['paths']['bin']}/zakurad-nu8 -c {ETC}/fork-node.toml start")


def render_units(config: dict, script: Path) -> dict[str, str]:
    """The systemd units, by file name."""
    bin_dir = Path(config["paths"]["bin"])
    root = Path(config["paths"]["root"])
    seed, node = config["seed"], config["node"]
    current = root / "fork" / "current"

    def ztreamer(rpc: str, index: Path, grpc: str, metrics: str, cookie: Path | None) -> str:
        args = [f"{bin_dir}/ztreamerd", "--remote-rpc", f"http://{rpc}",
                "--index-dir", str(index), "--grpc-listen", grpc,
                "--metrics-listen", metrics, "--max-tip-age", "0"]
        if cookie:
            args += ["--remote-rpc-cookie", str(cookie)]
        return " ".join(args)

    units = {
        f"{SEED_UNIT}.service": service(
            "NU8 fork seed: public Testnet archive node",
            f"{bin_dir}/zakurad-seed -c {ETC}/seed.toml start"),
        f"{SEED_ZTREAMER_UNIT}.service": service(
            "NU8 fork seed: ztreamer index of public Testnet",
            ztreamer(seed["rpc"], root / "seed" / "ztreamer", seed["ztreamer_grpc"],
                     seed["ztreamer_metrics"], None),
            after=f"{SEED_UNIT}.service"),
        f"{FORK_UNIT}.service": fork_node_unit(config),
        f"{FORK_ZTREAMER_UNIT}.service": service(
            "NU8 fork ztreamer",
            ztreamer(node["admin_rpc"], current / "ztreamer", node["ztreamer_grpc"],
                     node["ztreamer_metrics"], current / "zakura" / ".cookie"),
            after=f"{FORK_UNIT}.service"),
        f"{MINER_UNIT}.service": service(
            "NU8 fork: mine one block",
            f"/usr/bin/python3 {script} --config {ETC}/fork.toml mine",
            after=f"{FORK_UNIT}.service", kind="oneshot"),
        f"{FAUCET_UNIT}.service": service(
            "NU8 fork web faucet",
            f"/usr/bin/python3 {script} --config {ETC}/fork.toml faucet"),
        f"{RPC_FILTER_UNIT}.service": service(
            "NU8 fork public JSON-RPC without the mining methods",
            f"/usr/bin/python3 {script} --config {ETC}/fork.toml rpc-filter"),
        f"{MINER_UNIT}.timer": (
            "[Unit]\nDescription=NU8 fork: mine one block every interval\n\n"
            f"[Timer]\nOnActiveSec={config['fork']['block_interval_seconds']}s\n"
            f"OnUnitActiveSec={config['fork']['block_interval_seconds']}s\n"
            "AccuracySec=1s\n\n[Install]\nWantedBy=timers.target\n"),
    }
    if "devnet_faucet" in config:
        units[f"{DEVNET_FAUCET_UNIT}.service"] = service(
            "Web faucet for the shared PQ devnet",
            f"/usr/bin/python3 {script} --config {ETC}/fork.toml faucet --devnet")
    return units


# --------------------------------------------------------------------------- #
# Host helpers
# --------------------------------------------------------------------------- #

def run(*cmd: str, check: bool = True, timeout: float | None = None,
        input: str | None = None) -> subprocess.CompletedProcess:
    result = subprocess.run(cmd, text=True, capture_output=True, timeout=timeout, input=input)
    if check and result.returncode != 0:
        raise ForkError(f"{' '.join(cmd)} failed: {(result.stderr or result.stdout).strip()}")
    return result


def systemctl(*args: str) -> None:
    run("systemctl", *args)


def is_active(unit: str) -> bool:
    return run("systemctl", "is-active", "--quiet", unit, check=False).returncode == 0


def rpc(addr: str, method: str, params: list | None = None, *,
        cookie: Path | None = None, timeout: float = 30) -> object:
    """Call a node's JSON-RPC at `addr` and return the result."""
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method,
                       "params": params or []}).encode()
    request = urllib.request.Request(f"http://{addr}/", body,
                                     {"content-type": "application/json"})
    if cookie is not None:
        token = base64.b64encode(cookie.read_text().strip().encode()).decode()
        request.add_header("authorization", f"Basic {token}")
    with urllib.request.urlopen(request, timeout=timeout) as response:
        reply = json.load(response)
    if reply.get("error"):
        raise ForkError(f"{method}: {reply['error']}")
    return reply["result"]


def wait_for_rpc(addr: str, *, cookie: Path | None = None, minutes: int = 10) -> dict:
    """Wait until a node answers getblockchaininfo, and return the answer."""
    deadline = time.monotonic() + minutes * 60
    while True:
        try:
            if cookie is None or cookie.is_file():
                return rpc(addr, "getblockchaininfo", cookie=cookie)
        except (OSError, ForkError):
            pass
        if time.monotonic() > deadline:
            raise ForkError(f"no RPC answer from {addr} after {minutes} min")
        time.sleep(3)


def tip_of(addr: str, *, cookie: Path | None = None) -> dict:
    """The node's tip: height, hash, and block time."""
    info = rpc(addr, "getblockchaininfo", cookie=cookie)
    header = rpc(addr, "getblockheader", [info["bestblockhash"], True], cookie=cookie)
    return {"height": info["blocks"], "hash": info["bestblockhash"], "time": header["time"],
            "headers": info["headers"]}


def clone(source: Path, target: Path) -> None:
    """Copy a directory tree, sharing extents with the source where the filesystem can."""
    target.parent.mkdir(parents=True, exist_ok=True)
    run("cp", "-a", "--reflink=auto", str(source), str(target))


def admin_cookie(config: dict, record: dict) -> Path:
    return generation_dir(config, record["generation"]) / "zakura" / ".cookie"


# --------------------------------------------------------------------------- #
# Commands
# --------------------------------------------------------------------------- #

def render_caddyfile(config: dict) -> str:
    """Caddy's sites. On the TLS name, gRPC requests go to the fork's ztreamer,
    /v1/faucet and /v1/devnet-faucet to the faucets, and the rest to the manifest. One
    name and port serve all of them, so a wallet and the Networks page use the same
    host, and the manifest allows any origin, since the Bonsai site reads it from its
    own. The public JSON-RPC port goes to the RPC filter; see rpc_filter.py.
    """
    host = config["public"]["host"]
    # Caddy reads each request body whole, up to max_size, before passing it on, so a
    # client that sends slowly holds a Caddy connection rather than a Python worker.
    # buffer_requests is the name Caddy 2.6, Ubuntu's package, knows.
    devnet = (f"\thandle /v1/devnet-faucet {{\n"
              f"\t\trequest_body {{\n\t\t\tmax_size 4KB\n\t\t}}\n"
              f"\t\treverse_proxy {config['devnet_faucet']['listen']} {{\n"
              f"\t\t\tbuffer_requests\n\t\t}}\n\t}}\n"
              if "devnet_faucet" in config else "")
    filter_ = config["rpc_filter"]
    return f"""http://{host}:{filter_["public_port"]} {{
	request_body {{
		max_size 4MB
	}}
	reverse_proxy {filter_["listen"]} {{
		buffer_requests
	}}
}}

{host} {{
	@grpc header Content-Type application/grpc*
	handle @grpc {{
		reverse_proxy h2c://{config["node"]["ztreamer_grpc"]}
	}}
	handle /v1/faucet {{
		request_body {{
			max_size 4KB
		}}
		reverse_proxy {config["faucet"]["listen"]} {{
			buffer_requests
		}}
	}}
{devnet}	handle /v1/* {{
		header Access-Control-Allow-Origin *
		header Cache-Control no-store
		header Content-Type application/json
		root * {config["paths"]["www"]}
		file_server
	}}
	respond 404
}}
"""


def cmd_install(config: dict, args) -> int:
    """Write the seed config, systemd units and Caddy site, close the firewall, and
    start the seed."""
    remotes(config)
    ETC.mkdir(parents=True, exist_ok=True)
    if args.config.resolve() != (ETC / "fork.toml").resolve():
        shutil.copyfile(args.config, ETC / "fork.toml")
    (ETC / "seed.toml").write_text(render_seed_config(config))
    for name, text in render_units(config, Path(__file__).resolve()).items():
        (SYSTEMD / name).write_text(text)
    if config["public"].get("host"):
        Path(config["paths"]["www"], "v1").mkdir(parents=True, exist_ok=True)
        Path("/etc/caddy/Caddyfile").write_text(render_caddyfile(config))
        systemctl("reload-or-restart", "caddy")
    # Only SSH and Caddy, including the filtered JSON-RPC, are reachable from outside.
    # A proof-of-work fork also takes P2P peers.
    rpc_port = config["rpc_filter"]["public_port"]
    p2p = ([["allow", f"{config['node']['p2p'].rpartition(':')[2]}/tcp"]]
           if proof_of_work(config) else [])
    for rule in (["default", "deny", "incoming"], ["allow", "22/tcp"], ["allow", "80/tcp"],
                 ["allow", "443/tcp"], ["allow", f"{rpc_port}/tcp"], *p2p,
                 ["--force", "enable"]):
        run("ufw", *rule)
    systemctl("daemon-reload")
    # The fork's own units are enabled by its first reset, once it has a generation.
    devnet = [f"{DEVNET_FAUCET_UNIT}.service"] if "devnet_faucet" in config else []
    systemctl("enable", "--now", f"{SEED_UNIT}.service", f"{SEED_ZTREAMER_UNIT}.service",
              f"{RPC_FILTER_UNIT}.service", *devnet)
    print(f"[install] seed started; the first sync of public Testnet takes hours. "
          f"Watch it with `{sys.argv[0]} status`")
    return 0


def check_seed(config: dict) -> dict:
    """The seed's tip, if the seed is synced and fresh enough to fork from."""
    tip = tip_of(config["seed"]["rpc"])
    age = (time.time() - tip["time"]) / 60
    limit = config["fork"]["max_seed_age_minutes"]
    if tip["headers"] - tip["height"] > 2 or age > limit:
        raise ForkError(f"the seed is at {tip['height']} of {tip['headers']} headers, "
                        f"tip {age:.0f} min old; wait until it is synced (limit {limit} min)")
    return tip


def push_remote(config: dict, record: dict, remote: dict) -> None:
    """Replace a remote's fork node with this generation: the binary, a copy of the
    frozen state, the config and the unit. Start mining after the transfer succeeds.
    The remote keeps one generation and its firewall accepts only SSH and P2P.
    """
    login = f"root@{remote['host']}"
    ssh = ["ssh", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=accept-new", login]
    target = generation_dir(config, record["generation"])
    bin_dir = config["paths"]["bin"]
    p2p_port = config["node"]["p2p"].rpartition(":")[2]
    run(*ssh, f"set -e; if systemctl is-active --quiet {FORK_UNIT}.service; then "
        f"systemctl stop {FORK_UNIT}.service; fi; "
        f"rm -rf {target.parent}/gen-*; mkdir -p {target} {bin_dir} {ETC}; "
        f"ufw default deny incoming && ufw allow 22/tcp && ufw allow {p2p_port}/tcp "
        "&& ufw --force enable")
    rsync = ["rsync", "-a", "-e", "ssh -o BatchMode=yes"]
    run(*rsync, f"{bin_dir}/zakurad-nu8", f"{login}:{bin_dir}/zakurad-nu8")
    run(*rsync, f"{target}/seed-snapshot/", f"{login}:{target}/zakura/", timeout=4 * 3600)
    run(*ssh, f"cat > {ETC}/fork-node.toml", input=render_fork_config(config, record, remote))
    run(*ssh, f"cat > {SYSTEMD}/{FORK_UNIT}.service", input=fork_node_unit(config))
    run(*ssh, f"systemctl daemon-reload && systemctl enable --now {FORK_UNIT}.service")
    request = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "getblockhash",
                          "params": [record["seed"]["height"]]})
    deadline = time.monotonic() + 600
    while time.monotonic() < deadline:
        result = run(*ssh, f"curl -fsS --max-time 10 -H content-type:application/json "
                     f"--data {shlex.quote(request)} http://{config['node']['rpc']}",
                     check=False, timeout=30)
        if result.returncode == 0:
            block_hash = json.loads(result.stdout).get("result")
            if block_hash == record["seed"]["hash"]:
                print(f"[reset] {remote['name']} is mining from the verified seed", flush=True)
                return
            if block_hash is not None:
                run(*ssh, f"systemctl disable --now {FORK_UNIT}.service")
                raise ForkError(f"{remote['name']} opened with a different seed hash")
        time.sleep(3)
    raise ForkError(f"{remote['name']} did not confirm the seed hash within 10 minutes")


def reserve_outputs(config: dict, generation: int, previous: dict | None) -> list[str]:
    """Capture the new generation's confirmed reserve before stopping either node."""
    reserve = config.get("faucet_reserve")
    if not proof_of_work(config) or not reserve or reserve["generation"] != generation:
        return []
    address = json.loads(run(f"{config['paths']['bin']}/pqnet-smoke", "--address-only",
                             "--testnet", "--reserve-key-file", reserve["key_file"]).stdout)["address"]
    seed = config["seed"]["rpc"]
    coins = rpc(seed, "getaddressutxos", [{"addresses": [address]}])
    oldest = previous["seed"]["height"] if previous else -1
    outputs = []
    for coin in coins:
        if (coin["txid"] != reserve["funding_txid"] or coin["height"] <= oldest
                or coin["satoshis"] < config["faucet"]["value"] + 1_000_000):
            continue
        index = coin["outputIndex"]
        utxo = rpc(seed, "gettxout", [coin["txid"], index, True])
        if utxo and not utxo["coinbase"] and utxo["confirmations"] > 0:
            outputs.append(f"{coin['txid']}:{index}")
    if not outputs:
        raise ForkError("no confirmed ordinary reserve outputs for the new generation")
    return outputs


def cmd_reset(config: dict, args) -> int:
    """Start a new fork generation from the seed's current tip."""
    hosts = remotes(config)
    previous = current_generation(config)
    generation = (previous["generation"] + 1) if previous else 1
    name = network_name(config, generation)
    magic = network_magic(config, generation)
    root = Path(config["paths"]["root"])
    target = generation_dir(config, generation)
    if target.exists():
        raise ForkError(f"{target} already exists; remove it or fix current.json")

    primary_state = target / "zakura"
    snapshot = target / "seed-snapshot" if hosts else primary_state
    tip = check_seed(config)
    reserve = reserve_outputs(config, generation, previous)
    print(f"[reset] generation {generation}: {name}, magic "
          f"{''.join(f'{byte:02x}' for byte in magic)}, seed tip {tip['height']}")

    # The fork stops first, so nothing it does reaches the seed or the new generation.
    # The faucet stops too: with the admin cookie, a payment may mine blocks, which must
    # not race the reset's own mining.
    systemctl("stop", f"{MINER_UNIT}.timer", f"{MINER_UNIT}.service", f"{FAUCET_UNIT}.service",
              f"{FORK_ZTREAMER_UNIT}.service", f"{FORK_UNIT}.service")
    # The index stops before the node, so it never holds a block the node's copy lacks.
    systemctl("stop", f"{SEED_ZTREAMER_UNIT}.service")
    # Sample the tip again right before the seed stops, so NU8's height is set from the
    # tip the clone will hold, not one from before the fork's units stopped.
    tip = tip_of(config["seed"]["rpc"])
    systemctl("stop", f"{SEED_UNIT}.service")
    try:
        seed_cache = root / "seed" / "zakura"
        states = sorted(seed_cache.glob("state/v*/testnet"),
                        key=lambda path: int(path.parent.name[1:]))
        if not states:
            raise ForkError(f"no Testnet state under {seed_cache}/state")
        state = states[-1]
        state_dir = name.lower()
        clone(state, snapshot / "state" / state.parent.name / state_dir)
        clone(seed_cache / "non_finalized_state" / "testnet",
              snapshot / "non_finalized_state" / state_dir)
        clone(root / "seed" / "ztreamer", target / "ztreamer")
    finally:
        systemctl("start", f"{SEED_UNIT}.service", f"{SEED_ZTREAMER_UNIT}.service")

    record = {
        "generation": generation,
        "name": name,
        "magic": magic,
        "seed": {key: tip[key] for key in ("height", "hash", "time")},
        "nu8_height": tip["height"] + config["fork"]["nu8_offset"],
        "reset_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
    }
    if reserve:
        record["reserve_outputs"] = reserve
    (ETC / "fork-node.toml").write_text(render_fork_config(config, record))
    current = root / "fork" / "current"
    current.unlink(missing_ok=True)
    current.symlink_to(target.name)
    current_record_path(config).write_text(json.dumps(record, indent=2) + "\n")

    if hosts:
        clone(snapshot, primary_state)
    systemctl("start", f"{FORK_UNIT}.service")
    cookie = admin_cookie(config, record)
    wait_for_rpc(config["node"]["admin_rpc"], cookie=cookie)
    # The seed can take a block between the freshness check and its stop, so the fork
    # point is the tip of the clone, which must still be below NU8.
    opened = tip_of(config["node"]["admin_rpc"], cookie=cookie)
    if proof_of_work(config):
        # The internal miner can advance during startup, so verify the seed ancestor.
        if (opened["height"] < tip["height"]
                or rpc(config["node"]["admin_rpc"], "getblockhash", [tip["height"]],
                       cookie=cookie) != tip["hash"]):
            raise ForkError(f"the fork opened at height {opened['height']} without the "
                            f"seed tip {tip['height']} {tip['hash']}")
        opened = tip
    elif not tip["height"] <= opened["height"] < record["nu8_height"]:
        raise ForkError(f"the fork opened at height {opened['height']}, outside "
                        f"{tip['height']}..{record['nu8_height'] - 1}")
    for outpoint in reserve:
        txid, index = outpoint.split(":")
        coin = rpc(config["node"]["admin_rpc"], "gettxout", [txid, int(index), False], cookie=cookie)
        if not coin or coin["coinbase"] or not coin["confirmations"]:
            raise ForkError(f"confirmed faucet reserve output missing from fork snapshot: {outpoint}")
    record["seed"] = {key: opened[key] for key in ("height", "hash", "time")}
    current_record_path(config).write_text(json.dumps(record, indent=2) + "\n")
    if proof_of_work(config):
        # The internal miners take it from here. Until difficulty settles, the first
        # blocks come at Testnet's 450-second minimum-difficulty gap.
        systemctl("enable", "--now", f"{FORK_UNIT}.service", f"{FORK_ZTREAMER_UNIT}.service",
                  f"{FAUCET_UNIT}.service")
        write_manifest(config, record)
        print(f"[reset] primary is up at {name}; starting remote transfers", flush=True)
        # Each worker starts its node from the frozen copy as soon as its transfer
        # completes. A failed transfer leaves the snapshot available for recovery.
        with concurrent.futures.ThreadPoolExecutor() as pool:
            futures = [pool.submit(push_remote, config, record, remote) for remote in hosts]
            for future in concurrent.futures.as_completed(futures):
                future.result()
        if hosts:
            shutil.rmtree(snapshot)
        print(f"[reset] {name} is up on {1 + len(hosts)} mining nodes: "
              f"NU8 at {record['nu8_height']}")
        return 0
    # Activate NU8 and mature one coinbase output for the faucet before anyone connects.
    blocks = record["nu8_height"] - opened["height"] + COINBASE_MATURITY
    # `generate` fails until the node activates its mempool, a few seconds after it opens.
    deadline = time.monotonic() + 120
    while True:
        try:
            rpc(config["node"]["admin_rpc"], "generate", [blocks], cookie=cookie, timeout=600)
            break
        except ForkError as error:
            if "mempool is not active" not in str(error) or time.monotonic() > deadline:
                raise
            time.sleep(3)
    # Enabled, so a reboot brings this generation back up as it was.
    systemctl("enable", "--now", f"{FORK_UNIT}.service", f"{FORK_ZTREAMER_UNIT}.service",
              f"{MINER_UNIT}.timer", f"{FAUCET_UNIT}.service")
    write_manifest(config, record)
    print(f"[reset] {name} is up: NU8 at {record['nu8_height']}, "
          f"{blocks} blocks mined, miner timer started")
    return 0


def cmd_mine(config: dict, args) -> int:
    """Mine one block on the current generation. The miner timer runs this."""
    record = current_generation(config)
    if record is None:
        raise ForkError("no fork generation yet; run `reset`")
    rpc(config["node"]["admin_rpc"], "generate", [1], cookie=admin_cookie(config, record))
    return 0


def pay(config: dict, node_rpc: str, address: str, value: int, *extra: str) -> dict:
    """Pay `value` zats to a PQ or transparent address from the node's mature OP_TRUE
    outputs through pqnet-smoke, and return its JSON summary of the payment. The
    node's next block mines it."""
    result = run(f"{config['paths']['bin']}/pqnet-smoke", "--rpc", f"http://{node_rpc}",
                 *extra, "--to", address, "--value", str(value), timeout=120)
    return json.loads(result.stdout.strip().splitlines()[-1])


def mature_outpoint(config: dict, node_rpc: str, value: int, *,
                    cookie: Path | None = None) -> str:
    """A random mature `OP_TRUE` output of at least `value` plus a fee margin that no
    mempool transaction spends, as `TXID:INDEX`, so pqnet-smoke spends it without mining
    to mature one. Random, so two concurrent payers rarely pick the same coin."""
    tip = rpc(node_rpc, "getblockcount", cookie=cookie, timeout=10)
    coins = rpc(node_rpc, "getaddressutxos", [{"addresses": [config["fork"]["miner_address"]]}],
                cookie=cookie, timeout=10)
    # getaddressutxos still lists coins that an unmined payment spends.
    spent = set()
    for txid in rpc(node_rpc, "getrawmempool", cookie=cookie, timeout=10):
        try:
            tx = rpc(node_rpc, "getrawtransaction", [txid, 1], cookie=cookie, timeout=10)
        except ForkError:
            continue  # mined or evicted since getrawmempool
        spent.update((vin["txid"], vin["vout"]) for vin in tx["vin"] if "txid" in vin)
    # Margin for the fee and change; pqnet-smoke checks the exact amount.
    mature = [coin for coin in coins if coin["height"] + COINBASE_MATURITY <= tip
              and coin["satoshis"] >= value + 1_000_000
              and (coin["txid"], coin["outputIndex"]) not in spent]
    if not mature:
        raise ForkError("no mature coins yet: coinbase becomes spendable "
                        f"{COINBASE_MATURITY} blocks after it is mined")
    coin = random.choice(mature)
    return f"{coin['txid']}:{coin['outputIndex']}"


def reserve_outpoint(config: dict, record: dict, node_rpc: str, cookie: Path) -> str:
    """Select a recorded output still on the fork and already spent on public Testnet."""
    seed = config["seed"]["rpc"]
    height, expected = record["seed"]["height"], record["seed"]["hash"]
    if (rpc(seed, "getblockhash", [height]) != expected or
            rpc(node_rpc, "getblockhash", [height], cookie=cookie) != expected):
        raise ForkError("public seed and fork disagree on the reserve snapshot")
    for outpoint in record["reserve_outputs"]:
        txid, index = outpoint.split(":")
        params = [txid, int(index)]
        coin = rpc(node_rpc, "gettxout", [*params, True], cookie=cookie)
        if not coin or coin["coinbase"] or not coin["confirmations"]:
            continue
        # A missing UTXO alone could mean an unknown funding transaction.
        public_tx = rpc(seed, "getrawtransaction", [txid, 1])
        if public_tx.get("confirmations", 0) > 0 and rpc(seed, "gettxout", [*params, False]) is None:
            return outpoint
    raise ForkError("no reserve output is spendable on the fork with a confirmed public sweep")


def fund(config: dict, address: str, value: int) -> dict:
    """Pay an address on the fork. Without proof of work, pqnet-smoke may mine blocks
    to mature an output if none is. With it, `generate` is refused, so the payment
    names a mature output instead."""
    record = current_generation(config)
    if record is None:
        raise ForkError("no fork generation yet; run `reset`")
    node_rpc, cookie = config["node"]["admin_rpc"], admin_cookie(config, record)
    reserve = config.get("faucet_reserve", {})
    if (record.get("reserve_outputs") and reserve.get("generation") == record["generation"]
            and rpc(node_rpc, "getblockcount", cookie=cookie) <= record["seed"]["height"] + COINBASE_MATURITY):
        outpoint = reserve_outpoint(config, record, node_rpc, cookie)
        return pay(config, node_rpc, address, value, "--rpc-cookie", str(cookie),
                   "--outpoint", outpoint, "--reserve-key-file", reserve["key_file"])
    extra = (["--outpoint", mature_outpoint(config, node_rpc, value, cookie=cookie)]
             if proof_of_work(config) else [])
    return pay(config, node_rpc, address, value, "--rpc-cookie", str(cookie), *extra)


def fund_devnet(config: dict, address: str, value: int) -> dict:
    """Pay an address on the shared PQ devnet through its public RPC. Names the output
    to spend, so pqnet-smoke never mines there: the devnet's owners run its miner."""
    node_rpc = config["devnet_faucet"]["rpc"]
    return pay(config, node_rpc, address, value,
               "--outpoint", mature_outpoint(config, node_rpc, value))


def cmd_fund(config: dict, args) -> int:
    print(json.dumps(fund(config, args.address, args.value)))
    return 0


def cmd_faucet(config: dict, args) -> int:
    """Serve the fork's web faucet, or with --devnet the shared PQ devnet's; see faucet.py."""
    if args.devnet:
        settings, payer, pq_hrp = config["devnet_faucet"], fund_devnet, "turegtest"
    else:
        settings, payer, pq_hrp = config["faucet"], fund, "tutest"
    faucet.serve(settings["listen"], faucet.Faucet(
        settings, lambda address, value: payer(config, address, value)["txid"], pq_hrp))
    return 0


def write_manifest(config: dict, record: dict) -> None:
    """Publish the generation's identity and endpoints at /v1/network.

    Activation heights and branch IDs come from the running node, so the manifest
    cannot disagree with what the node enforces.
    """
    info = rpc(config["node"]["admin_rpc"], "getblockchaininfo",
               cookie=admin_cookie(config, record))
    node_info = rpc(config["node"]["admin_rpc"], "getinfo",
                    cookie=admin_cookie(config, record))
    upgrades = sorted(({"name": upgrade["name"], "height": upgrade["activationheight"],
                        "branchId": branch} for branch, upgrade in info["upgrades"].items()),
                      key=lambda upgrade: upgrade["height"])
    manifest = {
        "schemaVersion": 1,
        "network": {
            "kind": "testnet-fork",
            "name": record["name"],
            "generation": record["generation"],
            "magic": "".join(f"{byte:02x}" for byte in record["magic"]),
            "chain": info["chain"],
            "nu8Height": record["nu8_height"],
            "upgrades": upgrades,
            "blockIntervalSeconds": config["fork"]["block_interval_seconds"],
            "proofOfWork": proof_of_work(config),
        },
        "peers": p2p_peers(config, None) if proof_of_work(config) else [],
        "seed": record["seed"],
        "resetAt": record["reset_at"],
        "nodeBuild": node_info.get("build"),
        "endpoints": config.get("public", {}),
    }
    www = Path(config["paths"]["www"]) / "v1"
    www.mkdir(parents=True, exist_ok=True)
    staging = www / "network.tmp"
    staging.write_text(json.dumps(manifest, indent=2) + "\n")
    staging.replace(www / "network")


def cmd_manifest(config: dict, args) -> int:
    record = current_generation(config)
    if record is None:
        raise ForkError("no fork generation yet; run `reset`")
    write_manifest(config, record)
    print((Path(config["paths"]["www"]) / "v1" / "network").read_text())
    return 0


def cmd_rpc_filter(config: dict, args) -> int:
    """Serve the fork's public JSON-RPC filter; see rpc_filter.py."""
    rpc_filter.serve(config["rpc_filter"]["listen"], config["node"]["rpc"])
    return 0


def cmd_status(config: dict, args) -> int:
    try:
        seed = tip_of(config["seed"]["rpc"])
        print(f"seed      {seed['height']} of {seed['headers']} headers, "
              f"tip {(time.time() - seed['time']) / 60:.0f} min old")
    except (OSError, ForkError) as error:
        print(f"seed      no answer: {error}")
    record = current_generation(config)
    if record is None:
        print("fork      no generation yet")
        return 0
    cookie = admin_cookie(config, record)
    info = rpc(config["node"]["admin_rpc"], "getblockchaininfo", cookie=cookie)
    nu8 = next((upgrade for upgrade in info["upgrades"].values()
                if upgrade["name"] == "NU8"), None)
    print(f"fork      generation {record['generation']} ({record['name']}), "
          f"height {info['blocks']}, reset {record['reset_at']}")
    print(f"NU8       {nu8['status']} at {nu8['activationheight']}" if nu8 else
          "NU8       missing: the node predates NU8")
    if proof_of_work(config):
        peers = rpc(config["node"]["admin_rpc"], "getpeerinfo", cookie=cookie)
        print(f"peers     {len(peers)} connected")
        for remote in remotes(config):
            result = run("ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10",
                         f"root@{remote['host']}",
                         "curl -s -H content-type:application/json -d "
                         "'{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"getblockcount\",\"params\":[]}' "
                         f"http://{config['node']['rpc']}", check=False, timeout=30)
            try:
                height = json.loads(result.stdout)["result"]
            except (ValueError, KeyError, TypeError):
                height = "no answer"
            print(f"remote    {remote['name']:<20} height {height}")
    timer = [] if proof_of_work(config) else [f"{MINER_UNIT}.timer"]
    for unit in (SEED_UNIT, SEED_ZTREAMER_UNIT, FORK_UNIT, FORK_ZTREAMER_UNIT,
                 *timer, FAUCET_UNIT, RPC_FILTER_UNIT, DEVNET_FAUCET_UNIT):
        print(f"{unit:<20} {'active' if is_active(unit) else 'INACTIVE'}")
    return 0


def main(argv: list[str] | None = None) -> int:
    """Run the subcommand that `argv` names (the process arguments by default) and
    return its exit status."""
    cli = argparse.ArgumentParser(description=__doc__,
                                  formatter_class=argparse.RawDescriptionHelpFormatter)
    cli.add_argument("--config", type=Path, default=ETC / "fork.toml")
    sub = cli.add_subparsers(dest="command", required=True)
    sub.add_parser("install", help="write configs and units, start the seed").set_defaults(
        func=cmd_install)
    sub.add_parser("reset", help="start a new fork generation from the seed").set_defaults(
        func=cmd_reset)
    sub.add_parser("status", help="seed and fork status").set_defaults(func=cmd_status)
    sub.add_parser("mine", help="mine one block (run by the miner timer)").set_defaults(
        func=cmd_mine)
    sub.add_parser("manifest", help="rewrite /v1/network").set_defaults(func=cmd_manifest)
    fund = sub.add_parser("fund", help="pay an address from coinbase")
    fund.add_argument("address")
    fund.add_argument("--value", type=int, default=10_000_000,
                      help="zatoshis to pay (default 0.1 ZEC)")
    fund.set_defaults(func=cmd_fund)
    serve = sub.add_parser("faucet", help="serve a web faucet (run by its unit)")
    serve.add_argument("--devnet", action="store_true",
                       help="pay on the shared PQ devnet instead of the fork")
    serve.set_defaults(func=cmd_faucet)
    sub.add_parser("rpc-filter", help="serve the public JSON-RPC filter (run by its unit)"
                   ).set_defaults(func=cmd_rpc_filter)

    args = cli.parse_args(argv)
    try:
        return args.func(load_config(args.config), args)
    except ForkError as error:
        print(f"error: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
