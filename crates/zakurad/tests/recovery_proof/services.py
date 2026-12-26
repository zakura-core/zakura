"""Run the local regtest services until the Rust harness closes stdin."""
import base64
from contextlib import ExitStack, contextmanager
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import time
from urllib.request import build_opener, ProxyHandler


def listener():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return f"127.0.0.1:{sock.getsockname()[1]}"


@contextmanager
def service(command, **options):
    process = subprocess.Popen(command, stdin=subprocess.DEVNULL, **options)
    try:
        yield process
    finally:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def write_config(name, value):
    path = Path(name).absolute()
    path.write_text(json.dumps(value))
    return str(path)


def grpc(address, method, request):
    proto = Path(os.environ["ZTREAMER_REPO"]) / "crates/protocol/proto/lightwalletd"
    return subprocess.check_output([
        "grpcurl", "-plaintext", "-max-time", "15", "-import-path", str(proto),
        "-proto", "service.proto", "-d", json.dumps(request), address,
        "cash.z.wallet.sdk.rpc.CompactTxStreamer/" + method,
    ], timeout=20, stderr=subprocess.PIPE, text=True)


def compact_blocks(address, height):
    response = grpc(address, "GetBlockRange", {
        "start": {"height": 1}, "end": {"height": height}, "poolTypes": ["IRONWOOD"],
    })
    decoder = json.JSONDecoder()
    offset = 0
    while offset < len(response):
        if response[offset].isspace():
            offset += 1
            continue
        block, offset = decoder.raw_decode(response, offset)
        actions = [
            [base64.b64decode(a[key], validate=True).hex()
             for key in ("nullifier", "cmx", "ephemeralKey", "ciphertext")]
            for tx in block.get("vtx", []) for a in tx.get("ironwoodActions", [])
        ]
        def octets(encoded):
            return list(base64.b64decode(encoded, validate=True))

        wallet_block = {
            "height": int(block["height"]),
            "hash": octets(block["hash"]),
            "parent": octets(block["prevHash"]),
            "time": block["time"],
            "size": block["chainMetadata"]["ironwoodCommitmentTreeSize"],
            "transactions": [
                {
                    "index": int(tx.get("index", 0)),
                    "id": octets(tx["txid"]),
                    "actions": [
                        [octets(a[key]) for key in ("nullifier", "cmx", "ephemeralKey", "ciphertext")]
                        for a in tx.get("ironwoodActions", [])
                    ],
                }
                for tx in block.get("vtx", [])
            ],
        }
        yield [int(block["height"]), base64.b64decode(block["hash"]).hex(), actions], wallet_block


def start_pir(stack, rpc, genesis):
    repo = Path(os.environ["WALLET_PIR_REPO"])
    binaries = Path(os.environ["WALLET_PIR_BIN"])
    management, provider, public = listener(), listener(), listener()
    publisher = write_config("publisher.json", {
        "management_listen": management,
        "chain": {"rpc_url": rpc, "no_auth": True, "poll_ms": 100},
        "recovery_witness": {"enabled": True, "settings": {
            "data_dir": str(Path("journal").absolute()), "bind": provider,
            "network": {"custom": {"name": "Regtest", "genesis": genesis, "activation_height": 1}},
        }},
    })
    stack.enter_context(service([binaries / "pir-publisher", "--config", publisher], stdout=sys.stderr))
    cert = Path("localhost.crt").absolute()
    subprocess.run([
        "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
        "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost",
        "-addext", "basicConstraints=critical,CA:FALSE", "-keyout", "localhost.key", "-out", cert,
    ], check=True, timeout=15, stderr=subprocess.PIPE)
    Path("fault").touch()
    edge = stack.enter_context(service([
        sys.executable, repo / "src/pir-publisher/tests/support/distribution_tls.py",
        provider, cert, "localhost.key", "fault",
    ], stdout=subprocess.PIPE, env=dict(os.environ, DISCOVERY_UPSTREAM=management)))
    port = int(edge.stdout.readline())
    query = write_config("query.json", {
        "management_listen": listener(), "public_listen": public,
        "recovery_witness": {"enabled": True, "settings": {
            "publisher": f"https://localhost:{port}", "publisher_ca": str(cert),
            "state_dir": str(Path("query").absolute()), "genesis": genesis,
            "network": "Regtest", "activation_height": 1, "poll_seconds": 1,
        }},
    })
    stack.enter_context(service([binaries / "pir-query-server", "--config", query], stdout=sys.stderr))
    return f"http://{public}"


def main():
    rpc, genesis, height, block_hash, count, root = sys.argv[1:]
    if not rpc.startswith("http://127.0.0.1:"):
        raise ValueError("only local regtest is supported")
    height = int(height)
    grpc_address = listener()
    with ExitStack() as stack:
        stack.enter_context(service([
            os.environ["ZTREAMERD"], "--remote-rpc", rpc, "--grpc-listen", grpc_address,
            "--metrics-listen", listener(), "--index-dir", str(Path("index").absolute()),
        ], stdout=sys.stderr))
        origin = start_pir(stack, rpc, list(bytes.fromhex(genesis)))
        http = build_opener(ProxyHandler({}))
        deadline = time.monotonic() + 180
        last = "waiting for the regtest tip"
        while time.monotonic() < deadline:
            try:
                tip = json.loads(grpc(grpc_address, "GetLatestBlock", {}))
                if int(tip.get("height", 0)) == height:
                    with http.open(origin + "/recovery-witness/v1/head", timeout=3) as head:
                        head.read()
                    break
            except subprocess.CalledProcessError as error:
                last = error.stderr
            except OSError as error:
                last = str(error)
            time.sleep(0.5)
        else:
            raise RuntimeError(last)
        blocks, records = zip(*compact_blocks(grpc_address, height))
        request = {
            "blocks": records,
            "height": height,
            "hash": list(bytes.fromhex(block_hash)),
            "count": int(count),
            "root": list(bytes.fromhex(root)),
            "grpc": int(grpc_address.rsplit(":", 1)[1]),
            "pir": int(origin.rsplit(":", 1)[1]),
        }
        previous = None
        for methods in (["compact", "pir"], ["pir", "compact"]):
            owned = subprocess.check_output(
                [os.environ["RECOVERY_SCAN"]],
                input=json.dumps(dict(request, methods=methods)),
                text=True, timeout=240,
            )
            paths = json.loads(owned)
            if previous is not None and paths != previous:
                raise RuntimeError("wallet paths differ across recovery strategies")
            previous = paths
            if len(paths["positions"]) != height:
                raise RuntimeError("wallet did not find each mined reward")
        Path("wallet.json").write_text(json.dumps(previous))
        Path("compact.json").write_text(json.dumps(blocks))
        print(origin, flush=True)
        sys.stdin.readline()


if __name__ == "__main__":
    main()
