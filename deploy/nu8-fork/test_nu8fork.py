"""Tests for nu8fork.py's rendering. The host commands are exercised on the fork host."""

import json
import shutil
import tempfile
import threading
from contextlib import ExitStack
import sys
import tomllib
import unittest
from unittest import mock
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import faucet  # noqa: E402
import nu8fork  # noqa: E402
import rpc_filter  # noqa: E402

CONFIG = nu8fork.load_config(Path(__file__).resolve().parent / "fork.toml")


def record(generation: int = 3, tip: int = 4_708_035) -> dict:
    return {
        "generation": generation,
        "name": nu8fork.network_name(CONFIG, generation),
        "magic": nu8fork.network_magic(CONFIG, generation),
        "seed": {"height": tip, "hash": "00" * 32, "time": 0},
        "nu8_height": tip + CONFIG["fork"]["nu8_offset"],
        "reset_at": "2026-12-07T00:00:00+00:00",
    }


class GenerationTest(unittest.TestCase):
    def test_each_generation_has_its_own_identity(self):
        self.assertEqual(nu8fork.network_name(CONFIG, 3), "Nu8Testnet3")
        self.assertEqual(nu8fork.network_magic(CONFIG, 3), [0x6E, 0x38, 0, 3])
        self.assertEqual(nu8fork.network_magic(CONFIG, 258), [0x6E, 0x38, 1, 2])
        with self.assertRaises(nu8fork.ForkError):
            nu8fork.network_magic(CONFIG, 0x10000)


class ResetTest(unittest.TestCase):
    def test_miners_start_independently_from_the_frozen_copy(self):
        with tempfile.TemporaryDirectory() as temp, ExitStack() as patches:
            root = Path(temp)
            tip = {"height": 10, "hash": "ab" * 32, "time": 0, "headers": 10}
            hosts = [{"name": name, "host": name} for name in ("slow", "fast")]
            config = {**CONFIG, "paths": {**CONFIG["paths"], "root": temp},
                      "node": {**CONFIG["node"], "p2p": "0.0.0.0:18233", "host": "primary"},
                      "fork": {**CONFIG["fork"], "proof_of_work": True}, "remote": hosts}
            for path in ("zakura/state/v1/testnet", "zakura/non_finalized_state/testnet", "ztreamer"):
                (root / "seed" / path).mkdir(parents=True)
            target = nu8fork.generation_dir(config, 1)
            primary_started, fast_started = threading.Event(), threading.Event()
            def service(*args):
                if args == ("start", f"{nu8fork.FORK_UNIT}.service"):
                    (target / "zakura" / "mined").touch()
                    primary_started.set()

            def host_command(*args, **kwargs):
                if args[0] == "rsync" and "seed-snapshot/" in args[-2]:
                    self.assertTrue(primary_started.is_set())
                    self.assertFalse((Path(args[-2]) / "mined").exists())
                    if args[-1].startswith("root@slow:"):
                        self.assertTrue(fast_started.wait(3))
                if args[0] == "ssh" and "root@fast" in args and "enable --now" in args[-1]:
                    fast_started.set()
                return mock.Mock(returncode=0, stdout=json.dumps({"result": tip["hash"]}))

            for name, replacement in {
                "ETC": root, "clone": shutil.copytree, "run": host_command, "systemctl": service,
                "check_seed": lambda *_: tip, "tip_of": lambda *a, **kw: tip,
                "wait_for_rpc": mock.Mock(), "rpc": mock.Mock(return_value=tip["hash"]),
                "write_manifest": mock.Mock(),
            }.items():
                patches.enter_context(mock.patch.object(nu8fork, name, replacement))
            self.assertEqual(nu8fork.cmd_reset(config, None), 0)
            self.assertTrue(fast_started.is_set())
            self.assertFalse((target / "seed-snapshot").exists())


class RenderTest(unittest.TestCase):
    def test_fork_config_overlays_nu8_on_public_testnet(self):
        rendered = tomllib.loads(nu8fork.render_fork_config(CONFIG, record()))
        network = rendered["network"]["network"]
        self.assertEqual(network["network_name"], "Nu8Testnet3")
        self.assertEqual(network["network_magic"], [0x6E, 0x38, 0, 3])
        self.assertTrue(network["inherit_activation_heights"])
        self.assertEqual(network["activation_heights"], {"NU8": 4_708_037})
        self.assertTrue(network["disable_pow"])
        self.assertTrue(network["allow_unshielded_coinbase_spends"])
        # No public peers: the fork never dials public Testnet, and with proof of work
        # disabled nobody else may join its P2P network.
        self.assertEqual(rendered["network"]["initial_testnet_peers"], [])
        self.assertTrue(rendered["network"]["listen_addr"].startswith("127.0.0.1:"))
        # The cookie-only admin listener carries `generate`; the public one is restricted.
        self.assertFalse(rendered["rpc"]["enable_cookie_auth"])
        self.assertTrue(rendered["rpc"]["admin_listen_addr"].startswith("127.0.0.1:"))
        # The restricted listener still serves the mining methods, so only the filter
        # reaches it.
        self.assertTrue(rendered["rpc"]["listen_addr"].startswith("127.0.0.1:"))
        self.assertEqual(rendered["state"]["storage_mode"], "archive")

    def test_proof_of_work_fork_mines_on_every_host_and_peers_with_the_others(self):
        config = {**CONFIG, "fork": {**CONFIG["fork"], "proof_of_work": True},
                  "node": {**CONFIG["node"], "p2p": "10.0.0.1:18233", "host": "10.0.0.1"},
                  "remote": [{"name": "miner-a", "host": "10.0.0.2"},
                             {"name": "miner-b", "host": "10.0.0.3"}]}
        primary = tomllib.loads(nu8fork.render_fork_config(config, record()))
        remote = tomllib.loads(nu8fork.render_fork_config(config, record(),
                                                          config["remote"][0]))
        self.assertFalse(primary["network"]["network"]["disable_pow"])
        self.assertEqual(primary["network"]["initial_testnet_peers"],
                         ["10.0.0.2:18233", "10.0.0.3:18233"])
        self.assertEqual(remote["network"]["initial_testnet_peers"],
                         ["10.0.0.1:18233", "10.0.0.3:18233"])
        self.assertEqual(primary["network"]["network"], remote["network"]["network"])
        # A remote can't bind the primary's address, so it listens everywhere on the port.
        self.assertEqual(primary["network"]["listen_addr"], "10.0.0.1:18233")
        self.assertEqual(remote["network"]["listen_addr"], "0.0.0.0:18233")
        for rendered, tag in ((primary, "primary"), (remote, "miner-a")):
            self.assertTrue(rendered["mining"]["internal_miner"])
            self.assertEqual(rendered["mining"]["extra_coinbase_data"], tag)
        # Only the primary has the cookie listener that ztreamer and the faucet use.
        self.assertNotIn("admin_listen_addr", remote["rpc"])
        self.assertTrue(remote["rpc"]["listen_addr"].startswith("127.0.0.1:"))

    def test_remotes_or_public_p2p_need_proof_of_work(self):
        with self.assertRaises(nu8fork.ForkError):
            nu8fork.remotes({**CONFIG, "remote": [{"name": "m", "host": "10.0.0.2"}]})
        with self.assertRaises(nu8fork.ForkError):
            nu8fork.remotes({**CONFIG, "node": {**CONFIG["node"], "p2p": "0.0.0.0:18233"}})
        with self.assertRaises(nu8fork.ForkError):
            nu8fork.remotes({**CONFIG, "fork": {**CONFIG["fork"], "proof_of_work": True}})

    def test_seed_config_is_public_testnet_archive(self):
        rendered = tomllib.loads(nu8fork.render_seed_config(CONFIG))
        self.assertEqual(rendered["network"]["network"], "Testnet")
        self.assertEqual(rendered["state"]["storage_mode"], "archive")
        self.assertEqual(rendered["network"]["zakura"]["listen_addr"], "0.0.0.0:18434")

    def test_units_point_the_fork_ztreamer_at_the_cookie_listener(self):
        units = nu8fork.render_units(CONFIG, Path("/opt/nu8-fork/nu8fork.py"))
        fork_ztreamer = units["nu8-fork-ztreamer.service"]
        self.assertIn("--remote-rpc http://127.0.0.1:18231", fork_ztreamer)
        self.assertIn("--remote-rpc-cookie /mnt/nu8/fork/current/zakura/.cookie", fork_ztreamer)
        self.assertIn("OnUnitActiveSec=25s", units["nu8-fork-miner.timer"])

    def test_caddy_sends_grpc_to_ztreamer_and_serves_the_manifest(self):
        config = {**CONFIG, "public": {**CONFIG["public"], "host": "fork.example"}}
        site = nu8fork.render_caddyfile(config)
        self.assertIn("\nfork.example {", site)
        self.assertIn("reverse_proxy h2c://127.0.0.1:9067", site)
        self.assertIn("root * /var/www/nu8-fork", site)
        self.assertIn("Access-Control-Allow-Origin *", site)
        self.assertIn("reverse_proxy 127.0.0.1:9180 {\n\t\t\tbuffer_requests", site)
        self.assertIn("reverse_proxy 127.0.0.1:9181 {\n\t\t\tbuffer_requests", site)
        self.assertTrue(site.startswith("http://fork.example:18232 {"))
        self.assertIn("reverse_proxy 127.0.0.1:9182", site)
        self.assertIn("faucet --devnet", nu8fork.render_units(CONFIG, Path("/x.py"))["pqnet-faucet.service"])
        self.assertIn("nu8fork.py --config /etc/nu8-fork/fork.toml faucet",
                      nu8fork.render_units(CONFIG, Path("/opt/nu8fork.py"))["nu8-fork-faucet.service"])


TM = "tmBsTi2xWTjUdEXnuTceL7fecEQKeWaPDJd"
PQ = "tutest1laqucrdm34kkq3waj9jxkuqqm573npg6y0d03nsfdxkr8cx0yh0puj8ch3yn98nkq6d62dxy3aqm3xagaux62xah"


class FaucetTest(unittest.TestCase):
    def faucet(self, **settings):
        self.paid = []
        pay = lambda address, value: self.paid.append((address, value)) or "ab" * 32
        return faucet.Faucet({**CONFIG["faucet"], **settings}, pay, "tutest")

    def test_pays_a_transparent_or_pq_address_once_per_cooldown(self):
        tap = self.faucet()
        self.assertEqual(tap.request("1.2.3.4", TM, 0), (200, {"txid": "ab" * 32, "value": 20_000_000}))
        # The same IP waits out the cooldown, even for another address.
        status, body = tap.request("1.2.3.4", PQ, 10)
        self.assertEqual((status, body), (429, {"error": "try again in 6 s", "retryAfterSeconds": 6}))
        # So does the same address from another IP.
        self.assertEqual(tap.request("5.6.7.8", TM, 10)[0], 429)
        self.assertEqual(tap.request("5.6.7.8", PQ, 10)[0], 200)
        self.assertEqual(tap.request("1.2.3.4", TM, 15)[0], 200)
        self.assertEqual(len(self.paid), 3)

    def test_one_ipv6_64_is_one_client(self):
        tap = self.faucet()
        self.assertEqual(tap.request("2001:db8::1", TM, 0)[0], 200)
        self.assertEqual(tap.request("2001:db8::ffff:2", PQ, 1)[0], 429)
        self.assertEqual(tap.request("2001:db8:0:1::1", PQ, 1)[0], 200)

    def test_hourly_cap_covers_all_callers(self):
        tap = self.faucet(per_hour=2)
        self.assertEqual(tap.request("1.1.1.1", TM, 0)[0], 200)
        self.assertEqual(tap.request("2.2.2.2", PQ, 1)[0], 200)
        status, body = tap.request("3.3.3.3", "t2SRyAR26tXTnZHfpa3jPqeyYmxCbAZxUnh", 2)
        self.assertEqual((status, body["retryAfterSeconds"]), (429, 3599))

    def test_rejects_anything_but_a_testnet_address_before_paying(self):
        tap = self.faucet()
        for address in ("u1abc", "t1" + "x" * 33, TM + " --value 1", None, PQ.upper(),
                        PQ.replace("tutest1", "turegtest1")):
            self.assertEqual(tap.request("1.2.3.4", address, 0)[0], 400)
        self.assertEqual(self.paid, [])

    def test_a_failed_payment_counts_against_no_limit(self):
        tap = faucet.Faucet(CONFIG["faucet"], mock.Mock(side_effect=[OSError("node down"), "ab" * 32]),
                            "tutest")
        self.assertEqual(tap.request("1.2.3.4", TM, 0)[0], 502)
        self.assertEqual(tap.request("1.2.3.4", TM, 1)[0], 200)

    def test_one_client_cannot_take_the_whole_hourly_cap(self):
        tap = self.faucet(per_client_per_hour=2)
        self.assertEqual(tap.request("1.2.3.4", TM, 0)[0], 200)
        self.assertEqual(tap.request("1.2.3.4", PQ, 30)[0], 200)
        status, body = tap.request("1.2.3.4", "t2SRyAR26tXTnZHfpa3jPqeyYmxCbAZxUnh", 60)
        self.assertEqual((status, body["retryAfterSeconds"]), (429, 3541))
        self.assertEqual(tap.request("5.6.7.8", "t2SRyAR26tXTnZHfpa3jPqeyYmxCbAZxUnh", 60)[0], 200)

    def test_a_request_during_a_payment_is_turned_away_at_once(self):
        tap = self.faucet()
        with tap.paying:
            self.assertEqual(tap.request("1.2.3.4", TM, 0)[0], 503)
        self.assertEqual(tap.request("1.2.3.4", TM, 0)[0], 200)

    def test_devnet_faucet_takes_regtest_pq_addresses(self):
        tap = faucet.Faucet(CONFIG["devnet_faucet"], lambda address, value: "cd" * 32, "turegtest")
        self.assertEqual(tap.request("1.2.3.4", PQ.replace("tutest1", "turegtest1"), 0)[0], 200)
        self.assertEqual(tap.request("5.6.7.8", PQ, 0)[0], 400)

    def test_devnet_faucet_never_lets_pqnet_smoke_mine(self):
        calls = []
        utxos = [{"txid": "ee" * 32, "outputIndex": 0, "satoshis": 26_000_000, "height": 1},
                 {"txid": "ff" * 32, "outputIndex": 0, "satoshis": 26_000_000, "height": 150}]
        rpc = node_at_tip_200(utxos)
        pay = lambda config, node_rpc, address, value, *extra: calls.append(extra) or {"txid": "x"}
        with mock.patch.object(nu8fork, "rpc", rpc), mock.patch.object(nu8fork, "pay", pay):
            nu8fork.fund_devnet(CONFIG, TM, 20_000_000)
            # Only the coin from block 1 is mature at tip 200, and the call names it.
            self.assertEqual(calls, [("--outpoint", f"{'ee' * 32}:0")])
            utxos.pop(0)
            with self.assertRaisesRegex(nu8fork.ForkError, "no mature coins yet"):
                nu8fork.fund_devnet(CONFIG, TM, 20_000_000)

    def test_proof_of_work_faucet_names_a_mature_coin_instead_of_mining(self):
        config = {**CONFIG, "fork": {**CONFIG["fork"], "proof_of_work": True}}
        calls = []
        utxos = [{"txid": "ee" * 32, "outputIndex": 1, "satoshis": 26_000_000, "height": 1},
                 {"txid": "dd" * 32, "outputIndex": 0, "satoshis": 26_000_000, "height": 2}]
        # An unmined payment already spends the second coin.
        rpc = node_at_tip_200(utxos, mempool_spends=[("dd" * 32, 0)])
        pay = lambda config, node_rpc, address, value, *extra: calls.append(extra) or {"txid": "x"}
        with mock.patch.object(nu8fork, "rpc", rpc), mock.patch.object(nu8fork, "pay", pay), \
                mock.patch.object(nu8fork, "current_generation", lambda config: record()):
            for _ in range(5):
                nu8fork.fund(config, TM, 20_000_000)
                self.assertEqual(calls[-1][-2:], ("--outpoint", f"{'ee' * 32}:1"))
            utxos[0]["height"] = 150
            with self.assertRaisesRegex(nu8fork.ForkError, "no mature coins yet"):
                nu8fork.fund(config, TM, 20_000_000)



def node_at_tip_200(utxos: list[dict], mempool_spends: list[tuple[str, int]] = ()):
    """A fake `nu8fork.rpc` for a node at height 200 whose `OP_TRUE` address holds `utxos`
    and whose one mempool transaction spends `mempool_spends`."""
    def rpc(addr, method, params=None, **_):
        return {"getblockcount": 200, "getaddressutxos": utxos,
                "getrawmempool": ["aa" * 32] if mempool_spends else [],
                "getrawtransaction": {"vin": [{"txid": txid, "vout": vout}
                                              for txid, vout in mempool_spends]}}[method]
    return rpc


class RpcFilterTest(unittest.TestCase):
    def test_refuses_the_mining_methods_alone_or_in_a_batch(self):
        for body in ({"method": "submitblock", "params": ["00"]},
                     [{"method": "getblockcount"}, {"method": "getblocktemplate"}],
                     {"method": "submitsolution"}):
            self.assertEqual(rpc_filter.refusal(json.dumps(body).encode())["code"], -32601)

    def test_passes_everything_else_and_refuses_what_it_cannot_parse(self):
        for method in ("getblock", "getrawtransaction", "sendrawtransaction", "getaddressutxos"):
            self.assertIsNone(rpc_filter.refusal(json.dumps({"method": method}).encode()))
        self.assertEqual(rpc_filter.refusal(b'{"method": "submitblock"')["code"], -32700)


class ReserveTest(unittest.TestCase):
    def test_public_sweep_must_confirm_before_using_reserve(self):
        config = {**CONFIG, "seed": {"rpc": "public"}}
        generation = {**record(), "reserve_outputs": ["ab:1"]}
        coin = {"coinbase": False, "confirmations": 2}

        def lookup(host, method, params, **kwargs):
            if method == "getblockhash":
                return generation["seed"]["hash"]
            if method == "getrawtransaction":
                return {"confirmations": 2}
            self.assertEqual(method, "gettxout")
            self.assertEqual(params, ["ab", 1, host != "public"])
            return public_coin if host == "public" else coin

        with mock.patch.object(nu8fork, "rpc", side_effect=lookup):
            public_coin = coin
            with self.assertRaisesRegex(nu8fork.ForkError, "confirmed public sweep"):
                nu8fork.reserve_outpoint(config, generation, "fork", Path("cookie"))
            public_coin = None
            self.assertEqual(nu8fork.reserve_outpoint(config, generation, "fork", Path("cookie")), "ab:1")


if __name__ == "__main__":
    unittest.main()
