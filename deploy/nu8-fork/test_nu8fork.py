"""Tests for nu8fork.py's rendering. The host commands are exercised on the fork host."""

import sys
import tomllib
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import nu8fork  # noqa: E402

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
        self.assertEqual(rendered["state"]["storage_mode"], "archive")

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
        self.assertTrue(site.startswith("fork.example {"))
        self.assertIn("reverse_proxy h2c://127.0.0.1:9067", site)
        self.assertIn("root * /var/www/nu8-fork", site)
        self.assertIn("Access-Control-Allow-Origin *", site)


if __name__ == "__main__":
    unittest.main()
