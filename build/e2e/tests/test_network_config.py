"""The sandboxd bridge address must be routable inside runc netns."""

import importlib.util
import ipaddress
from pathlib import Path
import unittest


ROOT = Path(__file__).resolve().parents[1]


class SandboxdNetworkConfigTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        spec = importlib.util.spec_from_file_location(
            "e2e_network_config", ROOT / "network_config.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        cls.network = module

    def test_each_node_uses_a_host_address_as_its_default_gateway(self):
        for node, subnet in (("node1", "10.231.16.0/20"),
                             ("node2", "10.231.32.0/20")):
            with self.subTest(node=node):
                gateway = ipaddress.ip_interface(self.network.sandboxd_gateway_range(node))
                self.assertEqual(str(gateway.network), subnet)
                self.assertEqual(gateway.ip, gateway.network.network_address + 1)
                self.assertNotEqual(gateway.ip, gateway.network.network_address)

    def test_default_keeps_iptables_without_selective_delivery(self):
        # Source-gate also runs on Python 3.9. Check every emitted TOML
        # assignment, including duplicates, without requiring tomllib.
        self.assertCountEqual(self.network.sandboxd_network("node1", False).splitlines(), [
            'ip_range = "10.231.16.1/20"',
            'nat_backend = "iptables"',
            "enable_local_dnat = true",
            "enable_network_acl = true",
        ])

    def test_only_the_relay_host_receives_the_selective_listener(self):
        runtime = "10.231.32.1:19003"
        self.assertCountEqual(self.network.sandboxd_network("node2", True).splitlines(), [
            'ip_range = "10.231.32.1/20"',
            'nat_backend = "bpfnat"',
            "enable_local_dnat = true",
            "enable_network_acl = true",
            "selective_egress_port = 19004",
            f'trusted_local_endpoints = ["{runtime}"]',
        ])
        endpoint = "0.0.0.0:19004"
        collector = "10.0.0.2:14317"
        for mode in ("embedded", "standalone"):
            node = {"proxy_mode": mode, "runtime_control": {"advertised_address": f"http://{runtime}"}}
            env = {}
            self.network.configure_egress(node, env, collector)
            if mode == "embedded":
                self.assertEqual(node.get("egress"), {"endpoint": endpoint, "internal_endpoints": [collector]})
                self.assertEqual(env, {})
            else:
                self.assertEqual(node.get("egress"), {})
                self.assertEqual(env, {
                    "ADX_EGRESS_ENDPOINT": endpoint,
                    "ADX_EGRESS_INTERNAL_ENDPOINTS": collector,
                })


if __name__ == "__main__":
    unittest.main()
