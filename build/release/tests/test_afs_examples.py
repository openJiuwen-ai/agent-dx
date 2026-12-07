import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
PACKAGED = ROOT / "build/config/examples/afs"
NYDUS = ROOT / "build/e2e/afs/nydus"


class AfsExampleTests(unittest.TestCase):
    def test_packaged_examples_are_secure(self):
        # Config::resolve of these same files is exercised by afs/tests/config_contract.rs.
        # Keep this package-copy contract runnable in ADX's Python 3.9 image.
        identity = "node-192-0-2-10"
        for name in ("meta", "node"):
            text = (PACKAGED / f"{name}.toml").read_text()
            lines = [line.strip() for line in text.splitlines() if line.strip() and not line.lstrip().startswith("#")]
            expected = {
                "id": identity,
                "fs": "all",
                "auth_mode": "mtls",
                "cluster_nodes": '["192.0.2.10"]',
                "tls_encryption_enabled": "true",
                "tls_ca_certificate": "/opt/adx/config/afs/tls/ca.pem",
                "tls_identity_certificate": f"/opt/adx/config/afs/tls/{identity}.pem",
                "tls_identity_private_key": f"/opt/adx/config/afs/tls/{identity}-key.pem",
            }
            if name == "node":
                expected.update(meta_endpoint="https://192.0.2.10:7400")
            for field, value in expected.items():
                rendered = (
                    value
                    if field in {"cluster_nodes", "tls_encryption_enabled"}
                    else f'"{value}"'
                )
                self.assertIn(f"{field} = {rendered}", lines)
            self.assertNotIn("tls_server_name", text)
            self.assertNotIn("trusted_node_certs", text)

        deployment = (PACKAGED / "deployment-ownerfs-local.yaml").read_text()
        self.assertIn("with_afs: true", deployment)
        self.assertIn("/opt/adx/config/afs/meta.toml", deployment)
        self.assertIn("/opt/adx/config/afs/node.toml", deployment)

    def test_packaged_plain_examples_are_explicit(self):
        for name in ("meta-plain", "node-plain"):
            text = (PACKAGED / f"{name}.toml").read_text()
            lines = text.splitlines()
            self.assertIn('auth_mode = "plain"', lines)
            self.assertIn("tls_encryption_enabled = false", lines)
            self.assertNotIn("tls_ca_certificate", text)
            self.assertNotIn("tls_identity_certificate", text)
            self.assertNotIn("tls_identity_private_key", text)

    def test_nydus_dfs_fixtures_use_ip_identity_and_encrypted_mtls(self):
        for name, address in (
            ("meta", "10.203.0.10"),
            ("node-a", "10.203.0.20"),
            ("node-b", "10.203.0.21"),
            ("node-c", "10.203.0.22"),
        ):
            text = (NYDUS / f"{name}.toml").read_text()
            self.assertIn(f'id = "node-{address.replace(".", "-")}"', text)
            self.assertIn(
                'cluster_nodes = ["10.203.0.10", "10.203.0.20", "10.203.0.21", "10.203.0.22"]',
                text,
            )
            self.assertIn('auth_mode = "mtls"', text)
            self.assertIn("tls_encryption_enabled = true", text)
            self.assertNotIn("tls_server_name", text)
            self.assertNotIn("trusted_node_certs", text)

if __name__ == "__main__":
    unittest.main()
