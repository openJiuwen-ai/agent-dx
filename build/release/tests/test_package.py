import json
import os
import importlib.util
import platform
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

s = importlib.util.spec_from_file_location("package", Path(__file__).resolve().parents[1] / "package.py")
pkg = importlib.util.module_from_spec(s)
s.loader.exec_module(pkg)


class PackageTests(unittest.TestCase):
    @unittest.skipUnless(sys.platform == "linux" and os.geteuid() == 0, "requires Linux root")
    def test_execd_bind_tree(self):
        from unittest.mock import patch
        from package_manifest import install_execd, sha256

        with tempfile.TemporaryDirectory() as temporary:
            prefix = Path(temporary)
            source = prefix / "adx-execd"
            source.write_bytes(Path("/bin/sh").read_bytes())
            source.chmod(0o755)
            digest = pkg.sha(source)
            with patch("package_manifest.sha256", wraps=sha256) as measure:
                root = install_execd(prefix, source, digest)
                self.assertEqual(measure.call_count, 1)
            self.assertEqual(root, prefix / "runtime/execd" / digest)
            binary = root / "usr/local/bin/adx-execd"
            self.assertEqual(pkg.sha(binary), digest)
            self.assertEqual(source.stat().st_mode & 0o777, 0o755)
            inode = binary.stat().st_ino
            self.assertEqual(install_execd(prefix, source, digest), root)
            self.assertEqual(binary.stat().st_ino, inode)
            for path in [root, *root.rglob("*")]:
                info = path.lstat()
                self.assertEqual((info.st_uid, info.st_gid, info.st_mode & 0o7777), (0, 0, 0o555))
            with self.assertRaises(ValueError):
                install_execd(prefix, source, "a" * 64)
            self.assertFalse((root.parent / ("a" * 64)).exists())
            extra = root / "tmp"
            extra.mkdir()
            with self.assertRaises(ValueError):
                install_execd(prefix, source, digest)
            extra.rmdir()
            binary.parent.chmod(0o755)
            with self.assertRaises(ValueError):
                install_execd(prefix, source, digest)
            binary.parent.chmod(0o555)
            binary.write_bytes(b"changed")
            with self.assertRaises(ValueError):
                install_execd(prefix, source, digest)
            binary.unlink()
            with self.assertRaises((ValueError, FileNotFoundError)):
                install_execd(prefix, source, digest)
            binary.symlink_to(source)
            with self.assertRaises(ValueError):
                install_execd(prefix, source, digest)

    @unittest.skipUnless(sys.platform == "linux" and os.geteuid() == 0, "requires Linux root")
    def test_split_install_keeps_original_execd_and_excludes_sidecars(self):
        from package_manifest import install_execd, install_runtime

        with tempfile.TemporaryDirectory() as temporary:
            prefix = Path(temporary)
            package = prefix / "package"
            (package / "runtime").mkdir(parents=True)
            elf = package / "runtime/adx-execd"
            elf.write_bytes(b"original")
            tree = install_execd(prefix, elf, pkg.sha(elf))
            init = package / "runtime/adx-init"
            image = package / "runtime/adx-runtime-rootfs.img"
            init.write_bytes(b"init")
            image.write_bytes(b"guest")
            bootstrap = package / "runtime/adx-bootstrap.img"
            bootstrap.write_bytes(b"boot-a")
            files = {str(p.relative_to(package)): pkg.sha(p) for p in [init, image, bootstrap]}
            install_runtime(prefix, package, files)
            install_runtime(prefix, package, files)
            drives = prefix / "runtime/execd/bootstrap"
            first = drives / (pkg.sha(bootstrap) + ".erofs")
            self.assertEqual(first.stat().st_mode & 0o7777, 0o444)
            bootstrap.write_bytes(b"boot-b")
            files["runtime/adx-bootstrap.img"] = pkg.sha(bootstrap)
            install_runtime(prefix, package, files)
            self.assertEqual(first.read_bytes(), b"boot-a")
            second = drives / (pkg.sha(bootstrap) + ".erofs")
            self.assertEqual(second.read_bytes(), b"boot-b")
            # AKernel copies the Execd tree, not the release's runtime/*.erofs.
            node = prefix / "node"
            shutil.copytree(prefix / "runtime/execd", node / "runtime/execd")
            for artifact in (first, second, tree / "usr/local/bin/adx-execd"):
                copied = node / artifact.relative_to(prefix)
                self.assertEqual(copied.read_bytes(), artifact.read_bytes())
                self.assertEqual(copied.stat().st_mode, artifact.stat().st_mode)
            self.assertFalse(list((node / "runtime").glob("*.erofs")))
            copied_drives = node / "runtime/execd/bootstrap"
            copied_drives.rename(node / "saved-drives")
            copied_drives.symlink_to(drives)
            with self.assertRaisesRegex(ValueError, "invalid runtime directory"):
                install_runtime(node, package, files)
            self.assertFalse((prefix / "runtime/envd").exists())
            envd = package / "bin/runtime/envd/envd"
            envd.parent.mkdir(parents=True)
            envd.write_bytes(b"envd")
            files["bin/runtime/envd/envd"] = pkg.sha(envd)
            install_runtime(prefix, package, files)
            service = prefix / "runtime/envd/envd"
            self.assertEqual(service.read_bytes(), b"envd")
            self.assertEqual(service.stat().st_mode & 0o7777, 0o555)
            installed = prefix / "runtime/init/adx-init"
            self.assertEqual(installed.read_bytes(), b"init")
            self.assertEqual(installed.stat().st_mode & 0o7777, 0o555)
            self.assertEqual((prefix / "runtime" / (pkg.sha(image) + ".erofs")).read_bytes(), b"guest")
            self.assertEqual((tree / "usr/local/bin/adx-execd").read_bytes(), b"original")
            os.chown(installed.parent, 0, 1)
            os.chown(installed, 0, 1)
            installed.chmod(0o644)
            install_runtime(prefix, package, files)
            for path in (installed.parent, installed):
                info = path.stat()
                self.assertEqual((info.st_uid, info.st_gid, info.st_mode & 0o7777), (0, 0, 0o555))
            init.write_bytes(b"updated")
            files["runtime/adx-init"] = pkg.sha(init)
            install_runtime(prefix, package, files)
            self.assertEqual(installed.read_bytes(), b"updated")
            self.assertEqual(installed.parent.stat().st_mode & 0o7777, 0o555)
            (installed.parent / "extra").touch()
            with self.assertRaises(ValueError):
                install_runtime(prefix, package, files)

    def test_inspector_is_part_of_the_platform_release(self):
        self.assertIn("adx-inspect", pkg.BINARIES)

    def test_complete_package_verifies_and_tampering_fails(self):
        with tempfile.TemporaryDirectory() as t:
            root = Path(t)
            binaries = root / "bin"
            binaries.mkdir()
            for name in pkg.BINARIES + ("adx-execd",):
                (binaries / name).write_bytes(b"fixture")
            (binaries / "adxctl").write_text("#!/bin/sh\nexit 0\n")
            redis = root / "redis"
            redis.write_text("#!/bin/sh\necho 'Redis server v=7.2.5 sha=fixture'\n")
            redis.chmod(0o700)
            redis_cli = root / "redis-cli"
            redis_cli.write_text("#!/bin/sh\necho 'redis-cli 7.2.5'\n")
            redis_cli.chmod(0o700)
            wheel = root / "adx_environment-1-py3-none-any.whl"
            wheel.write_bytes(b"fixture wheel")
            out = root / "package"
            m = pkg.assemble(
                binaries, redis, redis_cli, wheel, out,
                pkg.BuildIdentity("a" * 40, True, "test-fixture", "debug"),
            )
            self.assertTrue(m["dirty"])
            pkg.verify(out)
            self.assertIn("bin/redis-cli", m["files"])
            self.assertTrue((out / "bin/redis-cli").stat().st_mode & 0o111)
            self.assertTrue((out / "install.sh").stat().st_mode & 0o111)
            shipped_verifier = out / "lib/package_manifest.py"
            self.assertEqual(
                shipped_verifier.read_bytes(),
                (Path(__file__).resolve().parents[1] / "package_manifest.py").read_bytes(),
            )
            result = subprocess.run(
                [sys.executable, str(shipped_verifier), str(out)],
                text=True,
                capture_output=True,
            )
            self.assertEqual(result.returncode, 0, result.stderr)

            manifest_path = out / "manifest.json"
            original_manifest = manifest_path.read_text()
            legacy = json.loads(original_manifest)
            legacy["with_dfs"] = False
            manifest_path.write_text(json.dumps(legacy))
            with self.assertRaisesRegex(ValueError, "legacy with_dfs"):
                pkg.verify(out)
            installed_result = subprocess.run(
                [sys.executable, str(shipped_verifier), str(out)],
                text=True,
                capture_output=True,
            )
            self.assertNotEqual(installed_result.returncode, 0)
            self.assertIn("legacy with_dfs", installed_result.stderr)
            manifest_path.write_text(original_manifest)

            (out / "bin/adxctl").write_bytes(b"changed")
            with self.assertRaises(ValueError):
                pkg.verify(out)
            with self.assertRaises(ValueError):
                pkg.assemble(
                    binaries, redis, redis_cli, wheel, out,
                    pkg.BuildIdentity("a" * 40, True, "test-fixture", "debug"),
                )

    def test_bundled_sandboxd_matches_pinned_revision_and_target(self):
        for target, machine in (("x86_64-unknown-linux-gnu", 62), ("aarch64-unknown-linux-gnu", 183)):
            with self.subTest(target=target):
                self._check_bundled_sandboxd(target, machine)

    def _check_bundled_sandboxd(self, target, machine):
        other_target = "aarch64-unknown-linux-gnu" if machine == 62 else "x86_64-unknown-linux-gnu"
        other_machine = 183 if machine == 62 else 62
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            binaries = root / "bin"
            binaries.mkdir()
            for name in pkg.BINARIES + ("adx-execd", "adx-runtime-rootfs.img"):
                (binaries / name).write_bytes(b"fixture")
            redis = root / "redis"
            redis.write_text("#!/bin/sh\necho 'Redis server v=7.2.5 sha=fixture'\n")
            redis.chmod(0o700)
            redis_cli = root / "redis-cli"
            redis_cli.write_text("#!/bin/sh\necho 'redis-cli 7.2.5'\n")
            redis_cli.chmod(0o700)
            wheel = root / "adx_environment-1-py3-none-any.whl"
            wheel.write_bytes(b"fixture")
            backend = root / "backend"
            backend.mkdir()
            for name in pkg.SANDBOXD_BINARIES:
                (backend / name).write_bytes(b"\x7fELF\x02\x01" + bytes(12) + machine.to_bytes(2, "little"))
            runsc = root / "runsc"
            runsc.write_bytes(b"\x7fELF\x02\x01" + bytes(12) + machine.to_bytes(2, "little"))
            for name in pkg.gvisor_binaries(target, "release"):
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(runsc.read_bytes())
            rootfs_source = json.loads((pkg.ROOT / "third_party/runtime-rootfs/source.json").read_text())
            rootfs_pin = rootfs_source["artifacts"][target]
            rootfs_provenance = {
                "target": target, "base_sha256": rootfs_pin["sha256"],
                "manifest_digest": rootfs_pin["manifest_digest"],
                "layout": "split-v1",
                "rootfs_sha256": pkg.sha(binaries / "adx-runtime-rootfs.img"),
            }
            (binaries / "adx-runtime-rootfs.json").write_text(json.dumps(rootfs_provenance))
            (binaries / "adx-init").write_bytes(b"init fixture")
            (binaries / "adx-bootstrap.img").write_bytes(b"bootstrap")
            pin = json.loads((pkg.ROOT / "third_party/sandboxd/source.json").read_text())
            metadata = {
                "target": target,
                "sandboxd_revision": pin["revision"],
                "files": {name: pkg.sha(backend / name) for name in pkg.SANDBOXD_BINARIES},
            }
            (backend / "manifest.json").write_text(json.dumps(metadata))
            output = root / "release"
            pkg.assemble(
                binaries, redis, redis_cli, wheel, output,
                pkg.BuildIdentity("a" * 40, False, target, "release"),
                backend_dir=backend, runsc=runsc,
            )
            manifest = pkg.verify(output)
            self.assertTrue(manifest["with_sandboxd"])
            self.assertIn("runtime/adx-init", manifest["files"])
            digest = manifest["files"]["runtime/adx-execd"]
            for name, relative in (("adx-init", "init/adx-init"),
                                   ("adx-execd", f"execd/{digest}/usr/local/bin/adx-execd")):
                path = "bin/runtime/" + relative
                self.assertEqual(manifest["files"][path], manifest["files"]["runtime/" + name])
                self.assertTrue((output / path).samefile(output / "runtime" / name))
            self.assertIn("runtime/adx-bootstrap.img", manifest["files"])
            self.assertNotIn("runtime/adx-split-rootfs.img", manifest["files"])
            self.assertIn("lib/sandboxd_preflight.py", manifest["files"])
            for name in pkg.gvisor_binaries(target, "release"):
                self.assertIn(f"runtime/sandboxd/{name}", manifest["files"])
            for name in ("sandboxd.service", "sandboxd.toml", "oss.json", "registry.json",
                         "oss_auths.json", "registry_auths.json"):
                self.assertIn(f"etc/examples/sandboxd/{name}", manifest["files"])

            provenance_path = output / "runtime/adx-runtime-rootfs.json"
            original_provenance = provenance_path.read_text()
            rootfs_provenance["target"] = other_target
            provenance_path.write_text(json.dumps(rootfs_provenance))
            manifest["files"]["runtime/adx-runtime-rootfs.json"] = pkg.sha(provenance_path)
            (output / "manifest.json").write_text(json.dumps(manifest))
            with self.assertRaisesRegex(ValueError, "rootfs provenance mismatch"):
                pkg.verify(output)
            provenance_path.write_text(original_provenance)
            manifest["files"]["runtime/adx-runtime-rootfs.json"] = pkg.sha(provenance_path)
            (output / "manifest.json").write_text(json.dumps(manifest))

            packaged_runsc = output / "runtime/sandboxd/runsc"
            original_runsc = packaged_runsc.read_bytes()
            packaged_runsc.write_bytes(original_runsc[:18] + other_machine.to_bytes(2, "little"))
            manifest_path = output / "manifest.json"
            manifest["files"]["runtime/sandboxd/runsc"] = pkg.sha(packaged_runsc)
            manifest_path.write_text(json.dumps(manifest))
            with self.assertRaisesRegex(ValueError, "architecture mismatch: runsc"):
                pkg.verify(output)

            metadata["target"] = other_target
            (backend / "manifest.json").write_text(json.dumps(metadata))
            wrong_target = root / "wrong-target"
            with self.assertRaisesRegex(ValueError, "sandboxd revision or target mismatch"):
                pkg.assemble(
                    binaries, redis, redis_cli, wheel, wrong_target,
                    pkg.BuildIdentity("a" * 40, False, target, "release"),
                    backend_dir=backend, runsc=runsc,
                )
            self.assertFalse(wrong_target.exists())

            helper = root / "history/akernel.4/gvisor-bin/runsc-fd-parking"
            helper.unlink()
            with self.assertRaisesRegex(ValueError, "required artifact"):
                pkg.assemble(
                    binaries, redis, redis_cli, wheel, root / "missing-helper",
                    pkg.BuildIdentity("a" * 40, False, target, "release"),
                    backend_dir=backend, runsc=runsc,
                )
            self.assertFalse((root / "missing-helper").exists())

    def test_legacy_manifest_cannot_silently_disable_afs(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for mode in (True, False):
                (root / "manifest.json").write_text(json.dumps({
                    "schema_version": 1, "files": {}, "with_dfs": mode,
                }))
                with self.assertRaisesRegex(ValueError, "legacy with_dfs"):
                    pkg.verify(root)

    def test_package_ships_optional_split_process_binaries(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            binaries = root / "bin"
            binaries.mkdir()
            shipped = {
                "adxctl",
                "adx-inspect",
                "adx-coordinator",
                "adxlet",
                "adx-apiserver",
                "adx-ingress",
                "adx-relay",
            }
            for name in shipped | {"adx-data-plane-forward", "adx-execd"}:
                (binaries / name).write_bytes(b"fixture")
            redis = root / "redis"
            redis.write_text("#!/bin/sh\necho 'Redis server v=7.2.5 sha=fixture'\n")
            redis.chmod(0o700)
            redis_cli = root / "redis-cli"
            redis_cli.write_text("#!/bin/sh\necho 'redis-cli 7.2.5'\n")
            redis_cli.chmod(0o700)
            wheel = root / "adx_environment-1-py3-none-any.whl"
            wheel.write_bytes(b"fixture")
            output = root / "package"
            manifest = pkg.assemble(
                binaries, redis, redis_cli, wheel, output,
                pkg.BuildIdentity("a" * 40, True, "test-fixture", "debug"),
            )
            self.assertEqual({p.name for p in (output / "bin").iterdir()}, shipped | {"redis-server", "redis-cli"})
            self.assertEqual(manifest["runtime_control"], "execution_token")
            self.assertNotIn("bin/adx-data-plane-forward", manifest["files"])
            self.assertNotIn("bin/afs-meta", manifest["files"])
            # The deployed worker consumes this packaged file, not a separate
            # copy. Keep only the permissions required by the E2B guest.
            oci_path = "etc/examples/e2b-runc-oci-spec.json"
            self.assertIn(oci_path, manifest["files"])
            oci_spec = json.loads((output / oci_path).read_text())
            expected_capabilities = {
                "CAP_AUDIT_WRITE", "CAP_KILL", "CAP_NET_BIND_SERVICE",
                "CAP_SETUID", "CAP_SETGID", "CAP_CHOWN", "CAP_DAC_OVERRIDE", "CAP_FOWNER",
            }
            for group in ("bounding", "effective", "inheritable", "permitted"):
                self.assertEqual(set(oci_spec["process"]["capabilities"][group]), expected_capabilities)
            pkg.verify(output)

    def test_afs_artifacts_are_only_shipped_when_enabled(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            binaries = root / "bin"
            binaries.mkdir()
            for name in pkg.BINARIES + pkg.AFS_BINARIES + ("adx-execd",):
                (binaries / name).write_bytes(b"fixture")
            redis = root / "redis"
            redis.write_text("#!/bin/sh\necho 'Redis server v=7.2.5 sha=fixture'\n")
            redis.chmod(0o700)
            redis_cli = root / "redis-cli"
            redis_cli.write_text("#!/bin/sh\necho 'redis-cli 7.2.5'\n")
            redis_cli.chmod(0o700)
            wheel = root / "adx_environment-1-py3-none-any.whl"
            wheel.write_bytes(b"fixture")
            module_names = ("libafs_hixl.so", "libafs_hixl_fabric.so")
            module_paths = {f"bin/{name}" for name in module_names}
            for name in module_names:
                (binaries / name).write_bytes(name.encode())

            default_output = root / "default-package"
            default_manifest = pkg.assemble(
                binaries, redis, redis_cli, wheel, default_output,
                pkg.BuildIdentity("a" * 40, True, "test-fixture", "debug")
            )
            self.assertNotIn("with_afs", default_manifest)
            self.assertNotIn("bin/afs-meta", default_manifest["files"])
            self.assertFalse((default_output / "etc/examples/afs").exists())
            self.assertTrue(module_paths.isdisjoint(default_manifest["files"]))
            pkg.verify(default_output)

            afs_output = root / "afs-package"
            afs_manifest = pkg.assemble(
                binaries, redis, redis_cli, wheel, afs_output,
                pkg.BuildIdentity("a" * 40, True, "test-fixture", "debug"),
                with_afs=True,
            )
            self.assertTrue(afs_manifest["with_afs"])
            self.assertIn("bin/afs-meta", afs_manifest["files"])
            self.assertIn("bin/afs-node", afs_manifest["files"])
            self.assertIn("etc/examples/afs/meta.toml", afs_manifest["files"])
            self.assertIn("etc/examples/afs/meta-plain.toml", afs_manifest["files"])
            self.assertIn("etc/examples/afs/node-plain.toml", afs_manifest["files"])
            self.assertIn("etc/examples/afs/deployment-ownerfs-local.yaml", afs_manifest["files"])
            self.assertIn("third_party/afs-source/LICENSE", afs_manifest["files"])
            self.assertIn("third_party/afs-source/NOTICE", afs_manifest["files"])
            self.assertTrue(module_paths.isdisjoint(afs_manifest["files"]))
            pkg.verify(afs_output)

            hixl_output = root / "hixl-package"
            hixl_manifest = pkg.assemble(
                binaries, redis, redis_cli, wheel, hixl_output,
                pkg.BuildIdentity("a" * 40, True, "aarch64-unknown-linux-gnu", "debug"),
                with_afs=True, with_hixl=True,
            )
            self.assertIs(hixl_manifest["with_hixl"], True)
            self.assertTrue(module_paths.issubset(hixl_manifest["files"]))
            pkg.verify(hixl_output)
            for name in module_names:
                module_path = f"bin/{name}"
                module_file = hixl_output / module_path
                self.assertEqual(module_file.read_bytes(), name.encode())
                with self.subTest(missing_module=name):
                    manifest = {**hixl_manifest, "files": dict(hixl_manifest["files"])}
                    del manifest["files"][module_path]
                    (hixl_output / "manifest.json").write_text(json.dumps(manifest))
                    module_file.unlink()
                    with self.assertRaisesRegex(ValueError, "incomplete package"):
                        pkg.verify(hixl_output)
                    module_file.write_bytes(name.encode())
                with self.subTest(unexpected_module=name):
                    manifest = {**afs_manifest, "files": dict(afs_manifest["files"])}
                    manifest["files"][module_path] = hixl_manifest["files"][module_path]
                    (afs_output / "manifest.json").write_text(json.dumps(manifest))
                    (afs_output / module_path).write_bytes(name.encode())
                    with self.assertRaisesRegex(ValueError, "HIXL module is present without with_hixl"):
                        pkg.verify(afs_output)
                    (afs_output / module_path).unlink()
            (afs_output / "manifest.json").write_text(json.dumps(afs_manifest))

            yaml_path = "etc/examples/afs/deployment-ownerfs-local.yaml"
            manifest_path = afs_output / "manifest.json"
            manifest = json.loads(manifest_path.read_text())
            del manifest["files"][yaml_path]
            (afs_output / yaml_path).unlink()
            manifest_path.write_text(json.dumps(manifest))
            with self.assertRaisesRegex(ValueError, "incomplete package"):
                pkg.verify(afs_output)
            manifest["files"][yaml_path] = afs_manifest["files"][yaml_path]
            manifest_path.write_text(json.dumps(manifest))
            source_yaml = (
                Path(__file__).resolve().parents[3]
                / "build/config/examples/afs/deployment-ownerfs-local.yaml"
            )
            (afs_output / yaml_path).write_bytes(source_yaml.read_bytes())

            (afs_output / "bin/afs-node").write_bytes(b"tampered")
            with self.assertRaises(ValueError):
                pkg.verify(afs_output)

    def test_cli_assemble_accepts_with_afs_flag(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            binaries = root / "bin"
            binaries.mkdir()
            for name in pkg.BINARIES + pkg.AFS_BINARIES + ("adx-execd",):
                (binaries / name).write_bytes(b"fixture")
            redis = root / "redis"
            redis.write_text("#!/bin/sh\necho 'Redis server v=7.2.5 sha=fixture'\n")
            redis.chmod(0o700)
            redis_cli = root / "redis-cli"
            redis_cli.write_text("#!/bin/sh\necho 'redis-cli 7.2.5'\n")
            redis_cli.chmod(0o700)
            wheel = root / "adx_environment-1-py3-none-any.whl"
            wheel.write_bytes(b"fixture")
            output = root / "package"

            result = subprocess.run(
                [
                    sys.executable,
                    str(Path(__file__).resolve().parents[1] / "package.py"),
                    "assemble",
                    "--binary-dir",
                    str(binaries),
                    "--redis",
                    str(redis),
                    "--redis-cli",
                    str(redis_cli),
                    "--wheel",
                    str(wheel),
                    "--output",
                    str(output),
                    "--target",
                    "test-fixture",
                    "--profile",
                    "debug",
                    "--with-afs",
                ],
                text=True,
                capture_output=True,
            )

            self.assertEqual(result.returncode, 0, result.stderr)
            manifest = pkg.verify(output)
            self.assertTrue(manifest["with_afs"])
            self.assertIn("bin/afs-meta", manifest["files"])

    def test_afs_package_requires_both_runtime_binaries(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            binaries = root / "bin"
            binaries.mkdir()
            for name in pkg.BINARIES + ("afs-meta", "adx-execd"):
                (binaries / name).write_bytes(b"fixture")
            redis = root / "redis"
            redis.write_text("#!/bin/sh\necho 'Redis server v=7.2.5 sha=fixture'\n")
            redis.chmod(0o700)
            redis_cli = root / "redis-cli"
            redis_cli.write_text("#!/bin/sh\necho 'redis-cli 7.2.5'\n")
            redis_cli.chmod(0o700)
            wheel = root / "adx_environment-1-py3-none-any.whl"
            wheel.write_bytes(b"fixture")
            with self.assertRaises(ValueError):
                pkg.assemble(
                    binaries,
                    redis,
                    redis_cli,
                    wheel,
                    root / "afs-package",
                    pkg.BuildIdentity("a" * 40, True, "test-fixture", "debug"),
                    with_afs=True,
                )

    def test_package_ships_complete_optional_envd_provenance(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            binaries = root / "bin"
            binaries.mkdir()
            for name in pkg.BINARIES + ("adx-execd",):
                (binaries / name).write_bytes(b"fixture")
            redis = root / "redis"
            redis.write_text("#!/bin/sh\necho 'Redis server v=7.2.5 sha=fixture'\n")
            redis.chmod(0o700)
            redis_cli = root / "redis-cli"
            redis_cli.write_text("#!/bin/sh\necho 'redis-cli 7.2.5'\n")
            redis_cli.chmod(0o700)
            wheel = root / "adx_environment-1-py3-none-any.whl"
            wheel.write_bytes(b"fixture wheel")
            envd = binaries / "envd"
            envd.mkdir()
            (envd / "LICENSE").write_text("Apache-2.0\n")
            binary = envd / "envd"
            binary.write_bytes(b"envd")
            (envd / "manifest.json").write_text(json.dumps({"sha256": pkg.sha(binary)}))

            def assemble(destination):
                identity = pkg.BuildIdentity("a" * 40, False, "fixture", "debug")
                return pkg.assemble(binaries, redis, redis_cli, wheel, destination, identity)

            output = root / "package"
            manifest = assemble(output)
            self.assertIn("runtime/envd/manifest.json", manifest["files"])
            self.assertIn("runtime/envd/LICENSE", manifest["files"])
            self.assertEqual(manifest["files"]["bin/runtime/envd/envd"], pkg.sha(binary))
            binary.write_bytes(b"wrong version")
            with self.assertRaisesRegex(ValueError, "envd binary"):
                assemble(root / "bad")
            binary.rename(binaries / "adx-envd")
            with self.assertRaisesRegex(ValueError, "multiple sources"):
                assemble(root / "mixed")
            (envd / "LICENSE").rename(binaries / "envd-LICENSE")
            (envd / "manifest.json").rename(binaries / "envd-manifest.json")
            envd.rmdir()
            (binaries / "adx-envd").write_bytes(b"envd")
            self.assertEqual(assemble(root / "component")["files"], manifest["files"])
            pkg.verify(output)
            (output / "runtime/envd/manifest.json").write_text("tampered")
            with self.assertRaises(ValueError):
                pkg.verify(output)

    def test_package_rejects_incomplete_envd_provenance(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            package = root / "package"
            package.mkdir()
            (package / "manifest.json").write_text(
                json.dumps({"schema_version": 1, "files": {"runtime/envd/LICENSE": "a" * 64}})
            )
            with self.assertRaisesRegex(ValueError, "incomplete envd provenance"):
                pkg.verify(package)

    def test_missing_artifact_never_creates_package(self):
        with tempfile.TemporaryDirectory() as t:
            root = Path(t)
            out = root / "package"
            with self.assertRaises(ValueError):
                pkg.assemble(
                    root,
                    root / "redis",
                    root / "redis-cli",
                    root / "adx_environment-1.whl",
                    out,
                    pkg.BuildIdentity("a" * 40, True, "fixture", "debug"),
                )
            self.assertFalse(out.exists())

    @unittest.skipUnless(sys.platform.startswith("linux"), "installer targets Linux hosts")
    def test_installer_exposes_bundled_sbox_without_replacing_unmanaged_command(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            binaries = root / "bin"
            binaries.mkdir()
            for name in pkg.BINARIES + ("adx-execd",):
                (binaries / name).write_bytes(b"fixture")
            redis = root / "redis"
            redis.write_text("#!/bin/sh\necho 'Redis server v=7.2.5 sha=fixture'\n")
            redis.chmod(0o700)
            redis_cli = root / "redis-cli"
            redis_cli.write_text("#!/bin/sh\necho 'redis-cli 7.2.5'\n")
            redis_cli.chmod(0o700)
            wheel = root / "adx_environment-1-py3-none-any.whl"
            wheel.write_bytes(b"fixture")
            target = f"{platform.machine()}-unknown-linux-gnu"
            machine = {"x86_64": 62, "aarch64": 183}[platform.machine()]
            elf = b"\x7fELF\x02\x01" + bytes(12) + machine.to_bytes(2, "little")
            backend = root / "backend"
            backend.mkdir()
            for name in pkg.SANDBOXD_BINARIES:
                (backend / name).write_bytes(elf)
            pin = json.loads((pkg.ROOT / "third_party/sandboxd/source.json").read_text())
            (backend / "manifest.json").write_text(json.dumps({
                "target": target,
                "sandboxd_revision": pin["revision"],
                "files": {name: pkg.sha(backend / name) for name in pkg.SANDBOXD_BINARIES},
            }))
            runsc = root / "runsc"
            runsc.write_bytes(elf)
            for name in pkg.gvisor_binaries(target, "debug"):
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(elf)
            package = root / "package"
            pkg.assemble(
                binaries, redis, redis_cli, wheel, package,
                pkg.BuildIdentity("a" * 40, False, target, "debug"),
                backend_dir=backend, runsc=runsc,
            )
            prefix = root / "opt/adx"
            bin_dir = root / "commands"
            bin_dir.mkdir()
            sbox = bin_dir / "sbox"
            sbox.write_text("existing")
            command = [str(package / "install.sh"), "--prefix", str(prefix), "--bin-dir", str(bin_dir)]
            self.assertNotEqual(subprocess.run(command, capture_output=True).returncode, 0)
            self.assertEqual(sbox.read_text(), "existing")
            self.assertFalse(prefix.exists())
            sbox.unlink()
            result = subprocess.run(command, text=True, capture_output=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(sbox.resolve(), prefix / "releases" / ("a" * 40) / "runtime/sandboxd/sbox")

            without_backend = root / "without-backend"
            pkg.assemble(
                binaries, redis, redis_cli, wheel, without_backend,
                pkg.BuildIdentity("b" * 40, False, target, "debug"),
            )
            result = subprocess.run(
                [str(without_backend / "install.sh"), "--prefix", str(prefix), "--bin-dir", str(bin_dir)],
                text=True, capture_output=True,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertFalse(sbox.is_symlink())

    @unittest.skipUnless(sys.platform.startswith("linux"), "installer targets Linux hosts")
    def test_installer_verifies_and_installs_without_overwriting_host_state(self):
        with tempfile.TemporaryDirectory() as t:
            root = Path(t)
            binaries = root / "bin"
            binaries.mkdir()
            for name in pkg.BINARIES + ("adx-execd",):
                (binaries / name).write_bytes(b"fixture")
            (binaries / "adxctl").write_text("#!/bin/sh\nexit 0\n")
            redis = root / "redis"
            redis.write_text("#!/bin/sh\necho 'Redis server v=7.2.5 sha=fixture'\n")
            redis.chmod(0o700)
            redis_cli = root / "redis-cli"
            redis_cli.write_text("#!/bin/sh\necho 'redis-cli 7.2.5'\n")
            redis_cli.chmod(0o700)
            wheel = root / "adx_environment-1-py3-none-any.whl"
            wheel.write_bytes(b"fixture wheel")
            package = root / "package"
            target = f"{platform.machine()}-unknown-linux-gnu"
            pkg.assemble(
                binaries, redis, redis_cli, wheel, package,
                pkg.BuildIdentity("a" * 40, False, target, "debug"),
            )
            prefix = root / "opt/adx"
            bin_dir = root / "usr/local/bin"
            command = [str(package / "install.sh"), "--prefix", str(prefix), "--bin-dir", str(bin_dir)]
            bin_dir.mkdir(parents=True)
            unmanaged = bin_dir / "adxctl"
            unmanaged.write_text("unmanaged\n")
            self.assertNotEqual(subprocess.run(command, capture_output=True).returncode, 0)
            self.assertFalse(prefix.exists())
            unmanaged.unlink()
            result = subprocess.run(command, text=True, capture_output=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            release = prefix / "releases" / ("a" * 40)
            self.assertEqual((prefix / "current").resolve(), release)
            self.assertEqual((bin_dir / "adxctl").resolve(), release / "bin/adxctl")
            self.assertEqual(
                subprocess.check_output([release / "bin/redis-cli", "--version"], text=True).strip(), "redis-cli 7.2.5"
            )
            self.assertEqual(subprocess.run([bin_dir / "adxctl"]).returncode, 0)
            pkg.verify(release)
            config = prefix / "config/deployment.yaml"
            config.write_text("user config\n")
            state = prefix / "data/user-state"
            state.write_text("user state\n")
            runtime = prefix / "run/supervisor.sock"
            runtime.write_text("runtime state\n")
            upgraded_package = root / "upgraded-package"
            pkg.assemble(
                binaries, redis, redis_cli, wheel, upgraded_package,
                pkg.BuildIdentity("b" * 40, False, target, "debug"),
            )
            upgraded_command = [
                str(upgraded_package / "install.sh"),
                "--prefix",
                str(prefix),
                "--bin-dir",
                str(bin_dir),
            ]
            upgraded = subprocess.run(upgraded_command, text=True, capture_output=True)
            self.assertEqual(upgraded.returncode, 0, upgraded.stderr)
            upgraded_release = prefix / "releases" / ("b" * 40)
            self.assertEqual((prefix / "current").resolve(), upgraded_release)
            self.assertEqual((bin_dir / "adxctl").resolve(), upgraded_release / "bin/adxctl")
            pkg.verify(upgraded_release)
            self.assertTrue(release.is_dir())
            self.assertNotEqual(subprocess.run(upgraded_command, capture_output=True).returncode, 0)
            replaced = subprocess.run(upgraded_command + ["--replace"], text=True, capture_output=True)
            self.assertEqual(replaced.returncode, 0, replaced.stderr)
            self.assertEqual((prefix / "current").resolve(), upgraded_release)
            self.assertEqual(config.read_text(), "user config\n")
            self.assertEqual(state.read_text(), "user state\n")
            self.assertEqual(runtime.read_text(), "runtime state\n")


if __name__ == "__main__":
    unittest.main()
