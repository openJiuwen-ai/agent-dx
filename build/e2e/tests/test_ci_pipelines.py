import importlib.util
import json
import os
import re
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[3]
BASH = shutil.which("bash")


class IndependentPipelineTests(unittest.TestCase):
    def test_plugin_packages_are_selected_without_core_jobs(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            agent = root / "buildkite-agent"
            agent.write_text('#!/bin/sh\nprintf "%s\\n" "$*" >> "$UPLOAD_ARGUMENTS"\n')
            agent.chmod(0o755)
            arguments = root / "arguments"
            environment = {key: value for key, value in os.environ.items()
                           if not key.startswith(("ADX_", "BUILDKITE_"))}
            environment.update(BUILDKITE_PIPELINE_SLUG="agent-dx", UPLOAD_ARGUMENTS=str(arguments),
                               PATH=str(root) + os.pathsep + os.environ["PATH"])
            for slug, flag, expected, status in [
                ("agent-dx", None, ["pipeline upload .buildkite/pipeline-package.yml"], 0),
                ("agent-dx", "0", ["pipeline upload .buildkite/pipeline-package.yml"], 0),
                ("agent-dx", "1", ["pipeline upload .buildkite/pipeline-plugins.yml"], 0),
                ("agent-dx-ascend-adapter", None, ["pipeline upload .buildkite/pipeline-plugins.yml"], 0),
                ("agent-dx-ascend-adapter", "1", ["pipeline upload .buildkite/pipeline-plugins.yml"], 0),
                ("agent-dx", "invalid", [], 2),
            ]:
                with self.subTest(slug=slug, flag=flag):
                    arguments.unlink(missing_ok=True)
                    env = dict(environment, BUILDKITE_PIPELINE_SLUG=slug)
                    if flag is not None:
                        env["ADX_PLUGINS_ONLY"] = flag
                    result = subprocess.run([BASH, str(ROOT / ".buildkite/select-pipeline.sh")],
                                            cwd=ROOT, env=env, capture_output=True, text=True)
                    self.assertEqual(result.returncode, status, result.stderr)
                    actual = arguments.read_text().splitlines() if arguments.exists() else []
                    self.assertEqual(actual, expected)

    def test_plugin_version_is_validated_before_build_bootstrap(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / ".buildkite").mkdir()
            (root / ".buildkite/package-ascend-adapter.sh").write_text(
                (ROOT / ".buildkite/package-ascend-adapter.sh").read_text())
            (root / ".buildkite/bootstrap-build.sh").write_text('printf "%s\\n" "$version"\nexit 93\n')
            git = root / "git"
            git.write_text('#!/bin/sh\n[ "$1" != rev-parse ] || printf "%s\\n" "$BUILDKITE_COMMIT"\nexit 0\n')
            git.chmod(0o755)
            environment = {key: value for key, value in os.environ.items()
                           if not key.startswith(("ADX_", "BUILDKITE_"))}
            environment.update(PATH=str(root) + os.pathsep + os.environ["PATH"], BUILDKITE_COMMIT="a" * 40)
            for version, expected in [(None, 93), ("v0.1.0-rc.5", 93), ("../bad", 2), ("bad version", 2)]:
                with self.subTest(version=version):
                    env = dict(environment)
                    if version is not None:
                        env["ADX_ASCEND_ADAPTER_VERSION"] = version
                    result = subprocess.run([BASH, ".buildkite/package-ascend-adapter.sh"], cwd=root,
                                            env=env, capture_output=True, text=True)
                    self.assertEqual(result.returncode, expected, result.stderr)
                    if expected == 93:
                        self.assertEqual(result.stdout.strip(), version or "devel+aaaaaaaaaaaa")

    def test_optional_plugin_dependency_skips_default_checkout(self):
        git_executable = shutil.which("git")
        self.assertIsNotNone(git_executable)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            dependency, checkout = root / "dependency", root / "checkout"
            dependency.mkdir()
            checkout.mkdir()

            def git(repo, *arguments):
                return subprocess.check_output([git_executable, "-c", "protocol.file.allow=always",
                                                "-c", "user.name=CI", "-c", "user.email=ci@example.invalid",
                                                *arguments], cwd=repo, text=True, stderr=subprocess.STDOUT)

            git(dependency, "init")
            (dependency / "source").write_text("pinned dependency")
            git(dependency, "add", ".")
            git(dependency, "commit", "-m", "fixture")
            revision = git(dependency, "rev-parse", "HEAD").strip()
            git(checkout, "init")
            modules = (ROOT / ".gitmodules").read_text()
            modules = re.sub(r"(?m)^(\s*url = ).+$", lambda m: m[1] + str(dependency), modules)
            (checkout / ".gitmodules").write_text(modules)
            git(checkout, "add", ".gitmodules")
            git(checkout, "update-index", "--add", "--cacheinfo",
                f"160000,{revision},third_party/mind-cluster")
            git(checkout, "commit", "-m", "fixture")
            git(checkout, "submodule", "update", "--init")
            source = checkout / "third_party/mind-cluster/source"
            self.assertFalse(source.exists(), "core checkouts must not fetch the optional plugin dependency")
            git(checkout, "submodule", "update", "--init", "--checkout", "--depth=1", "third_party/mind-cluster")
            self.assertEqual(source.read_text(), "pinned dependency")

    def test_plugin_release_is_available_as_buildkite_artifacts(self):
        pipeline = yaml.safe_load((ROOT / ".buildkite/pipeline-plugins.yml").read_text())
        job = next(step for step in pipeline["steps"] if step["key"] == "ascend-adapter-package")
        self.assertEqual(job["agents"]["arch"], "amd64")
        self.assertIn("out/ascend-oci-adapter/dist/*.tar.gz", job["artifact_paths"])
        self.assertIn("out/ascend-oci-adapter/dist/*.sha256", job["artifact_paths"])
        image = json.loads((ROOT / "build/images/build-environment.json").read_text())["ci_image"]
        self.assertEqual(job["plugins"][0]["kubernetes"]["podSpec"]["containers"][0]["image"], image)

    def test_master_nightly_uses_obs_and_rejects_other_branches(self):
        schedule = json.loads((ROOT / ".buildkite/master-nightly.json").read_text())
        self.assertEqual(schedule["branch"], "master")
        self.assertEqual(schedule["commit"], "HEAD")
        self.assertEqual(schedule["cronline"], "0 2 * * * Asia/Shanghai")
        self.assertFalse(schedule["enabled"])
        self.assertEqual(schedule["env"]["ADX_ARTIFACT_TRANSPORT"], "obs")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            agent = root / "buildkite-agent"
            agent.write_text('#!/bin/sh\nprintf "%s\\n" "$@" >> "$UPLOAD_ARGUMENTS"\n')
            agent.chmod(0o755)
            arguments = root / "arguments"
            env = {key: value for key, value in os.environ.items() if not key.startswith(("ADX_", "BUILDKITE_"))}
            env.update(schedule["env"])
            env.update(BUILDKITE_BRANCH="master", BUILDKITE_PIPELINE_SLUG="agent-dx",
                       PATH=str(root) + os.pathsep + os.environ["PATH"], UPLOAD_ARGUMENTS=str(arguments))
            cases = [({}, 0), ({"BUILDKITE_BRANCH": "feature/example"}, 2),
                     ({"ADX_ARTIFACT_TRANSPORT": "buildkite"}, 0),
                     ({"BUILDKITE_PIPELINE_SLUG": "agent-dx-python-sdk"}, 2)]
            for overrides, status in cases:
                with self.subTest(overrides=overrides):
                    arguments.unlink(missing_ok=True)
                    result = subprocess.run([BASH, str(ROOT / ".buildkite/select-pipeline.sh")],
                                            cwd=ROOT, env=dict(env, **overrides), capture_output=True, text=True)
                    self.assertEqual(result.returncode, status, result.stderr)
                    if status == 0:
                        self.assertEqual(arguments.read_text().splitlines(),
                                         ["pipeline", "upload", ".buildkite/pipeline-package.yml"])
                    else:
                        self.assertFalse(arguments.exists())

    def test_base_defaults_to_afs_without_expanding_the_smoke_profile(self):
        base = yaml.safe_load((ROOT / ".buildkite/pipeline-package.yml").read_text())
        self.assertEqual(base["env"]["ADX_WITH_AFS"], "${ADX_WITH_AFS:-1}")
        steps = {step["key"]: step for step in base["steps"]}
        self.assertEqual(steps["platform-e2e"]["env"]["ADX_E2E_PROFILE"], "l0")
        for step in steps.values():
            self.assertNotIn("ADX_E2E_TARGET_CASE", step.get("env", {}))
            self.assertNotIn("ADX_E2E_TARGET_CASES", step.get("env", {}))
        full = yaml.safe_load((ROOT / ".buildkite/pipeline-full.yml").read_text())
        self.assertEqual(full["env"]["ADX_WITH_AFS"], base["env"]["ADX_WITH_AFS"])
        full_steps = {step["key"]: step for step in full["steps"]}
        self.assertEqual(full_steps["platform-e2e"]["env"]["ADX_E2E_PROFILE"], "full")
        full_images = full_steps['platform-images']['plugins'][0]['kubernetes']['podSpec']['containers'][0]
        full_e2e = full_steps['platform-e2e']['plugins'][0]['kubernetes']['podSpec']['containers'][0]
        for name in ('OBS_ACCESS_KEY_ID', 'OBS_SECRET_ACCESS_KEY'):
            self.assertIn(name, {entry['name'] for entry in full_images['env']})
            self.assertNotIn(name, {entry['name'] for entry in full_e2e['env']})
        for name in ("sdk", "admin", "maintenance"):
            pipeline = yaml.safe_load((ROOT / f".buildkite/pipeline-{name}.yml").read_text())
            self.assertNotIn("ADX_WITH_AFS", pipeline.get("env", {}), name)

    def test_arm_execd_maps_optional_host_source_into_linux_container(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            shell_env = root / "shell-env"
            shell_env.write_text(
                'uname() { echo arm64; }\n'
                'git() { if [[ $1 == rev-parse ]]; then echo fixture-commit; fi; }\n'
                'docker() { if [[ $1 == run ]]; then printf "%s\\n" "$@" > "$DOCKER_ARGS"; fi; }\n'
            )
            image = root / "build/images/build-environment-arm64.json"
            image.parent.mkdir(parents=True)
            image.write_text('{"ci_image":"fixture@sha256:abc"}')
            source = root / "source with spaces"
            source.mkdir()
            arguments = root / "docker-args"
            env = {key: value for key, value in os.environ.items() if not key.startswith(("ADX_", "BUILDKITE_"))}
            env.update(BASH_ENV=str(shell_env), BUILDKITE_COMMIT="fixture-commit",
                       BUILDKITE_BUILD_ID="fixture-build", DOCKER_ARGS=str(arguments))
            for override in (None, source, root / "missing"):
                with self.subTest(override=override):
                    arguments.unlink(missing_ok=True)
                    child_env = dict(env)
                    if override is not None:
                        child_env["ADX_ENVD_SOURCE"] = str(override)
                    result = subprocess.run([BASH, str(ROOT / ".buildkite/build-arm-package.sh"), "build", "execd"],
                                            cwd=root, env=child_env, capture_output=True, text=True)
                    if override is not None and not override.exists():
                        self.assertNotEqual(result.returncode, 0)
                        self.assertFalse(arguments.exists())
                        continue
                    self.assertEqual(result.returncode, 0, result.stderr)
                    args = arguments.read_text().splitlines()
                    if override is None:
                        self.assertFalse(any("ADX_ENVD_SOURCE=" in arg for arg in args))
                    else:
                        self.assertIn(str(source.resolve()) + ":/mnt/adx-envd-source:ro", args)
                        self.assertIn("ADX_ENVD_SOURCE=/mnt/adx-envd-source", args)

    def test_product_pipelines_have_separate_configs_and_steps(self):
        package = (ROOT / ".buildkite/pipeline-package.yml").read_text()
        sdk = (ROOT / ".buildkite/pipeline-sdk.yml").read_text()
        admin = (ROOT / ".buildkite/pipeline-admin.yml").read_text()
        full = (ROOT / ".buildkite/pipeline-full.yml").read_text()

        self.assertIn("key: platform-build", package)
        for key in ("build-platform", "build-gateway", "build-execd", "build-afs", "source-gate"):
            self.assertIn(f"key: {key}", package)
        self.assertNotIn("key: afs-gate", package)
        steps = {step["key"]: step for step in yaml.safe_load(package)["steps"]}
        self.assertEqual(
            set(steps["platform-build"]["depends_on"]),
            {
                "build-platform",
                "build-gateway",
                "build-execd",
                "build-afs",
                "source-gate",
                "admin-package",
                "sdk-package",
            },
        )
        self.assertIn("key: platform-e2e", package)
        self.assertIn("key: sdk-package", package)

        self.assertIn("key: sdk-package", sdk)
        self.assertIn("key: sdk-pypi", sdk)
        self.assertIn("ADX_SDK_PYPI_UPLOAD", sdk)
        self.assertNotIn("key: platform-build", sdk)
        self.assertNotIn("key: platform-e2e", sdk)

        self.assertIn("key: admin-package", admin)
        self.assertIn("key: admin-pypi", admin)
        self.assertIn("ADX_ADMIN_PYPI_UPLOAD", admin)
        self.assertNotIn("key: sdk-package", admin)

        self.assertIn("key: platform-images", full)
        self.assertIn("key: platform-e2e", full)
        self.assertIn("ADX_E2E_PROFILE: full", full)
        self.assertNotIn("key: platform-build", full)
        self.assertNotIn("key: sdk-package", full)

    def test_admin_package_uses_sdk_runner_and_blocks_assembly(self):
        package = yaml.safe_load((ROOT / ".buildkite/pipeline-package.yml").read_text())
        steps = {step["key"]: step for step in package["steps"]}
        sdk = yaml.safe_load((ROOT / ".buildkite/pipeline-sdk.yml").read_text())
        python_image = sdk["steps"][0]["env"]["ADX_SDK_TEST_IMAGE"]
        admin = steps["admin-package"]
        self.assertEqual(admin["env"]["ADX_SDK_TEST_IMAGE"], python_image)
        self.assertIn("admin-package", steps["platform-build"]["depends_on"])
        self.assertIn(".buildkite/build-sdk.sh admin", admin["command"])
        self.assertNotIn("admin-gate", steps)
        self.assertNotIn("platform-obs", steps)
        self.assertEqual(steps["admin-pypi"]["depends_on"], "platform-e2e")
        self.assertNotIn("artifact download", (ROOT / ".buildkite/upload-obs.sh").read_text())
        self.assertIn("bash .buildkite/upload-obs.sh", (ROOT / ".buildkite/package-components.sh").read_text())
        self.assertIn("ADX_WITH_AFS", (ROOT / ".buildkite/select-pipeline.sh").read_text())
        self.assertIn("components+=(afs)", (ROOT / ".buildkite/package-components.sh").read_text())

    def test_default_entrypoint_dispatches_by_buildkite_pipeline_slug(self):
        pipeline = (ROOT / ".buildkite/pipeline.yml").read_text()
        selector = (ROOT / ".buildkite/select-pipeline.sh").read_text()
        self.assertIn(".buildkite/select-pipeline.sh", pipeline)
        self.assertIn("agent-dx-python-sdk", selector)
        self.assertIn("pipeline-sdk.yml", selector)
        self.assertIn("agent-dx-full-test", selector)
        self.assertIn("pipeline-full.yml", selector)
        self.assertIn("agent-dx-admin", selector)
        self.assertTrue((ROOT / ".buildkite/pipeline-admin.yml").exists())
        self.assertIn("pipeline-package.yml", selector)

    def test_admin_publish_is_explicit_and_verifies_the_index(self):
        pipeline = (ROOT / ".buildkite/pipeline-package.yml").read_text()
        publisher = (ROOT / ".buildkite/publish-admin-pypi.sh").read_text()
        self.assertIn('build.env("ADX_ADMIN_PYPI_UPLOAD") == "1"', pipeline)
        self.assertIn("build.tag != null", pipeline)
        self.assertIn('require_repository_release_tag "${BUILDKITE_TAG:-}"', publisher)
        self.assertIn("TWINE_PASSWORD", publisher)
        self.assertIn("build/python/verify_index.py", publisher)
        self.assertNotIn("--skip-existing", publisher)

    def test_sdk_publish_is_explicit_and_verifies_the_index(self):
        pipeline = (ROOT / ".buildkite/pipeline-sdk.yml").read_text()
        publisher = (ROOT / ".buildkite/publish-sdk-pypi.sh").read_text()
        self.assertIn('build.env("ADX_SDK_PYPI_UPLOAD") == "1"', pipeline)
        self.assertIn("build.tag != null", pipeline)
        self.assertIn('require_repository_release_tag "${BUILDKITE_TAG:-}"', publisher)
        self.assertIn("TWINE_PASSWORD", publisher)
        self.assertIn("build/python/verify_index.py", publisher)
        self.assertNotIn("--skip-existing", publisher)

    def test_full_image_build_requires_explicit_base_and_sdk_builds(self):
        script = (ROOT / ".buildkite/package-e2e.sh").read_text()
        self.assertIn("ADX_BASE_PACKAGE_BUILD_ID", script)
        self.assertIn("ADX_SDK_BUILD_ID", script)
        self.assertIn("out/buildkite/build-manifest.json", script)
        self.assertIn("out/buildkite/backend.tar.gz", script)
        self.assertIn("--sdk-wheel", script)
        self.assertIn("--sdk-candidate", script)
        self.assertIn("ADX_E2E_ARTIFACT_COMMIT:-$BUILDKITE_COMMIT", script)
        self.assertIn("ADX_E2E_RUNSC_URL", script)
        self.assertIn("ADX_E2E_RUNSC_IMAGE", script)
        self.assertIn("build/e2e/runsc_image.py", script)
        self.assertIn("sha512sum --check", script)

    def test_full_defaults_to_obs_and_downloads_the_base_product_commit(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / '.buildkite').mkdir()
            tools = root / 'tools'
            tools.mkdir()
            (root / '.buildkite/obs-python.sh').write_text('export OBS_PYTHON="$OBS_PROBE"\n')
            git = tools / 'git'
            git.write_text('#!/bin/sh\n[ "$1" = rev-parse ] && echo "$BUILDKITE_COMMIT"\nexit 0\n')
            git.chmod(0o755)
            probe = tools / 'obs-probe'
            probe.write_text(
                '#!/bin/sh\nprintf "%s\\n" "$BUILDKITE_BUILD_ID" "$BUILDKITE_COMMIT" "$@" '
                '> "$OBS_CALL"\nexit 31\n'
            )
            probe.chmod(0o755)
            environment = {key: value for key, value in os.environ.items()
                           if not key.startswith(('ADX_', 'BUILDKITE_'))}
            environment.update(
                PATH=str(tools) + os.pathsep + os.environ['PATH'], OBS_PROBE=str(probe),
                OBS_CALL=str(root / 'obs-call'), ADX_E2E_IMAGE_REPOSITORY='fixture.invalid/adx',
                ADX_BASE_PACKAGE_BUILD_ID='base-build', ADX_SDK_BUILD_ID='sdk-build',
                BUILDKITE_COMMIT='b' * 40, ADX_E2E_ARTIFACT_COMMIT='a' * 40,
            )
            result = subprocess.run([BASH, str(ROOT / '.buildkite/package-e2e.sh')], cwd=root,
                                    env=environment, capture_output=True, text=True)
            self.assertEqual(result.returncode, 31, result.stderr)
            self.assertEqual((root / 'obs-call').read_text().splitlines(), [
                'base-build', 'a' * 40, 'build/release/ci_transfer.py', 'download', 'release', 'out/buildkite',
            ])

    def test_e2e_handoff_forwards_afs_mode_and_preserves_verifier_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            tools = root / "tools"
            tools.mkdir()
            scripts = {
                "git": '#!/bin/sh\n[ "$1" = rev-parse ] && echo fixture-commit\nexit 0\n',
                "buildkite-agent": (
                    "#!/bin/sh\nmkdir -p out/buildkite/package/sdk\ntouch "
                    "out/buildkite/package/sdk/adx_environment-fixture.whl\n"
                ),
                "sha256sum": "#!/bin/sh\nexit 0\n",
                "tar": "#!/bin/sh\nexit 0\n",
                "python3": '#!/bin/sh\nif [ "$2" = verify-build ]; then echo "$*"; exit 31; fi\n',
            }
            for name, script in scripts.items():
                path = tools / name
                path.write_text(script)
                path.chmod(0o755)
            env = {key: value for key, value in os.environ.items() if not key.startswith(("ADX_", "BUILDKITE_"))}
            env.update(
                PATH=str(tools) + os.pathsep + env["PATH"],
                ADX_E2E_IMAGE_REPOSITORY="fixture.invalid/adx",
                ADX_BASE_PACKAGE_BUILD_ID="fixture-base",
                ADX_BASE_ARTIFACT_TRANSPORT="buildkite",
                ADX_SDK_BUILD_ID="fixture-sdk",
                BUILDKITE_COMMIT="fixture-commit",
            )
            for mode in (None, "0", "1", "invalid"):
                with self.subTest(mode=mode):
                    child_env = dict(env)
                    if mode is not None:
                        child_env["ADX_WITH_AFS"] = mode
                    result = subprocess.run(
                        [BASH, str(ROOT / ".buildkite/package-e2e.sh")],
                        cwd=root,
                        env=child_env,
                        capture_output=True,
                        text=True,
                    )
                    if mode == "invalid":
                        self.assertEqual(result.returncode, 2)
                        self.assertIn("ADX_WITH_AFS must be 0 or 1", result.stderr)
                    else:
                        # Stop at the real handoff boundary: do not start Docker after failure.
                        self.assertEqual(result.returncode, 31, result.stderr)
                        self.assertIn("component.py verify-build", result.stdout)
                        self.assertEqual("--with-afs" in result.stdout, mode == "1")

    def test_e2e_bundle_records_independent_sdk_candidate(self):
        spec = importlib.util.spec_from_file_location("e2e_prepare", ROOT / "build/e2e/prepare.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            wheel = root / "adx_environment-0.1.0-py3-none-any.whl"
            wheel.write_bytes(b"wheel")
            candidate = root / "sdk-candidate.json"
            candidate.write_text(
                '{"schema_version":1,"commit":"'
                + "a" * 40
                + '","version":"0.1.0","files":{"adx_environment-0.1.0-py3-none-any.whl":"'
                + module.sha(wheel)
                + '"}}'
            )
            value = module.verify_sdk(wheel, candidate, "a" * 40)
            self.assertEqual(value["version"], "0.1.0")
            wheel.write_bytes(b"changed")
            with self.assertRaisesRegex(ValueError, "SDK artifact"):
                module.verify_sdk(wheel, candidate, "a" * 40)

    def test_optional_runsc_binary_must_match_release_architecture(self):
        spec = importlib.util.spec_from_file_location("e2e_prepare", ROOT / "build/e2e/prepare.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        with tempfile.TemporaryDirectory() as directory:
            runsc = Path(directory) / "runsc"
            elf = bytearray(64)
            elf[:6] = b"\x7fELF\x02\x01"
            elf[18:20] = (62).to_bytes(2, "little")
            runsc.write_bytes(elf)
            runsc.chmod(0o755)
            self.assertEqual(module.verify_runsc(runsc, "x86_64-unknown-linux-gnu"), module.sha(runsc))
            with self.assertRaisesRegex(ValueError, "architecture"):
                module.verify_runsc(runsc, "aarch64-unknown-linux-gnu")
            runsc.write_bytes(b"not-an-ELF")
            with self.assertRaisesRegex(ValueError, "ELF"):
                module.verify_runsc(runsc, "x86_64-unknown-linux-gnu")


if __name__ == "__main__":
    unittest.main()
