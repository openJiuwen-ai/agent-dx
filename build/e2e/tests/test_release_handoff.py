import importlib.util
import json
import os
import py_compile
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path


def _executable(name, environment=None, cwd=None):
    """Resolve an external command using the child's execution environment."""
    directory = os.getcwd() if cwd is None else os.path.abspath(cwd)
    search_path = os.pathsep.join(
        os.path.abspath(os.path.join(directory, entry)) for entry in os.get_exec_path(environment)
    )
    executable = shutil.which(name, path=search_path)
    if executable is None:
        raise FileNotFoundError(f"required executable not found: {name}")
    return os.path.abspath(executable)


ROOT = Path(__file__).resolve().parents[3]
spec = importlib.util.spec_from_file_location('handoff_package', ROOT / 'build/release/package.py')
package = importlib.util.module_from_spec(spec)
spec.loader.exec_module(package)


class ReleaseArchiveTests(unittest.TestCase):
    def test_all_e2e_python_sources_compile(self):
        sources = sorted((ROOT / 'build/e2e').rglob('*.py'))
        self.assertTrue(sources)
        with tempfile.TemporaryDirectory() as temp:
            for index, source in enumerate(sources):
                py_compile.compile(
                    str(source),
                    cfile=str(Path(temp) / f'{index}.pyc'),
                    doraise=True,
                )

    def test_artifact_roundtrip_preserves_manifest_nested_files_and_modes(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            bins = root / 'bins'
            bins.mkdir()
            for name in (*package.BINARIES, 'adx-execd', 'adx-init', 'adx-bootstrap.img', 'adx-runtime-rootfs.img'):
                path = bins / name
                path.write_bytes(b'fixture binary')
                path.chmod(0o755)
            target = 'x86_64-unknown-linux-gnu'
            base = json.loads((ROOT / 'third_party/runtime-rootfs/source.json').read_text())['artifacts'][target]
            (bins / 'adx-runtime-rootfs.json').write_text(json.dumps({
                'target': target, 'base_sha256': base['sha256'], 'manifest_digest': base['manifest_digest'],
                'layout': 'split-v1',
                'rootfs_sha256': package.sha(bins / 'adx-runtime-rootfs.img'),
            }))
            redis = root / 'redis-server'
            redis.write_text('#!/bin/sh\necho "Redis server v=7.2.5 fixture"\n')
            redis.chmod(0o755)
            redis_cli = root / 'redis-cli'
            redis_cli.write_text('#!/bin/sh\necho "redis-cli 7.2.5"\n')
            redis_cli.chmod(0o755)
            wheel = root / 'adx_environment-0.1.0-py3-none-any.whl'
            wheel.write_bytes(b'fixture wheel')
            built = root / 'built'
            package.assemble(
                bins, redis, redis_cli, wheel, built,
                package.BuildIdentity('a' * 40, False, 'x86_64-unknown-linux-gnu', 'release')
            )
            archive = root / 'adx-release.tar.gz'
            subprocess.run([_executable('tar'), '-czf', archive, '-C', built, '.'], check=True)
            # A fresh job receives only a normal non-executable archive file.
            downloaded = root / 'downloaded.tar.gz'
            shutil.copyfile(archive, downloaded)
            downloaded.chmod(0o644)
            restored = root / 'restored'
            restored.mkdir()
            subprocess.run([_executable('tar'), '-xzf', downloaded, '-C', restored], check=True)
            self.assertEqual(package.verify(restored), package.verify(built))
            self.assertTrue((restored / 'manifest.json').is_file())
            self.assertEqual(
                (restored / 'runtime/adx-runtime-rootfs.json').read_bytes(),
                (built / 'runtime/adx-runtime-rootfs.json').read_bytes(),
            )
            self.assertTrue((restored / 'LICENSE').is_file())
            self.assertTrue((restored / 'install.sh').stat().st_mode & 0o111)
            self.assertTrue((restored / 'bin/adx-coordinator').stat().st_mode & 0o111)
            self.assertTrue((restored / 'bin/redis-cli').stat().st_mode & 0o111)
            self.assertTrue((restored / 'etc/examples/deployment.yaml').is_file())
            self.assertTrue((restored / 'third_party/sandboxd/source.json').is_file())
            sandboxd_source = json.loads((restored / 'third_party/sandboxd/source.json').read_text())
            self.assertEqual(sandboxd_source, json.loads((ROOT / 'third_party/sandboxd/source.json').read_text()))

    def test_python_bytecode_does_not_dirty_build_sources(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            shutil.copyfile(ROOT / '.gitignore', root / '.gitignore')
            source = root / 'build/e2e/fixture.py'
            source.parent.mkdir(parents=True)
            source.write_text('value = 1\n')
            subprocess.run([_executable('git'), 'init', '-q', temp], check=True)
            subprocess.run([_executable('git'), '-C', temp, 'add', '.gitignore', 'build/e2e/fixture.py'], check=True)
            bytecode = Path(py_compile.compile(str(source), doraise=True))
            self.assertTrue(bytecode.is_file())
            untracked = subprocess.check_output(
                [_executable('git'), '-C', temp, 'ls-files', '--others', '--exclude-standard'], text=True
            )
            self.assertEqual(untracked, '')
