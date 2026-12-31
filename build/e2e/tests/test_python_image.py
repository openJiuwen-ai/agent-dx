import json
import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

from packaging.requirements import Requirement
from packaging.utils import canonicalize_name
from packaging.version import Version

try:
    import tomllib
except ModuleNotFoundError:
    import tomli as tomllib

ROOT = Path(__file__).resolve().parents[3]


class PythonImageTests(unittest.TestCase):
    def test_wheelhouse_pins_satisfy_package_requirements(self):
        pins = {}
        for raw in (ROOT / 'build/images/python-requirements.txt').read_text().splitlines():
            line = raw.partition('#')[0].strip()
            if line:
                name, version = line.split('==')
                pins[canonicalize_name(name.strip())] = Version(version)

        for package in ('platform/sdk/environment/python', 'tools/admin'):
            metadata = tomllib.loads((ROOT / package / 'pyproject.toml').read_text())
            for dependency in metadata['build-system']['requires'] + metadata['project']['dependencies']:
                with self.subTest(package=package, dependency=dependency):
                    required = Requirement(dependency)
                    pin = pins.get(canonicalize_name(required.name))
                    self.assertIsNotNone(pin, 'Pin the dependency in build/images/python-requirements.txt')
                    self.assertIn(pin, required.specifier)

    def test_package_and_publish_jobs_share_verified_wheelhouse_digest(self):
        import yaml

        config = json.loads((ROOT / 'build/images/python-environment.json').read_text())
        image = config['ci_image']
        self.assertTrue(image.startswith(config['repository'] + '@sha256:'))
        for name in ('package', 'sdk', 'admin'):
            pipeline = yaml.safe_load((ROOT / f'.buildkite/pipeline-{name}.yml').read_text())
            for step in pipeline['steps']:
                if step.get('key') in ('sdk-package', 'admin-package'):
                    self.assertEqual(step['env']['ADX_SDK_TEST_IMAGE'], image)
                if step.get('key') in ('sdk-pypi', 'admin-pypi'):
                    containers = step['plugins'][0]['kubernetes']['podSpec']['containers']
                    self.assertEqual(containers[0]['image'], image)

    def test_offline_wheelhouse_is_selected_and_stale_recipe_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            wheels = Path(tmp)
            required = ROOT / 'build/images/python-requirements.txt'
            (wheels / 'requirements.txt').write_bytes(required.read_bytes())
            bash = shutil.which('bash')
            self.assertIsNotNone(bash)
            command = [
                str(Path(bash).resolve()), '-c',
                'source .buildkite/python-env.sh; test "$PIP_NO_INDEX" = 1; '
                'test "$PIP_FIND_LINKS" = "$ADX_PYTHON_WHEELHOUSE"',
            ]
            env = dict(os.environ, ADX_PYTHON_WHEELHOUSE=tmp)
            run = subprocess.run(command, cwd=ROOT, env=env, capture_output=True, text=True)
            self.assertEqual(run.returncode, 0, run.stderr)
            (wheels / 'requirements.txt').write_text('stale')
            run = subprocess.run(command, cwd=ROOT, env=env, capture_output=True, text=True)
            self.assertNotEqual(run.returncode, 0)
            self.assertIn('rebuild', run.stderr)

    def test_cache_path_and_index_variables_reach_python_container(self):
        script = (ROOT / '.buildkite/build-sdk.sh').read_text()
        self.assertIn('PIP_CACHE_DIR=/root/.cache/pip', script)
        self.assertIn('PIP_INDEX_URL', script)
        self.assertIn('PIP_EXTRA_INDEX_URL', script)
