"""Inline access storage and HTTP rejection contracts."""

import unittest
from pathlib import Path

import yaml


class InlineAccessTests(unittest.TestCase):
    def test_inline_headers_document_plain_configuration_and_rejection_statuses(self):
        root = Path(__file__).resolve().parents[3]
        control = yaml.safe_load((root / 'platform/api/openapi/environment.yaml').read_text())
        headers = control['components']['schemas']['EgressRule']['properties']['setRequestHeaders']
        self.assertIn('non-secret', headers['description'])
        self.assertIn('plain configuration', headers['description'])
        api = root / 'gateway/apiserver/docs/environment-lifecycle-api.md'
        section = api.read_text().split('At request time the Egress', 1)[1].split('## ', 1)[0]
        self.assertIn('non-secret', section)
        self.assertNotIn('encrypted at rest', section)
        for code in (400, 403, 408, 451, 501, 502):
            self.assertIn(f'`{code}', section)
