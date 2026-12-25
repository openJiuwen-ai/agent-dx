import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

spec = importlib.util.spec_from_file_location('telemetry_trace', Path(__file__).parents[1] / 'telemetry.py')
telemetry = importlib.util.module_from_spec(spec)
spec.loader.exec_module(telemetry)


class TraceCollectionTests(unittest.TestCase):
    def test_embedded_ingress_uses_api_process_log_service(self):
        self.assertEqual(
            telemetry.required_log_services('node1'),
            {'node1', 'coordinator', 'api', 'redis'},
        )
        self.assertNotIn('ingress', telemetry.required_log_services('node1'))

    def test_ids_without_parent_relationship_do_not_prove_queue_propagation(self):
        rows = [
            {
                'traceId': 'a',
                'spanId': '1',
                'parentSpanId': '0',
                'name': 'node.create_environment',
                'service': 'adxlet',
            },
            {'traceId': 'a', 'spanId': '2', 'parentSpanId': '1', 'name': 'environment.queue', 'service': 'adxlet'},
            {
                'traceId': 'a',
                'spanId': '3',
                'parentSpanId': 'missing',
                'name': 'environment.execute',
                'service': 'adxlet',
            },
        ]
        with self.assertRaises(AssertionError):
            telemetry.check_trace_links(rows)

    def test_real_parent_chain_passes(self):
        rows = [
            {
                'traceId': 'a',
                'spanId': '1',
                'parentSpanId': '0',
                'name': 'node.create_environment',
                'service': 'adxlet',
            },
            {'traceId': 'a', 'spanId': '2', 'parentSpanId': '1', 'name': 'environment.queue', 'service': 'adxlet'},
            {'traceId': 'a', 'spanId': '3', 'parentSpanId': '2', 'name': 'environment.execute', 'service': 'adxlet'},
        ]
        self.assertEqual(telemetry.check_trace_links(rows), 1)

    def test_matching_parent_id_from_another_trace_is_rejected(self):
        rows = [
            {'traceId': 'b', 'spanId': '2', 'parentSpanId': '0', 'name': 'environment.queue'},
            {'traceId': 'a', 'spanId': '3', 'parentSpanId': '2', 'name': 'environment.execute'},
        ]
        with self.assertRaises(AssertionError):
            telemetry.check_trace_links(rows)

    def test_authority_reconcile_execution_parent_is_rejected(self):
        rows = [
            {'traceId': 'create', 'spanId': 'q', 'name': 'environment.queue'},
            {'traceId': 'create', 'spanId': 'e', 'parentSpanId': 'q', 'name': 'environment.execute'},
            {'traceId': 'recovery', 'spanId': 'r', 'name': 'environment.authority_reconcile'},
            {'traceId': 'recovery', 'spanId': 'e', 'parentSpanId': 'r', 'name': 'environment.execute'},
        ]
        with self.assertRaises(AssertionError):
            telemetry.check_trace_links(rows)

    def test_recovery_trace_cannot_substitute_for_a_queue_execution(self):
        rows = [
            {'traceId': 'recovery', 'spanId': 'r', 'name': 'environment.authority_reconcile'},
            {'traceId': 'recovery', 'spanId': 'e', 'parentSpanId': 'r', 'name': 'environment.execute'},
        ]
        with self.assertRaises(AssertionError):
            telemetry.check_trace_links(rows)

    def test_recovery_parent_from_another_trace_is_rejected(self):
        rows = [
            {'traceId': 'create', 'spanId': 'q', 'name': 'environment.queue'},
            {'traceId': 'create', 'spanId': 'e', 'parentSpanId': 'q', 'name': 'environment.execute'},
            {'traceId': 'other', 'spanId': 'r', 'name': 'environment.authority_reconcile'},
            {'traceId': 'recovery', 'spanId': 'e', 'parentSpanId': 'r', 'name': 'environment.execute'},
        ]
        with self.assertRaises(AssertionError):
            telemetry.check_trace_links(rows)


class MultiNodeTraceValidationTests(unittest.TestCase):
    @staticmethod
    def otlp_batch(rows):
        by_service = {}
        for row in rows:
            row = dict(row)
            service = row.pop('service', 'adxlet')
            by_service.setdefault(service, []).append(row)
        return {
            'resourceSpans': [
                {
                    'resource': {
                        'attributes': [
                            {'key': 'service.name', 'value': {'stringValue': service}}
                        ]
                    },
                    'scopeSpans': [{'spans': spans}],
                }
                for service, spans in by_service.items()
            ]
        }

    def validate_rows(self, node, rows):
        with tempfile.TemporaryDirectory() as directory:
            old_d, old_e = telemetry.D, telemetry.E
            telemetry.D = telemetry.E = Path(directory)
            try:
                (telemetry.D / 'collected-traces.jsonl').write_text(
                    json.dumps(self.otlp_batch(rows)) + '\n'
                )
                telemetry.validate_traces(node)
            finally:
                telemetry.D, telemetry.E = old_d, old_e

    @staticmethod
    def valid_rows():
        return [
            {'traceId': 'user', 'spanId': 'q', 'parentSpanId': '0', 'name': 'environment.queue'},
            {
                'traceId': 'user',
                'spanId': 'e',
                'parentSpanId': 'q',
                'name': 'environment.execute',
            },
            {
                'traceId': 'user',
                'spanId': 'x',
                'parentSpanId': '1',
                'name': 'POST /invoke',
                'service': 'adx-execd',
                'attributes': [{'key': 'http.route', 'value': {'stringValue': '/invoke'}}],
            },
        ]

    def test_validate_traces_rejects_leaked_authority_root_on_any_node(self):
        rows = self.valid_rows() + [
            {
                'traceId': 'leak',
                'spanId': 'r',
                'parentSpanId': '0',
                'name': 'environment.authority_reconcile',
            }
        ]
        with self.assertRaisesRegex(
            AssertionError, 'authority reconciliation spans must not be exported'
        ):
            self.validate_rows('node2', rows)

    def test_validate_traces_rejects_authority_execution_child_on_any_node(self):
        rows = self.valid_rows() + [
            {
                'traceId': 'leak',
                'spanId': 'r',
                'parentSpanId': '0',
                'name': 'environment.authority_reconcile',
            },
            {
                'traceId': 'leak',
                'spanId': 'e',
                'parentSpanId': 'r',
                'name': 'environment.execute',
            },
        ]
        with self.assertRaises(AssertionError):
            self.validate_rows('node2', rows)


class HttpTraceContractTests(unittest.TestCase):
    def test_execd_named_http_span_with_parent_proves_context(self):
        rows = [
            {
                'service': 'adx-execd',
                'name': 'POST /invoke',
                'parentSpanId': 'a',
                'attributes': [{'key': 'http.route', 'value': {'stringValue': '/invoke'}}],
            }
        ]
        self.assertTrue(telemetry.has_execd_http_context(rows))

    def test_other_service_or_root_http_span_does_not_prove_execd_context(self):
        for service, parent in [('adx-apiserver', 'a'), ('adx-execd', '0000000000000000')]:
            rows = [
                {
                    'service': service,
                    'name': 'POST /invoke',
                    'parentSpanId': parent,
                    'attributes': [{'key': 'http.route', 'value': {'stringValue': '/invoke'}}],
                }
            ]
            self.assertFalse(telemetry.has_execd_http_context(rows))

    def test_create_trace_requires_two_linked_http_spans_and_all_stages(self):
        rows = [
            {
                'traceId': 't', 'spanId': '1',
                'name': 'POST /api/environment/v1/environments', 'service': 'adx-apiserver',
            },
            {
                'traceId': 't',
                'spanId': '2',
                'parentSpanId': '1',
                'name': 'POST /api/environment/v1/environments',
                'service': 'adx-apiserver',
            },
        ]
        rows += [
            {'traceId': 't', 'spanId': str(i + 3), 'name': name}
            for (i, name) in enumerate(
                [
                    'coordinator.create_environment',
                    'node.create_environment',
                    'environment.queue',
                    'environment.execute',
                    'coordinator.commit_environment',
                ]
            )
        ]
        self.assertEqual(telemetry.complete_create_trace_ids(rows), ['t'])
        rows[1]['parentSpanId'] = 'missing'
        self.assertEqual(telemetry.complete_create_trace_ids(rows), [])
        rows[1]['parentSpanId'] = '1'
        rows.pop()
        self.assertEqual(telemetry.complete_create_trace_ids(rows), [])
