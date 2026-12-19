"""Validation rule table tests, mirroring adx-agent-core check by check."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(1, str(Path(__file__).resolve().parents[1] / "src"))

from adx_run.models import (  # noqa: E402
    AliasConfig,
    CreateOptions,
    EgressRule,
    EgressRules,
    ExecProbe,
    Healthcheck,
    HttpGetProbe,
    LifecyclePolicy,
    Mount,
    PausePolicy,
    PortRange,
    ReadinessProbe,
    Resources,
    Service,
    TcpSocketProbe,
    TemplateDraft,
    TemplateNetwork,
    TemplateRef,
    VersionWeight,
    VolumeSpec,
    Scope,
)
from adx_run.validation import (  # noqa: E402
    render_template_string,
    validate_absolute_path,
    validate_alias_name,
    validate_binding_against_template,
    validate_identifier,
    validate_parameters,
    validate_relative_path,
    validate_version_number,
    validate_env,
    validate_resources,
    validate_services,
)
from adx_run.errors import PlanValidationError  # noqa: E402


def assert_fails(testcase, message, func, *args, **kwargs):
    with testcase.assertRaises(PlanValidationError, msg=message):
        func(*args, **kwargs)


class IdentifierTests(unittest.TestCase):
    def test_valid(self):
        for value in ("a", "助手", "x" * 512, "  padded  "):
            with self.subTest(value=value[:16]):
                validate_identifier(value, "field")

    def test_invalid(self):
        cases = [
            ("", "empty"),
            ("   ", "whitespace only"),
            ("x" * 513, "over 512 bytes"),
            ("助" * 171, "over 512 bytes when encoded"),
            ("a\nb", "control character"),
            ("a\tb", "tab"),
        ]
        for value, message in cases:
            with self.subTest(message=message):
                assert_fails(self, message, validate_identifier, value, "field")

    def test_non_string_rejected(self):
        assert_fails(self, "not a string", validate_identifier, 42, "field")


class VersionNumberTests(unittest.TestCase):
    def test_valid(self):
        for value in ("1", "18446744073709551615"):
            with self.subTest(value=value):
                validate_version_number(value)

    def test_invalid(self):
        for value in ("0", "01", "1.5", "", "+1", "-1", "1e3", "١٢", "18446744073709551616", None):
            with self.subTest(value=value):
                assert_fails(self, f"version {value!r}", validate_version_number, value)


class AliasNameTests(unittest.TestCase):
    def test_valid(self):
        for value in ("production", "v2", "助手", "canary-1"):
            with self.subTest(value=value):
                validate_alias_name(value)

    def test_invalid(self):
        for value in ("123", "0", "007", ""):
            with self.subTest(value=value):
                assert_fails(self, f"alias {value!r}", validate_alias_name, value)


class TemplateRefTests(unittest.TestCase):
    def test_parse_prefers_version_for_ascii_digits(self):
        self.assertEqual(TemplateRef.parse("t", "42").kind, "version")
        self.assertEqual(TemplateRef.parse("t", "prod").kind, "alias")
        self.assertEqual(TemplateRef.parse("t", "").kind, "alias")
        self.assertEqual(TemplateRef.parse("t", "١٢").kind, "alias")  # non-ASCII digits are an alias

    def test_reference_name_is_validated(self):
        assert_fails(self, "bad template name", TemplateRef.version("", "1").validate)
        TemplateRef.version("t", "1").validate()  # good name and version pass

    def test_validate_rejects_bad_references(self):
        assert_fails(self, "leading zero", TemplateRef.version("t", "01").validate)
        assert_fails(self, "pure numeric alias", TemplateRef.alias("t", "123").validate)


class ResourcesTests(unittest.TestCase):
    def test_invalid(self):

        cases = [
            (Resources(0, 1024), "cpu zero"),
            (Resources(1000, 0), "memory zero"),
            (Resources(1000, 1024, cpu_limit_millis=500), "cpu limit below request"),
            (Resources(1000, 1024, memory_limit_mib=512), "memory limit below request"),
            (Resources(1000, 1024, memory_limit_mib=1 << 44), "memory limit overflows u64 bytes"),
        ]
        for resources, message in cases:
            with self.subTest(message=message):
                assert_fails(self, message, validate_resources, resources)

    def test_valid_limits(self):

        validate_resources(Resources(500, 1024, cpu_limit_millis=2000, memory_limit_mib=4096))
        validate_resources(Resources(1, 1, memory_limit_mib=(1 << 44) - 1))


class TemplateStringRenderingTests(unittest.TestCase):
    def test_plain_values_pass_through(self):
        self.assertEqual(render_template_string("abc"), "abc")

    def test_placeholder_without_parameters_renders_marker(self):
        self.assertEqual(render_template_string("a${name}b"), "aparameterb")

    def test_placeholder_with_parameters(self):
        self.assertEqual(render_template_string("a${name}b", {"name": "v"}), "avb")

    def test_no_recursive_expansion(self):
        self.assertEqual(render_template_string("${a}", {"a": "${b}"}), "${b}")

    def test_invalid_placeholders(self):
        for value in ("${}", "${bad-name}", "${a b}", "unterminated ${", "}${"):
            with self.subTest(value=value):
                assert_fails(self, value, render_template_string, value)

    def test_missing_parameter(self):
        assert_fails(self, "missing", render_template_string, "${missing}", {})


class ParameterTests(unittest.TestCase):
    def test_valid(self):
        validate_parameters({})
        validate_parameters({"workspace": "w-user"})
        validate_parameters({f"p_{index:02d}": "v" for index in range(64)})

    def test_invalid(self):
        cases = [
            ({f"p_{index:03d}": "v" for index in range(65)}, "too many entries"),
            ({"k" * 65: "v"}, "name too long"),
            ({"a-b": "v"}, "invalid name character"),
            ({"k": "x" * 8193}, "value too long"),
            ({"k": "v\0"}, "NUL in value"),
        ]
        for parameters, message in cases:
            with self.subTest(message=message):
                assert_fails(self, message, validate_parameters, parameters)


class PathRuleTests(unittest.TestCase):
    def test_relative_paths(self):
        validate_relative_path("a")
        validate_relative_path("a/b/c")
        for value in ("", "/a", "a//b", "a/../b", "a/./b", "a\\b", "a${x}b", "a\x00b"):
            with self.subTest(value=value):
                assert_fails(self, value, validate_relative_path, value)

    def test_absolute_paths(self):
        validate_absolute_path("/a")
        validate_absolute_path("/a/b")
        for value in ("a", "//a", "/a/../b"):
            with self.subTest(value=value):
                assert_fails(self, value, validate_absolute_path, value)


class EnvironmentTests(unittest.TestCase):
    def test_valid_env(self):

        validate_env({"A": "x", "API_BASE": "${model_api_base}"})

    def test_invalid_env(self):

        cases = [
            ({"": "x"}, "empty key"),
            ({"A=B": "x"}, "equals in key"),
            ({"A": "x\0"}, "NUL in value"),
            ({"ADX_ENVIRONMENT_ID": "x"}, "reserved platform name"),
            ({"EXECD_HTTP_TOKEN": "x"}, "reserved execd name"),
            ({"GOLDEN_PHASE": "x"}, "golden phase reserved"),
            ({"A": "${bad-name}"}, "invalid placeholder"),
        ]
        for env, message in cases:
            with self.subTest(message=message):
                assert_fails(self, message, validate_env, env)


class ServiceTests(unittest.TestCase):
    def test_valid(self):

        validate_services((Service("http", 8080), Service("ws", 8081)))

    def test_invalid(self):

        assert_fails(self, "zero port", validate_services, (Service("http", 0),))
        assert_fails(
            self,
            "duplicate pair",
            validate_services,
            (Service("http", 8080), Service("http", 8080)),
        )


class CreateOptionsTests(unittest.TestCase):
    def test_valid(self):
        CreateOptions(uid=10001, gid=10001, mode="0700").validate()
        CreateOptions(uid=0, gid=0, mode="0000").validate()

    def test_invalid(self):
        cases = [
            CreateOptions(uid=4294967295, gid=1, mode="0777"),
            CreateOptions(uid=1, gid=4294967295, mode="0777"),
            CreateOptions(uid=1, gid=1, mode="0780"),
            CreateOptions(uid=1, gid=1, mode="777"),
            CreateOptions(uid=1, gid=1, mode="00777"),
        ]
        for options in cases:
            with self.subTest(mode=options.mode):
                assert_fails(self, "create options", options.validate)


class MountTests(unittest.TestCase):
    def test_valid_bind_mount(self):
        Mount(target="/home/agentos", host_path="/mnt/users/static").validate()
        Mount(target="/home/agentos", host_path="/mnt/users/${workspace}").validate()
        Mount(
            target="/workspace",
            host_path="/mnt/users/${workspace}",
            options=("rw",),
            create_if_missing=True,
            create_options=CreateOptions(uid=10001, gid=10001, mode="0700"),
        ).validate()

    def test_valid_volume_mount(self):
        Mount(target="/workspace", volume_id="workspace-${workspace}", options=("rw",)).validate()
        Mount(target="/workspace", volume_id="vol-1", volume_uid="uid-1").validate()

    def test_invalid_mounts(self):
        cases = [
            (Mount(target="/w", host_path="${workspace}/x"), "no fixed absolute root"),
            (Mount(target="/w", host_path="/${workspace}"), "root collapses to empty"),
            (Mount(target="relative", host_path="/mnt/a"), "relative target"),
            (Mount(target="/a${b}", host_path="/mnt/a"), "placeholder in target"),
            (Mount(target="/w", host_path="/mnt/a", options=("ro", "rw")), "ro and rw"),
            (Mount(target="/w", host_path="/mnt/a", options=("ro", "ro")), "duplicate option"),
            (Mount(target="/w", host_path="/mnt/a", options=("sync",)), "unsupported option"),
            (
                Mount(target="/w", host_path="/mnt/a", create_options=CreateOptions(1, 1, "0777")),
                "create_options without create_if_missing",
            ),
            (Mount(target="/w", host_path="/mnt/a", volume_id="v"), "volume with inline source"),
            (Mount(target="/w", volume_id="v", create_if_missing=True), "volume with create_if_missing"),
            (Mount(target="/w", host_path="/mnt/a", volume_uid="u"), "volume_uid without volume_id"),
            (Mount(target="/w", host_path="x" * 4097), "host path too long"),
        ]
        for mount, message in cases:
            with self.subTest(message=message):
                assert_fails(self, message, mount.validate)


class VolumeTests(unittest.TestCase):
    def test_valid(self):
        VolumeSpec(id="workspace-${workspace}", storage_domain="sfs", path="workspaces/a/${workspace}").validate()
        VolumeSpec(id="vol.1_2-3", storage_domain="sfs", path="a", access_mode="exclusive").validate()

    def test_invalid(self):
        cases = [
            (VolumeSpec(id="", storage_domain="sfs", path="a"), "empty id"),
            (VolumeSpec(id=".", storage_domain="sfs", path="a"), "dot id"),
            (VolumeSpec(id="..", storage_domain="sfs", path="a"), "dotdot id"),
            (VolumeSpec(id="a b", storage_domain="sfs", path="a"), "space in id"),
            (VolumeSpec(id="a/b", storage_domain="sfs", path="a"), "slash in id"),
            (VolumeSpec(id="a", storage_domain="${x", path="p"), "unterminated placeholder in storage domain"),
            (VolumeSpec(id="a", storage_domain="sfs", path="/abs"), "absolute path"),
            (
                VolumeSpec(id="a", storage_domain="sfs", path="p", create_options=CreateOptions(1, 1, "0777")),
                "create_options without create_if_missing",
            ),
        ]
        for volume, message in cases:
            with self.subTest(message=message):
                assert_fails(self, message, volume.validate)


class LifecycleTests(unittest.TestCase):
    def test_default_is_valid_and_is_default(self):
        policy = LifecyclePolicy()
        policy.validate()
        self.assertTrue(policy.is_default())

    def test_valid_policies(self):
        LifecyclePolicy(idle_timeout_seconds=600, idle_action="pause").validate()
        LifecyclePolicy(
            idle_timeout_seconds=600,
            idle_action="pause",
            pause=PausePolicy(retention_kind="forever", timeout_seconds=300, storage="shared"),
        ).validate()
        LifecyclePolicy(
            idle_timeout_seconds=600,
            idle_action="pause",
            pause=PausePolicy(retention_ttl_seconds=86400),
        ).validate()

    def test_invalid_policies(self):
        cases = [
            (LifecyclePolicy(idle_action="pause"), "pause without timeout"),
            (LifecyclePolicy(idle_timeout_seconds=1 << 63), "over i64 range"),
            (
                LifecyclePolicy(idle_timeout_seconds=60, idle_action="pause", pause=PausePolicy(timeout_seconds=0)),
                "pause timeout zero",
            ),
            (
                LifecyclePolicy(idle_timeout_seconds=60, idle_action="pause", pause=PausePolicy(timeout_seconds=3601)),
                "pause timeout too large",
            ),
            (
                LifecyclePolicy(
                    idle_timeout_seconds=60, idle_action="pause", pause=PausePolicy(retention_ttl_seconds=0)
                ),
                "zero TTL",
            ),
        ]
        for policy, message in cases:
            with self.subTest(message=message):
                assert_fails(self, message, policy.validate)


class ProbeTests(unittest.TestCase):
    def test_valid_probes(self):
        ReadinessProbe(http_get=HttpGetProbe(port=8080)).validate()
        ReadinessProbe(tcp_socket=TcpSocketProbe(port=22)).validate()
        ReadinessProbe(exec=ExecProbe(command=("sh", "-c", "check"))).validate()
        Healthcheck(probe=ReadinessProbe(http_get=HttpGetProbe(port=8080))).validate()

    def test_invalid_probes(self):
        cases = [
            (ReadinessProbe(), "no action"),
            (ReadinessProbe(http_get=HttpGetProbe(port=80), tcp_socket=TcpSocketProbe(port=22)), "two actions"),
            (ReadinessProbe(http_get=HttpGetProbe(port=80), period_seconds=0), "zero period"),
            (ReadinessProbe(http_get=HttpGetProbe(port=80), timeout_seconds=3601), "timeout too large"),
            (ReadinessProbe(http_get=HttpGetProbe(port=80), initial_delay_seconds=86401), "delay too large"),
            (ReadinessProbe(http_get=HttpGetProbe(port=0)), "zero http port"),
            (ReadinessProbe(http_get=HttpGetProbe(port=80, path="no-slash")), "origin-form path"),
            (ReadinessProbe(http_get=HttpGetProbe(port=80, path="//x")), "double slash path"),
            (ReadinessProbe(http_get=HttpGetProbe(port=80, path="/x y")), "space in path"),
            (ReadinessProbe(http_get=HttpGetProbe(port=80, path=f"/x{'y' * 2048}")), "path too long"),
            (ReadinessProbe(tcp_socket=TcpSocketProbe(port=0)), "zero tcp port"),
            (ReadinessProbe(exec=ExecProbe(command=())), "empty argv"),
            (ReadinessProbe(exec=ExecProbe(command=("",))), "empty first argv"),
            (ReadinessProbe(exec=ExecProbe(command=("a\0",))), "NUL in argv"),
            (ReadinessProbe(exec=ExecProbe(command=("x" * 16385,))), "argv too long"),
            (
                Healthcheck(probe=ReadinessProbe(tcp_socket=TcpSocketProbe(port=22)), failure_threshold=0),
                "zero threshold",
            ),
        ]
        for probe, message in cases:
            with self.subTest(message=message):
                assert_fails(self, message, probe.validate)


class NetworkTests(unittest.TestCase):
    def test_valid_network(self):
        TemplateNetwork(egress=EgressRules(allow=(EgressRule(cidr="10.0.0.0/8", protocol="tcp"),))).validate()
        TemplateNetwork(
            egress=EgressRules(
                allow=(EgressRule(cidr="0.0.0.0/0", protocol="tcp", ports=PortRange(first=443, last=443)),),
                deny=(EgressRule(cidr="192.168.0.0/16", protocol="any"),),
            )
        ).validate()

    def test_rule_count_limit(self):
        rule = EgressRule(cidr="10.0.0.0/8", protocol="any")
        TemplateNetwork(egress=EgressRules(allow=tuple([rule] * 128))).validate()
        oversized = TemplateNetwork(egress=EgressRules(allow=tuple([rule] * 129)))
        assert_fails(self, "too many rules", oversized.validate)

    def test_invalid_rules(self):
        cases = [
            (EgressRule(cidr="300.0.0.0/8", protocol="any"), "bad cidr"),
            (EgressRule(cidr="not-a-cidr", protocol="any"), "bad cidr text"),
            (EgressRule(cidr="10.0.0.0/8", protocol="icmp", ports=PortRange(1, 2)), "ports on icmp"),
            (EgressRule(cidr="10.0.0.0/8", protocol="tcp", ports=PortRange(0, 2)), "zero port"),
            (EgressRule(cidr="10.0.0.0/8", protocol="tcp", ports=PortRange(9, 2)), "reversed range"),
        ]
        for rule, message in cases:
            with self.subTest(message=message):
                network = TemplateNetwork(egress=EgressRules(allow=(rule,)))
                assert_fails(self, message, network.validate)


class AliasConfigTests(unittest.TestCase):
    def test_valid(self):
        AliasConfig(seed="s1", versions=(VersionWeight("1", 1),)).validate()
        AliasConfig(
            seed="s1", versions=(VersionWeight("1", 0), VersionWeight("2", 0), VersionWeight("3", 1))
        ).validate()

    def test_invalid(self):
        cases = [
            (AliasConfig(seed="", versions=(VersionWeight("1", 1),)), "empty seed"),
            (AliasConfig(seed="s", versions=()), "empty versions"),
            (AliasConfig(seed="s", versions=(VersionWeight("0", 1),)), "zero version"),
            (AliasConfig(seed="s", versions=(VersionWeight("1", 1), VersionWeight("1", 1))), "duplicate version"),
            (AliasConfig(seed="s", versions=(VersionWeight("1", -1),)), "negative weight"),
            (AliasConfig(seed="s", versions=(VersionWeight("1", 0), VersionWeight("2", 0))), "zero total weight"),
        ]
        for config, message in cases:
            with self.subTest(message=message):
                assert_fails(self, message, config.validate)


class TemplateDraftTests(unittest.TestCase):
    def test_valid_draft(self):
        draft = TemplateDraft(
            name="assistant",
            image="registry.example/assistant:v1",
            isolation_runtime="runc",
            resources=Resources(cpu_millis=1000, memory_mib=1024),
            env={"APP_MODE": "production", "API_BASE": "${model_api_base}"},
            service=(Service("ws", 8080),),
        )
        draft.validate()

    def test_golden_draft_digest_reference_rules(self):
        # A tag reference is valid for Golden: the server resolves the digest.
        TemplateDraft(
            name="a",
            image="registry.example/g:v1",
            isolation_runtime="runc",
            resources=Resources(1000, 1024),
            auto_prepare_snapshot=True,
        ).validate()
        # Malformed digest references fail: empty name or a non-digest tail.
        cases = [
            "@sha256:" + "0" * 64,
            "registry.example/g@sha256:" + "z" * 64,
            "registry.example/g@notadigest",
        ]
        for image in cases:
            with self.subTest(image=image):
                draft = TemplateDraft(
                    name="a",
                    image=image,
                    isolation_runtime="runc",
                    resources=Resources(1000, 1024),
                    auto_prepare_snapshot=True,
                )
                assert_fails(self, "golden digest", draft.validate)

    def test_golden_draft_with_digest_is_valid(self):
        digest = "sha256:" + "a" * 64
        TemplateDraft(
            name="a",
            image=f"registry.example/g@{digest}",
            isolation_runtime="runc",
            resources=Resources(1000, 1024),
            auto_prepare_snapshot=True,
        ).validate()

    def test_from_json_rejects_unknown_fields(self):
        data = {
            "name": "a",
            "image": "i",
            "isolation_runtime": "runc",
            "resources": {"cpu_millis": 1, "memory_mib": 1},
            "unexpected": True,
        }
        assert_fails(self, "unknown field", TemplateDraft.from_json, data)

    def test_json_round_trip_matches_expected_body(self):
        data = {
            "name": "assistant",
            "image": "registry.example/assistant:v1",
            "isolation_runtime": "runc",
            "env": {"APP_MODE": "production"},
            "resources": {"cpu_millis": 500, "memory_mib": 256},
            "service": [{"protocol": "http", "port": 18092}],
            "mounts": [
                {
                    "type": "bind",
                    "host_path": "/mnt/users/${workspace}",
                    "target": "/home/agentos",
                    "options": ["rw"],
                }
            ],
        }
        draft = TemplateDraft.from_json(data)
        draft.validate()
        emitted = draft.to_json()
        self.assertEqual(emitted["env"], {"APP_MODE": "production"})
        self.assertEqual(emitted["service"], data["service"])
        self.assertEqual(emitted["mounts"], data["mounts"])
        self.assertNotIn("volumes", emitted)
        self.assertNotIn("lifecycle", emitted)
        self.assertNotIn("auto_prepare_snapshot", emitted)
        self.assertNotIn("prefer_golden_snapshot_source", emitted)
        # A full round trip preserves the fields the server knows about.
        self.assertEqual(TemplateDraft.from_json(emitted), draft)

    def test_prefer_golden_false_is_emitted(self):
        draft = TemplateDraft(
            name="a",
            image="i",
            isolation_runtime="runc",
            resources=Resources(1, 1),
            prefer_golden_snapshot_source=False,
        )
        self.assertFalse(draft.to_json()["prefer_golden_snapshot_source"])


class CrossRenderTests(unittest.TestCase):
    def setUp(self):
        self.draft = TemplateDraft(
            name="assistant",
            image="registry.example/assistant:v1",
            isolation_runtime="runc",
            resources=Resources(1000, 1024),
            env={"API_BASE": "${model_api_base}"},
            mounts=(Mount(target="/home/agentos", host_path="/mnt/users/${workspace}"),),
            volumes=(
                VolumeSpec(id="workspace-${workspace}", storage_domain="sfs", path="workspaces/${workspace}"),
            ),
        )

    def test_complete_parameters_pass(self):
        validate_binding_against_template(
            self.draft, {"model_api_base": "https://model.example/v1", "workspace": "w-user"}
        )

    def test_missing_parameter_fails(self):
        assert_fails(
            self,
            "missing workspace",
            validate_binding_against_template,
            self.draft,
            {"model_api_base": "https://model.example/v1"},
        )

    def test_absolute_mount_parameter_fails(self):
        assert_fails(
            self,
            "absolute workspace",
            validate_binding_against_template,
            self.draft,
            {"model_api_base": "x", "workspace": "/abs"},
        )

    def test_traversal_mount_parameter_fails(self):
        assert_fails(
            self,
            "traversal workspace",
            validate_binding_against_template,
            self.draft,
            {"model_api_base": "x", "workspace": "../escape"},
        )


class ScopeTests(unittest.TestCase):
    def test_scope_validate(self):

        Scope("tenant", "tpl", TemplateRef.version("t", "1"), "b1").validate()
        bad = Scope("tenant", "tpl", TemplateRef.version("t", "01"), "b1")
        assert_fails(self, "bad version", bad.validate)


if __name__ == "__main__":
    unittest.main()
