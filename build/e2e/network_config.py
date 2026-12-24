"""Network addresses shared by the ADX E2E node fixtures."""

import json

EGRESS_PORT = 19004
DATA_PLANE_ENV = {
    "lease_tick_seconds": "ADX_EGRESS_LEASE_TICK_SECONDS",
    "head_read_timeout_seconds": "ADX_EGRESS_HEAD_READ_TIMEOUT_SECONDS",
    "control_socket": "ADX_EGRESS_CONTROL_SOCKET",
}


def sandboxd_gateway_range(node):
    """Return the bridge gateway and prefix for one isolated test node."""
    if node not in ("node1", "node2"):
        raise ValueError(f"unknown E2E node: {node}")
    third_octet = 16 if node == "node1" else 32
    return f"10.231.{third_octet}.1/20"


def sandboxd_network(node, egress_enabled):
    """Use the iptables backend for ordinary and access fixtures alike."""
    backend = "iptables"
    settings = [
        f'ip_range = "{sandboxd_gateway_range(node)}"',
        f'nat_backend = "{backend}"',
        "enable_local_dnat = true",
        "enable_network_acl = true",
    ]
    if egress_enabled:
        settings.append(f"selective_egress_port = {EGRESS_PORT}")
        bridge = sandboxd_gateway_range(node).split("/")[0]
        settings.append(f'trusted_local_endpoints = ["{bridge}:19003"]')
    return "\n".join(settings)


def configure_egress(node_config, relay_env, collector, data_plane=None):
    """Place the listener settings on the process that hosts Relay."""
    endpoint = f"0.0.0.0:{EGRESS_PORT}"
    data_plane = {} if data_plane is None else dict(data_plane)
    unknown = sorted(set(data_plane) - set(DATA_PLANE_ENV))
    if unknown:
        raise ValueError(f"unsupported egress data-plane keys: {', '.join(unknown)}")
    if node_config["proxy_mode"] == "standalone":
        node_config["egress"] = {}
        relay_env["ADX_EGRESS_ENDPOINT"] = endpoint
        relay_env["ADX_EGRESS_INTERNAL_ENDPOINTS"] = collector
        for key, value in data_plane.items():
            relay_env[DATA_PLANE_ENV[key]] = value if isinstance(value, str) else json.dumps(value)
    else:
        node_config["egress"] = {"endpoint": endpoint, "internal_endpoints": [collector], **data_plane}
