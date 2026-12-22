"""Network addresses shared by the ADX E2E node fixtures."""

EGRESS_PORT = 19004


def sandboxd_gateway_range(node):
    """Return the bridge gateway and prefix for one isolated test node."""
    if node not in ("node1", "node2"):
        raise ValueError(f"unknown E2E node: {node}")
    third_octet = 16 if node == "node1" else 32
    return f"10.231.{third_octet}.1/20"


def sandboxd_network(node, egress_enabled):
    """Keep ordinary fixtures on iptables. Access fixtures use bpfnat by default."""
    backend = "bpfnat" if egress_enabled else "iptables"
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


def configure_egress(node_config, relay_env, collector):
    """Place the listener settings on the process that hosts Relay."""
    endpoint = f"0.0.0.0:{EGRESS_PORT}"
    if node_config["proxy_mode"] == "standalone":
        node_config["egress"] = {}
        relay_env["ADX_EGRESS_ENDPOINT"] = endpoint
        relay_env["ADX_EGRESS_INTERNAL_ENDPOINTS"] = collector
    else:
        node_config["egress"] = {"endpoint": endpoint, "internal_endpoints": [collector]}
