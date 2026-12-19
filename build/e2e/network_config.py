"""Network addresses shared by the ADX E2E node fixtures."""

import ipaddress


def sandboxd_gateway_range(node):
    """Return the bridge gateway and prefix for one isolated test node."""
    if node not in ("node1", "node2"):
        raise ValueError(f"unknown E2E node: {node}")
    third_octet = 16 if node == "node1" else 32
    return f"10.231.{third_octet}.1/20"


def sandbox_cidr(node):
    """Return the range sandboxd assigns the sandbox addresses of one node from.

    It is the network of the bridge gateway range: the node's Egress data
    plane redirects every TCP connection from it.
    """
    return str(ipaddress.ip_interface(sandboxd_gateway_range(node)).network)
