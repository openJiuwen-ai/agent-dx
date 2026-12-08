# ADX plugins

Optional extensions live here, with their own build instructions and deployment
prerequisites. Each plugin documents its actual caller and responsibilities.
Dependencies from external repositories remain under `third_party/`.

| Plugin | Caller | Purpose |
|---|---|---|
| [ascend-oci-adapter](ascend-oci-adapter/README.md) | sandboxd | Ascend device discovery and OCI device, mount and environment candidates through MindCluster |

The Ascend plugin is built and packaged separately from the ADX core release.
See its README for the pinned dependencies, native build/check/release commands,
sandboxd configuration and hardware validation limits.
