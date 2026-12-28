"""One-shot invocation: publish a template, run, read the result.

Run against a real adx-run-ingress:

    ADX_SERVER_ADDRESS=https://gateway.example:8443 \
    ADX_TOKEN=<tenant-key> \
    python examples/run_once.py
"""

from __future__ import annotations

import asyncio
import logging
import os
import sys
from pathlib import Path

sys.path.insert(1, str(Path(__file__).resolve().parents[1] / "src"))

from adx_run import (  # noqa: E402
    AdxRun,
    BindingOptions,
    ConnectionConfig,
    Resources,
    RunConfig,
    Service,
    TemplateDraft,
)


async def main() -> None:
    logging.basicConfig(level=logging.INFO)
    adx = AdxRun(ConnectionConfig.from_env())
    draft = TemplateDraft(
        name="assistant",
        image=os.environ.get("ADX_EXAMPLE_IMAGE", "registry.example/assistant:v1"),
        isolation_runtime="runc",
        resources=Resources(cpu_millis=500, memory_mib=256),
        env={"APP_MODE": "production"},
        service=(Service(protocol="http", port=18092),),
    )
    config = RunConfig(template=draft, binding=BindingOptions())
    result = await adx.run(config, input_value={"q": "hello"}, parameters={"workspace": "w-user"})
    await adx.close()
    logging.info("status:  %s", result.status)
    logging.info("binding: %s", result.ids.binding_id)
    logging.info("trace:   %s", result.ids.trace_id)
    logging.info("output:  %r", result.output)


if __name__ == "__main__":
    asyncio.run(main())
