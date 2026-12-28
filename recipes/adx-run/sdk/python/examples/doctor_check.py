"""Preflight check before sending traffic.

doctor() is read-only: it validates locally, checks the template, the Golden
state and the adapter/transport fit — and never triggers activation
(resolve is the activation path, so doctor never resolves).

    ADX_SERVER_ADDRESS=... ADX_TOKEN=... python examples/doctor_check.py
"""

from __future__ import annotations

import asyncio
import logging
import sys
from pathlib import Path

sys.path.insert(1, str(Path(__file__).resolve().parents[1] / "src"))

from adx_run import AdxRun, ConnectionConfig, RunConfig, TemplateRef  # noqa: E402


async def main() -> None:
    logging.basicConfig(level=logging.INFO)
    adx = AdxRun(ConnectionConfig.from_env())
    config = RunConfig(template=TemplateRef.version("assistant", "1"))
    report = await adx.doctor(config, binding_id="demo")
    await adx.close()
    logging.info("overall: %s", report.status)
    for check in report.checks:
        logging.info("  [%8s] %s: %s", check.status, check.name, check.detail)


if __name__ == "__main__":
    asyncio.run(main())
