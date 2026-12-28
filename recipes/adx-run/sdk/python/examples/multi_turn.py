"""Multi-turn conversation: start_runtime, invoke twice, stream events.

The binding identity is pinned on the first response and echoed on every
later request; the server-side state under that id is what carries the
conversation between turns.

    ADX_SERVER_ADDRESS=... ADX_TOKEN=... python examples/multi_turn.py
"""

from __future__ import annotations

import asyncio
import logging
import sys
from pathlib import Path

sys.path.insert(1, str(Path(__file__).resolve().parents[1] / "src"))

from adx_run import AdxRun, BindingOptions, ConnectionConfig, RunConfig, TemplateRef  # noqa: E402


async def main() -> None:
    logging.basicConfig(level=logging.INFO)
    adx = AdxRun(ConnectionConfig.from_env())
    config = RunConfig(
        template=TemplateRef.version("assistant", "1"),
        binding=BindingOptions(binding_id="demo", parameters={"workspace": "w-user"}),
    )
    runtime = await adx.start_runtime(config)
    async with runtime:
        first = await runtime.invoke({"q": "检查仓库"})
        logging.info("turn 1: %s, binding=%s", first.status, first.ids.binding_id)
        second = await runtime.invoke({"q": "再 review 最新补丁"})
        logging.info("turn 2: %s, binding=%s", second.status, second.ids.binding_id)
        async for event in runtime.stream({"q": "总结"}):
            logging.info("event: %s", event.kind)
    await adx.close()


if __name__ == "__main__":
    asyncio.run(main())
