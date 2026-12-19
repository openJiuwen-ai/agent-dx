"""Alias rollout: compare-and-set weight updates with revision protection.

The pattern: read the current revision, put the new weights with
``expected_revision``; on a concurrent change the SDK raises
``RevisionConflictError`` carrying the server's current revision, so the
caller rebases and retries. Bindings are distributed stably by weight, so
this loop is safe to repeat.

    ADX_SERVER_ADDRESS=... ADX_TOKEN=... python examples/alias_rollout.py
"""

from __future__ import annotations

import asyncio
import logging
import sys
from pathlib import Path

sys.path.insert(1, str(Path(__file__).resolve().parents[1] / "src"))

from adx_run import AdxRun, ConnectionConfig  # noqa: E402
from adx_run.errors import RevisionConflictError  # noqa: E402

TEMPLATE = "assistant"
ALIAS = "production"


async def set_weights(adx: AdxRun, versions: list[tuple[str, int]]) -> None:
    snapshot = await adx.aliases.get(TEMPLATE, ALIAS)
    expected = snapshot.revision
    seed = snapshot.seed or "seed-1"
    for _attempt in range(5):
        try:
            await adx.aliases.put(
                TEMPLATE,
                ALIAS,
                seed=seed,
                versions=versions,
                expected_revision=expected,
            )
            return
        except RevisionConflictError as conflict:
            expected = conflict.current_revision
            logging.info("conflict; rebased to revision %s", expected)
    raise RuntimeError("alias rollout did not converge")


async def main() -> None:
    logging.basicConfig(level=logging.INFO)
    adx = AdxRun(ConnectionConfig.from_env())
    await set_weights(adx, [("1", 9), ("2", 1)])  # canary: 10% on version 2
    snapshot = await adx.aliases.get(TEMPLATE, ALIAS)
    logging.info(
        "alias now: %s @ revision %s",
        [(entry.version, entry.weight) for entry in snapshot.versions],
        snapshot.revision,
    )
    async for binding in adx.bindings.iter_all(TEMPLATE, ALIAS):
        logging.info("  binding %s generation %s", binding["scope"]["binding_id"], binding["generation"])
    await adx.close()


if __name__ == "__main__":
    asyncio.run(main())
