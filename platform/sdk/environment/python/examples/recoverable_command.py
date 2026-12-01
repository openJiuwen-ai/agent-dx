"""Submit and recover a durable background command.

The caller owns persistence of environment_id and command_id. This example accepts
both values from the environment to make the recovery step explicit.
"""

import logging
import os
import sys
import uuid

from adx_environment import Environment

logging.basicConfig(level=logging.INFO, format="%(message)s", stream=sys.stdout)
logger = logging.getLogger(__name__)

environment_id = os.environ["ENVIRONMENT_ID"]
command_id = os.environ.get("COMMAND_ID", f"cmd-{uuid.uuid4()}")
environment = Environment.from_id(environment_id)

if os.environ.get("RECOVER", "0") == "1":
    command = environment.commands.get(command_id)
else:
    # Persist this pair in the caller's own database before submission. If the
    # response is lost, retrying the same request with this ID is idempotent.
    logger.info("persist before submit environment_id=%s command_id=%s", environment_id, command_id)
    command = environment.commands.run(
        "sleep 2; printf durable-result",
        background=True,
        command_id=command_id,
    )

# Transient status-read failures are retried within this wait's budget, using
# the same command ID. Exhaustion still raises; it never starts another command.
result = command.wait(timeout=30)
logger.info("%s", result.stdout)
