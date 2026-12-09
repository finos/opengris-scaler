"""Subject process for ``tests/worker_manager/test_nesting.py``: a parent worker manager that runs in its own process.

``python -m tests.worker_manager.parent_subject <identity> <address>`` binds the address and prints ``bound``.
It then answers every child heartbeat with an echo and a request for one worker, and prints ``heartbeat`` for each.
A test can stop and kill this process, which a parent running inside the test process cannot do to itself.

This is not a test module itself, and is named so that test discovery skips it.
"""

import asyncio
import sys

from scaler.config.types.address import AddressConfig
from scaler.io.network_backends import get_network_backend_from_env
from scaler.protocol.capnp import BaseMessage, WorkerManagerCommand, WorkerManagerHeartbeat, WorkerManagerHeartbeatEcho

SUBJECT_MODULE = "tests.worker_manager.parent_subject"


async def _serve(identity: str, address: str) -> None:
    backend = get_network_backend_from_env(io_threads=1)

    async def on_receive(source: bytes, message: BaseMessage) -> None:
        if not isinstance(message, WorkerManagerHeartbeat):
            return

        print("heartbeat", flush=True)
        await binder.send(source, WorkerManagerHeartbeatEcho(), detached=True)
        request = WorkerManagerCommand.DesiredTaskConcurrencyRequest(taskConcurrency=1, capabilities=[])
        await binder.send(source, WorkerManagerCommand(setDesiredTaskConcurrencyRequests=[request]), detached=True)

    binder = backend.create_async_binder(identity=identity.encode(), callback=on_receive)
    await binder.bind(AddressConfig.from_string(address))
    print("bound", flush=True)
    while True:
        await binder.routine()


if __name__ == "__main__":
    asyncio.run(_serve(sys.argv[1], sys.argv[2]))
