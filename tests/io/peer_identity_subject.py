"""Subject process for ``tests/io/test_ymq_async_connector.py``: a connector whose peer returns under a new identity.

``python -m tests.io.peer_identity_subject`` runs the scenario:

1. Connect to a binder and wait for its echo, so that the connector knows the binder's identity.
2. Stop the binder, send it more bytes than its socket buffers hold, and kill it: its death resets the link.
3. Start another binder, with another identity, at the same address.
4. Print the outcome of the pending receive, and exit 0 once it failed with ConnectorSocketClosedByRemoteEnd.

A watchdog thread ends the process with code 3 if it grows past MAX_MEMORY_GROWTH_BYTES.
The reconnect loop that this guards against grows that much within a second.

``python -m tests.io.peer_identity_subject binder <identity> <address>`` runs one of the two binders.

This is not a test module itself, and is named so that test discovery skips it.
"""

import asyncio
import os
import signal
import subprocess
import sys
import threading
import time
from typing import List

import psutil

from scaler.config.types.address import AddressConfig
from scaler.io import ymq
from scaler.io.mixins import ConnectorRemoteType
from scaler.io.ymq import IOContext
from scaler.io.ymq_async_binder import YMQAsyncBinder
from scaler.io.ymq_async_connector import YMQAsyncConnector
from scaler.protocol.capnp import BaseMessage, WorkerManagerHeartbeat

# Larger than a socket buffer, so the stopped binder dies with unread bytes.
UNREAD_MESSAGE_BYTES = 4 * 1024 * 1024
STOPPED_BINDER_DELAY_SECONDS = 0.5
# YMQ's own reconnect retries reach the second binder within their first 3 s of backoff.
RECEIVE_TIMEOUT_SECONDS = 30.0
MAX_MEMORY_GROWTH_BYTES = 512 * 1024 * 1024
WATCHDOG_INTERVAL_SECONDS = 0.05

SUBJECT_MODULE = "tests.io.peer_identity_subject"

EXIT_CLOSED_BY_REMOTE_END = 0
EXIT_OTHER_OUTCOME = 1
EXIT_MEMORY = 3

_binders: List[subprocess.Popen[str]] = []


async def _drop(*args: object) -> None:
    pass


async def _serve(identity: str, address: str) -> None:
    async def echo(source: bytes, message: BaseMessage) -> None:
        await binder.send(source, message, detached=False)

    binder = YMQAsyncBinder(IOContext(), identity=identity.encode(), callback=echo)
    await binder.bind(AddressConfig.from_string(address))
    print("bound", flush=True)
    while True:
        await binder.routine()


def _start_binder(identity: str, address: AddressConfig) -> subprocess.Popen[str]:
    binder = subprocess.Popen(
        [sys.executable, "-m", SUBJECT_MODULE, "binder", identity, repr(address)], stdout=subprocess.PIPE, text=True
    )
    _binders.append(binder)
    assert binder.stdout is not None
    assert binder.stdout.readline().strip() == "bound"
    return binder


def _kill_binders() -> None:
    for binder in _binders:
        if binder.poll() is None:
            binder.kill()


def _watch_memory() -> None:
    this_process = psutil.Process()
    memory_at_start = this_process.memory_info().rss
    while True:
        growth = this_process.memory_info().rss - memory_at_start
        if growth > MAX_MEMORY_GROWTH_BYTES:
            print(f"memory grew by {growth // 2**20} MiB", flush=True)
            _kill_binders()
            os._exit(EXIT_MEMORY)
        time.sleep(WATCHDOG_INTERVAL_SECONDS)


async def _ignore(message: BaseMessage) -> None:
    pass


async def _run_scenario() -> int:
    context = IOContext()
    probe = YMQAsyncBinder(context, identity=b"probe", callback=_drop)
    await probe.bind(AddressConfig.from_string("tcp://127.0.0.1:0"))
    assert probe.address is not None
    address = probe.address
    probe.destroy()

    first_binder = _start_binder("first-peer", address)
    connector = YMQAsyncConnector(context, identity=b"connector", callback=_ignore)
    await connector.connect(address, ConnectorRemoteType.Binder)
    # connect() returns once the OS accepts the link: the echo follows the binder's identity, so the connector has it
    await connector.send(WorkerManagerHeartbeat(workerManagerID=b"echo"), detached=False)
    await asyncio.wait_for(connector.receive(), RECEIVE_TIMEOUT_SECONDS)
    receive = asyncio.ensure_future(connector.routine())

    os.kill(first_binder.pid, signal.SIGSTOP)  # pyrefly: ignore[missing-attribute, unused-ignore]
    await connector.send(WorkerManagerHeartbeat(workerManagerID=b"x" * UNREAD_MESSAGE_BYTES), detached=True)
    await asyncio.sleep(STOPPED_BINDER_DELAY_SECONDS)
    os.kill(first_binder.pid, signal.SIGKILL)  # pyrefly: ignore[missing-attribute, unused-ignore]
    first_binder.wait()
    _start_binder("second-peer", address)

    try:
        await asyncio.wait_for(asyncio.shield(receive), RECEIVE_TIMEOUT_SECONDS)
    except asyncio.TimeoutError:
        print("the receive still waits", flush=True)
        return EXIT_OTHER_OUTCOME
    except ymq.YMQException as error:
        print(f"receive failed: {error.code.name}", flush=True)
        if error.code == ymq.ErrorCode.ConnectorSocketClosedByRemoteEnd:
            return EXIT_CLOSED_BY_REMOTE_END
        return EXIT_OTHER_OUTCOME

    print("the receive returned a message", flush=True)
    return EXIT_OTHER_OUTCOME


def _main() -> None:
    threading.Thread(target=_watch_memory, daemon=True).start()
    try:
        exit_code = asyncio.run(_run_scenario())
    finally:
        _kill_binders()
    # The connector's IO thread may still hold the event loop's callbacks: leave without the interpreter's teardown.
    os._exit(exit_code)


if __name__ == "__main__":
    if sys.argv[1:2] == ["binder"]:
        asyncio.run(_serve(sys.argv[2], sys.argv[3]))
    else:
        _main()
