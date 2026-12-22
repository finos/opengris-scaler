import asyncio
import contextlib

from scaler.io.mixins import AsyncConnector
from scaler.protocol.capnp import UnitHello


async def say_hello_until_admitted(
    connector_manager: AsyncConnector, admitted: asyncio.Event, hello_interval_seconds: int
) -> None:
    """Ask the manager to admit this unit, again every interval until it answers."""
    while not admitted.is_set():
        await connector_manager.send(UnitHello(), detached=True)
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(hello_interval_seconds):
                await admitted.wait()
