import time
import unittest
from unittest.mock import MagicMock, patch

from scaler.worker.agent.timeout_manager import VanillaTimeoutManager

DEATH_TIMEOUT_SECONDS = 60
WALL_CLOCK_JUMP_SECONDS = 3600


class TestVanillaTimeoutManager(unittest.IsolatedAsyncioTestCase):
    """The death timeout counts the time that passed since the last peer message, whatever the wall clock does."""

    async def test_a_wall_clock_jump_does_not_time_out(self) -> None:
        on_timeout = MagicMock()
        timeout_manager = VanillaTimeoutManager(DEATH_TIMEOUT_SECONDS, on_timeout)

        with patch("time.time", return_value=time.time() + WALL_CLOCK_JUMP_SECONDS):
            await timeout_manager.routine()

        on_timeout.assert_not_called()

    async def test_a_silent_peer_times_out_once(self) -> None:
        on_timeout = MagicMock()
        timeout_manager = VanillaTimeoutManager(DEATH_TIMEOUT_SECONDS, on_timeout)

        with patch("time.monotonic", return_value=time.monotonic() + DEATH_TIMEOUT_SECONDS):
            await timeout_manager.routine()
            await timeout_manager.routine()

        on_timeout.assert_called_once_with()


if __name__ == "__main__":
    unittest.main()
