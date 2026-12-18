import unittest
from unittest.mock import mock_open, patch

from scaler.config.section.top import TopConfig

MONITOR_ADDRESS = "tcp://127.0.0.1:6380"


class TestTopConfig(unittest.TestCase):
    def test_the_timeout_is_a_number_of_seconds_in_a_config_file_too(self) -> None:
        """The [top] example of the docs, `timeout_seconds = 5`, means 5 seconds, as `--timeout-seconds 5` does."""
        config_file = f'[top]\nmonitor_address = "{MONITOR_ADDRESS}"\ntimeout_seconds = 5\n'.encode()
        with (
            patch("sys.argv", ["scaler_top", "--config", "top.toml"]),
            patch("builtins.open", mock_open(read_data=config_file)),
        ):
            self.assertEqual(TopConfig.parse("scaler_top", "top").timeout_seconds, 5)

        with patch("sys.argv", ["scaler_top", MONITOR_ADDRESS, "--timeout-seconds", "2.5"]):
            self.assertEqual(TopConfig.parse("scaler_top", "top").timeout_seconds, 2.5)


if __name__ == "__main__":
    unittest.main()
