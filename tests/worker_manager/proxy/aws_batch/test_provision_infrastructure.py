import itertools
import unittest
from unittest.mock import MagicMock, patch

from scaler.worker_manager.proxy.aws_batch.tools.provision_infrastructure import (
    COMPUTE_ENV_WAIT_TIMEOUT_SECONDS,
    AWSBatchInfrastructureProvisioner,
)


class TestWaitForComputeEnvironment(unittest.TestCase):
    def test_a_wall_clock_jump_does_not_end_the_wait(self) -> None:
        """The wait counts the time that passed, so a wall clock that jumps past the timeout does not cut it short."""
        provisioner = AWSBatchInfrastructureProvisioner.__new__(AWSBatchInfrastructureProvisioner)
        provisioner._batch = MagicMock()
        provisioner._batch.describe_compute_environments.return_value = {"computeEnvironments": [{"status": "VALID"}]}
        wall_clock = itertools.count(step=COMPUTE_ENV_WAIT_TIMEOUT_SECONDS)

        with patch("time.time", side_effect=lambda: float(next(wall_clock))):
            provisioner._wait_for_compute_environment("scaler-batch-env")

        provisioner._batch.describe_compute_environments.assert_called_once_with(
            computeEnvironments=["scaler-batch-env"]
        )


if __name__ == "__main__":
    unittest.main()
