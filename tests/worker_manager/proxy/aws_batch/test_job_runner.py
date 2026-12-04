import unittest
from unittest.mock import patch

from scaler.worker_manager.proxy.aws_batch.remote import job_runner


class TestJobRunner(unittest.TestCase):
    def test_refuses_to_run_a_task_whose_result_has_nowhere_to_go(self) -> None:
        with (
            patch("sys.argv", ["job_runner.py", "--payload", "unused"]),
            patch.object(job_runner, "setup_logging"),
            patch.object(job_runner, "get_payload") as get_payload,
            self.assertRaisesRegex(ValueError, "--s3_bucket is required"),
        ):
            job_runner.main()

        get_payload.assert_not_called()
