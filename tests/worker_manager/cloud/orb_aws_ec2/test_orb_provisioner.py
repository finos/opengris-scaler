import asyncio
import unittest
from typing import Any, Optional
from unittest.mock import AsyncMock, MagicMock, patch

from scaler.worker_manager.cloud.orb_aws_ec2.worker_manager import ORBWorkerProvisioner


def _make_provisioner() -> tuple[ORBWorkerProvisioner, MagicMock]:
    sdk = MagicMock()
    sdk.create_template = AsyncMock()
    sdk.validate_template = AsyncMock()
    sdk.delete_template = AsyncMock()
    sdk.create_request = AsyncMock(return_value={"created_request_id": "req-1"})
    sdk.get_request_status = AsyncMock()
    sdk.cancel_request = AsyncMock(return_value={"request_id": "req-1", "status": "cancelled"})
    provisioner = ORBWorkerProvisioner(
        max_instances=-1,
        sdk=sdk,
        template_kwargs={"image_id": "ami-1"},
        user_data_for_unit=lambda unit_id: f"user data of {unit_id}",
        workers_per_instance=16,
        startup_timeout_seconds=1800,
    )
    return provisioner, sdk


def _status_payload(status: Optional[str], machine_ids: Optional[list[str]] = None) -> dict[str, Any]:
    ids: list[str] = machine_ids if machine_ids is not None else []
    return {"requests": [{"status": status, "machine_ids": ids}]}


class TestORBWorkerProvisioner(unittest.IsolatedAsyncioTestCase):
    async def test_create_unit_launches_one_instance_from_a_template_of_its_own(self) -> None:
        provisioner, sdk = _make_provisioner()
        sdk.get_request_status.return_value = _status_payload("complete", ["i-1"])

        with patch("asyncio.sleep", new_callable=AsyncMock):
            self.assertEqual(await provisioner.create_unit("unit-1"), ("opengris-orb-unit-1", "i-1"))
        self.assertEqual(sdk.create_template.call_args.kwargs["user_data"], "user data of unit-1")
        sdk.create_request.assert_awaited_once_with(template_id="opengris-orb-unit-1", count=1)
        sdk.cancel_request.assert_not_called()
        sdk.delete_template.assert_not_called()
        self.assertEqual(provisioner.task_concurrency_per_unit(), 16)
        self.assertEqual(provisioner.startup_timeout_seconds(), 1800)

    async def test_terminal_failure_statuses_cancel_request_immediately(self) -> None:
        for terminal_status in ("failed", "cancelled", "partial", "timeout", "PARTIAL"):
            with self.subTest(status=terminal_status):
                provisioner, sdk = _make_provisioner()
                sdk.get_request_status.return_value = _status_payload(
                    terminal_status, ["i-leaked"] if terminal_status == "partial" else None
                )
                with patch(
                    "scaler.worker_manager.cloud.orb_aws_ec2.worker_manager.asyncio.sleep", new_callable=AsyncMock
                ) as mock_sleep:
                    with self.assertRaises(RuntimeError):
                        await provisioner.create_unit("unit-1")

                self.assertEqual(mock_sleep.await_count, 1)
                sdk.cancel_request.assert_awaited_once_with(request_id="req-1")
                sdk.delete_template.assert_awaited_once_with(template_id="opengris-orb-unit-1")

    async def test_polling_timeout_cancels_request_and_deletes_template(self) -> None:
        provisioner, sdk = _make_provisioner()
        sdk.get_request_status.return_value = _status_payload("in_progress")
        with (
            patch("scaler.worker_manager.cloud.orb_aws_ec2.worker_manager.ORB_AWS_EC2_MAX_POLLING_ATTEMPTS", 2),
            patch("scaler.worker_manager.cloud.orb_aws_ec2.worker_manager.asyncio.sleep", new_callable=AsyncMock),
        ):
            with self.assertRaises(TimeoutError):
                await provisioner.create_unit("unit-1")

        sdk.cancel_request.assert_awaited_once_with(request_id="req-1")
        sdk.delete_template.assert_awaited_once_with(template_id="opengris-orb-unit-1")

    async def test_sdk_status_exception_cancels_request_and_deletes_template(self) -> None:
        provisioner, sdk = _make_provisioner()
        sdk.get_request_status.side_effect = RuntimeError("poll transport error")
        with patch("scaler.worker_manager.cloud.orb_aws_ec2.worker_manager.asyncio.sleep", new_callable=AsyncMock):
            with self.assertRaisesRegex(RuntimeError, "poll transport error"):
                await provisioner.create_unit("unit-1")

        sdk.cancel_request.assert_awaited_once_with(request_id="req-1")
        sdk.delete_template.assert_awaited_once_with(template_id="opengris-orb-unit-1")

    async def test_cancelled_task_cancels_orb_request_before_deleting_template(self) -> None:
        provisioner, sdk = _make_provisioner()
        order: list[str] = []
        entered_poll = asyncio.Event()

        async def block_in_poll(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
            entered_poll.set()
            await asyncio.Future()
            return {}

        async def record_cancel(request_id: str) -> dict[str, Any]:
            order.append(f"cancel:{request_id}")
            return {"error": "Request cancelled", "request_id": request_id}

        async def record_delete(template_id: str) -> None:
            order.append(f"delete:{template_id}")

        sdk.get_request_status.side_effect = block_in_poll
        sdk.cancel_request.side_effect = record_cancel
        sdk.delete_template.side_effect = record_delete

        with patch("scaler.worker_manager.cloud.orb_aws_ec2.worker_manager.asyncio.sleep", new_callable=AsyncMock):
            task = asyncio.create_task(provisioner.create_unit("unit-1"))
            await entered_poll.wait()
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

        self.assertEqual(order, ["cancel:req-1", "delete:opengris-orb-unit-1"])

    async def test_missing_request_id_deletes_template_without_cancelling_request(self) -> None:
        bad_responses: tuple[Optional[dict[str, Any]], ...] = ({}, None, {"created_request_id": ""})
        for bad_response in bad_responses:
            with self.subTest(response=bad_response):
                provisioner, sdk = _make_provisioner()
                sdk.create_request.return_value = bad_response
                with self.assertRaises(RuntimeError):
                    await provisioner.create_unit("unit-1")

                sdk.cancel_request.assert_not_called()
                sdk.delete_template.assert_awaited_once_with(template_id="opengris-orb-unit-1")

    async def test_cancel_exception_is_logged_and_preserves_original_failure(self) -> None:
        provisioner, sdk = _make_provisioner()
        sdk.get_request_status.return_value = _status_payload("failed")
        sdk.cancel_request.side_effect = RuntimeError("cancel transport error")

        with (
            patch("scaler.worker_manager.cloud.orb_aws_ec2.worker_manager.asyncio.sleep", new_callable=AsyncMock),
            self.assertLogs("scaler.worker_manager.cloud.orb_aws_ec2.worker_manager", level="ERROR") as captured_logs,
        ):
            with self.assertRaisesRegex(RuntimeError, "reached terminal status 'failed'"):
                await provisioner.create_unit("unit-1")

        self.assertTrue(any("req-1" in msg and "cancel transport error" in msg for msg in captured_logs.output))
        sdk.delete_template.assert_awaited_once_with(template_id="opengris-orb-unit-1")

    async def test_logs_error_when_cancel_reports_failed_return(self) -> None:
        failure_payloads: tuple[dict[str, Any], ...] = (
            {
                "request_id": "req-1",
                "status": "cancelled",
                "return_status": "failed",
                "return_message": "Return failed: EC2 error",
            },
            {
                "request_id": "req-1",
                "status": "cancelled",
                "requests": [
                    {
                        "request_id": "req-1",
                        "status": "cancelled",
                        "return_status": "failed",
                        "return_message": "Return failed: EC2 error",
                    }
                ],
            },
            {"request_id": "req-1", "error": "Request failed: backend error"},
        )
        for cancel_payload in failure_payloads:
            with self.subTest(payload=cancel_payload):
                provisioner, sdk = _make_provisioner()
                sdk.get_request_status.return_value = _status_payload("failed")
                sdk.cancel_request.return_value = cancel_payload

                with (
                    patch(
                        "scaler.worker_manager.cloud.orb_aws_ec2.worker_manager.asyncio.sleep", new_callable=AsyncMock
                    ),
                    self.assertLogs(
                        "scaler.worker_manager.cloud.orb_aws_ec2.worker_manager", level="ERROR"
                    ) as captured_logs,
                ):
                    with self.assertRaises(RuntimeError):
                        await provisioner.create_unit("unit-1")

                self.assertTrue(any("req-1" in msg for msg in captured_logs.output))

    async def test_normal_scheduler_cancel_and_degenerate_poll_payloads(self) -> None:
        provisioner, sdk = _make_provisioner()
        poll_responses: list[Optional[dict[str, Any]]] = [
            None,
            {"requests": []},
            {"requests": ["not-a-dict"]},
            _status_payload(None),
            _status_payload("failed"),
        ]
        sdk.get_request_status.side_effect = poll_responses
        sdk.cancel_request.return_value = {"error": "Request cancelled", "request_id": "req-1"}

        with (
            patch("scaler.worker_manager.cloud.orb_aws_ec2.worker_manager.asyncio.sleep", new_callable=AsyncMock),
            self.assertNoLogs("scaler.worker_manager.cloud.orb_aws_ec2.worker_manager", level="ERROR"),
        ):
            with self.assertRaises(RuntimeError):
                await provisioner.create_unit("unit-1")

        sdk.cancel_request.assert_awaited_once_with(request_id="req-1")
        sdk.delete_template.assert_awaited_once_with(template_id="opengris-orb-unit-1")
