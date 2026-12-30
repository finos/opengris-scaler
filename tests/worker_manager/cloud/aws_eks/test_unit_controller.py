import asyncio
import time
import unittest
from typing import Optional

from typing_extensions import override

from scaler.config.constants import (
    NO_LIMIT,
    WORKER_MANAGER_EKS_LOST_POD_GRACE_SECONDS,
    WORKER_MANAGER_EKS_READ_MAX_AGE_SECONDS,
    WORKER_MANAGER_EKS_SILENT_UNIT_SECONDS,
)
from scaler.config.section.aws_eks_worker_manager import EKSUnitKind, EKSWorkerManagerConfig
from scaler.protocol.capnp import WorkerManagerCommand
from scaler.utility.capability import Capabilities, capabilities_to_list
from scaler.utility.logging.utility import setup_logger
from scaler.worker_manager.cloud.aws_eks.deployments import read_deployments
from scaler.worker_manager.cloud.aws_eks.unit_controller import EKSUnitController, UnitState
from scaler.worker_manager.mixins import HelloAnswer
from tests.utility.utility import logging_test_name
from tests.worker_manager.cloud.aws_eks.fake_kubernetes import (
    WORKERS_PER_UNIT,
    FakeKubernetes,
    make_config,
    replica_pod,
)

COOLDOWN_SECONDS = 60
SYNC_POLL_SECONDS = 0.001


def _request(
    task_concurrency: int, capabilities: Capabilities = frozenset()
) -> WorkerManagerCommand.DesiredTaskConcurrencyRequest:
    return WorkerManagerCommand.DesiredTaskConcurrencyRequest(
        taskConcurrency=task_concurrency, capabilities=capabilities_to_list(capabilities)
    )


class TestEKSUnitController(unittest.IsolatedAsyncioTestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)
        self.api = FakeKubernetes()

    def _start(self, config: Optional[EKSWorkerManagerConfig] = None) -> EKSUnitController:
        self.config = config or make_config()
        deployments, refused = read_deployments(self.api, self.config)
        self.controller = EKSUnitController(self.config, self.api, deployments, refused)
        return self.controller

    def _heartbeat(self, unit_id: str, assigned_tasks: int = 0) -> None:
        """A hello, then a heartbeat, as a unit sends each heartbeat interval until it is admitted."""
        self.controller.on_unit_hello(unit_id)
        self.controller.on_unit_heartbeat(unit_id, WORKERS_PER_UNIT, assigned_tasks)

    def _command(self, task_concurrency: int, capabilities: Capabilities = frozenset()) -> None:
        self.controller.on_command([_request(task_concurrency, capabilities)])

    async def _sync(self) -> None:
        """Run one routine as if the sync interval had passed, and wait for the sync it starts."""
        # the read starts after the test's heartbeats: Windows' time.monotonic() advances every 15.6 ms
        called_at = time.monotonic()
        while time.monotonic() == called_at:
            await asyncio.sleep(0)
        self.controller._sync_not_before = 0.0
        await self.controller.routine()
        while self.controller._sync_task is not None:
            await asyncio.sleep(SYNC_POLL_SECONDS)

    def _age_last_read(self) -> None:
        self.controller._read_at -= WORKER_MANAGER_EKS_READ_MAX_AGE_SECONDS + 1

    def _silence(self, unit_id: str, seconds: float) -> None:
        self.controller._units[unit_id].last_heartbeat -= seconds

    def _state(self, unit_id: str) -> Optional[UnitState]:
        unit = self.controller._units.get(unit_id)
        return unit.state if unit is not None else None

    async def test_a_restarted_worker_manager_keeps_the_units_that_dial(self) -> None:
        """Every replica that dials serves at once, and the first command adopts the replica count as the target."""
        self.api.add_deployment("cpu", replicas=2)
        self._start()
        self._heartbeat(replica_pod("cpu", "aaaaa"), assigned_tasks=3)
        self._heartbeat(replica_pod("cpu", "bbbbb"))
        self.assertTrue(self.controller.is_unit_active(replica_pod("cpu", "aaaaa")))
        self.assertTrue(self.controller.is_unit_active(replica_pod("cpu", "bbbbb")))

        self._command(2 * WORKERS_PER_UNIT)
        await self._sync()
        self.assertEqual(self.api.writes(), [])
        self.assertEqual(self.controller.get_unit_task_concurrency(replica_pod("cpu", "aaaaa")), WORKERS_PER_UNIT)

    async def test_a_command_raises_the_replicas_at_once(self) -> None:
        self.api.add_deployment("cpu", replicas=0)
        self._start(make_config(scale_down_cooldown_seconds=COOLDOWN_SECONDS))
        self._command(5)  # 5 tasks need ceil(5 / 2) = 3 units
        await self._sync()
        self.assertEqual(self.api.replicas("cpu"), 3)

    async def test_a_lower_demand_sheds_the_least_busy_units_after_the_cooldown(self) -> None:
        """The count falls only as far as the pods that stopped being ready, which only a later read shows."""
        self.api.add_deployment("cpu", replicas=3)
        self._start(make_config(scale_down_cooldown_seconds=COOLDOWN_SECONDS))
        idle, busy, busiest = (replica_pod("cpu", suffix) for suffix in ("aaaaa", "bbbbb", "ccccc"))
        self._heartbeat(idle)
        self._heartbeat(busy, assigned_tasks=1)
        self._heartbeat(busiest, assigned_tasks=2)

        self._command(WORKERS_PER_UNIT)
        await self._sync()
        self.assertEqual([self._state(unit) for unit in (idle, busy, busiest)], [UnitState.serving] * 3)

        self.controller._cooldowns["cpu"]._started_at -= COOLDOWN_SECONDS + 1  # type: ignore[operator]
        self._command(WORKERS_PER_UNIT)
        await self._sync()
        self.assertEqual(
            [self._state(unit) for unit in (idle, busy, busiest)],
            [UnitState.leaving, UnitState.leaving, UnitState.serving],
        )
        self.assertEqual(self.api.writes(), [], "every pod is still ready")

        self.controller.on_unit_disconnect(idle)  # it drained, removed its ready file, and exited
        self.api.set_pods("cpu", pods=3, ready=2)
        await self._sync()
        self.assertEqual(self.api.replicas("cpu"), 3, "no read is due yet")

        self._age_last_read()
        await self._sync()
        self.assertEqual(self.api.replicas("cpu"), 2, "the busy leaving unit keeps its pod")

    async def test_the_hysteresis_keeps_a_unit_that_the_demand_almost_fills(self) -> None:
        self.api.add_deployment("cpu", replicas=2, hysteresis="0.5")
        self._start()
        self._command(WORKERS_PER_UNIT)  # 1 unit of demand: 2 units are within 1 + 0.5, rounded up
        self.assertEqual(self.controller._targets["cpu"], 2)

        self._command(WORKERS_PER_UNIT // 2)  # half a unit of demand: 2 units are beyond 0.5 + 0.5
        self.assertEqual(self.controller._targets["cpu"], 1)

    async def test_a_request_goes_to_the_deployment_with_the_fewest_capabilities_that_serves_it(self) -> None:
        self.api.add_deployment("cpu", replicas=0)
        self.api.add_deployment("gpu", replicas=0, capabilities="gpu")
        self._start()

        self._command(WORKERS_PER_UNIT)
        self.assertEqual(self.controller._targets, {"cpu": 1, "gpu": 0})

        self._command(2 * WORKERS_PER_UNIT, {"gpu"})
        self.assertEqual(self.controller._targets, {"cpu": 0, "gpu": 2})

        self._command(WORKERS_PER_UNIT, {"fpga"})
        self.assertEqual(self.controller._targets, {"cpu": 0, "gpu": 0}, "no Deployment serves an fpga task")

    async def test_a_tie_goes_to_the_first_deployment_by_name(self) -> None:
        self.api.add_deployment("gpu-fpga", replicas=0, capabilities="gpu,fpga")
        self.api.add_deployment("gpu-memory", replicas=0, capabilities="gpu,memory")
        self._start()

        self._command(WORKERS_PER_UNIT, {"gpu"})
        self.assertEqual(self.controller._targets, {"gpu-fpga": 1, "gpu-memory": 0})

    async def test_deployments_with_the_same_capabilities_fill_up_in_the_order_of_their_names(self) -> None:
        """The next one gets what exceeds the max_units of the one before, and the demand above both caps waits."""
        self.api.add_deployment("a", replicas=0, capabilities="gpu,linux", max_units="2")
        self.api.add_deployment("b", replicas=0, capabilities="linux,gpu", max_units="2")
        self.api.add_deployment("c", replicas=0, capabilities="gpu,memory")
        self._start()

        self._command(2 * WORKERS_PER_UNIT, {"gpu"})
        self.assertEqual(self.controller._targets, {"a": 2, "b": 0, "c": 0})

        self.controller.on_command([_request(2 * WORKERS_PER_UNIT, {"gpu"}), _request(WORKERS_PER_UNIT, {"linux"})])
        self.assertEqual(self.controller._targets, {"a": 2, "b": 1, "c": 0})

        self._command(5 * WORKERS_PER_UNIT, {"gpu"})
        self.assertEqual(self.controller._targets, {"a": 2, "b": 2, "c": 0})

    async def test_a_new_deployment_with_the_same_capabilities_and_an_earlier_name_takes_over(self) -> None:
        """The Deployment that ran the demand until then drains its pods, and goes to 0 replicas."""
        self.api.add_deployment("b", replicas=2, capabilities="gpu")
        self._start()
        units = [replica_pod("b", "aaaaa"), replica_pod("b", "bbbbb")]
        for unit in units:
            self._heartbeat(unit)

        self.api.add_deployment("a", replicas=0, capabilities="gpu")
        self._age_last_read()
        self._command(2 * WORKERS_PER_UNIT, {"gpu"})
        await self._sync()  # finds the new Deployment
        self._command(2 * WORKERS_PER_UNIT, {"gpu"})
        await self._sync()
        self.assertEqual(self.api.replicas("a"), 2)
        self.assertEqual([self._state(unit) for unit in units], [UnitState.leaving] * 2)

        for unit in units:
            self.controller.on_unit_disconnect(unit)
        self.api.set_pods("b", pods=2, ready=0)
        self._age_last_read()
        await self._sync()
        self.assertEqual(self.api.replicas("b"), 0)

    async def test_max_task_concurrency_is_shared_a_unit_at_a_time(self) -> None:
        """A Deployment over its share keeps its units for the cooldown, and the other one grows only into the room."""
        self.api.add_deployment("a", replicas=4)
        self.api.add_deployment("b", replicas=0, capabilities="gpu")
        self._start(make_config(max_task_concurrency=4 * WORKERS_PER_UNIT, scale_down_cooldown_seconds=60))

        requests = [_request(4 * WORKERS_PER_UNIT), _request(4 * WORKERS_PER_UNIT, {"gpu"})]
        self.controller.on_command(requests)
        self.assertEqual(self.controller._targets, {"a": 4, "b": 0})

        self.controller._cooldowns["a"]._started_at -= COOLDOWN_SECONDS + 1  # type: ignore[operator]
        self.controller.on_command(requests)
        self.assertEqual(self.controller._targets, {"a": 2, "b": 2})

    async def test_deployments_with_the_same_capabilities_get_one_share_of_max_task_concurrency(self) -> None:
        """The second one gets no unit while the first has room, so other capabilities keep their share."""
        self.api.add_deployment("gpu-a", replicas=0, capabilities="gpu", max_units="2")
        self.api.add_deployment("gpu-b", replicas=0, capabilities="gpu")
        self.api.add_deployment("memory", replicas=0, capabilities="memory")
        self._start(make_config(max_task_concurrency=4 * WORKERS_PER_UNIT))

        self.controller.on_command(
            [_request(4 * WORKERS_PER_UNIT, {"gpu"}), _request(4 * WORKERS_PER_UNIT, {"memory"})]
        )
        self.assertEqual(self.controller._targets, {"gpu-a": 2, "gpu-b": 0, "memory": 2})

    async def test_max_units_caps_a_deployment_whose_extra_demand_waits(self) -> None:
        """The demand over the cap stays with its Deployment, and does not go to one that offers more."""
        self.api.add_deployment("cpu", replicas=0, max_units="2")
        self.api.add_deployment("big", replicas=0, capabilities="memory")
        self._start()
        self._command(5 * WORKERS_PER_UNIT)
        await self._sync()
        self.assertEqual((self.api.replicas("cpu"), self.api.replicas("big")), (2, 0))

        self.api.deployments["cpu"]["metadata"]["annotations"]["scaler/max-units"] = "1"
        self._age_last_read()
        self._command(5 * WORKERS_PER_UNIT)
        await self._sync()  # reads the lowered cap
        self._command(5 * WORKERS_PER_UNIT)
        await self._sync()
        self.assertEqual(self.controller._targets["cpu"], 1)
        self.assertEqual(self.api.replicas("cpu"), 1, "no pod is ready, so the count falls at once")

    async def test_the_status_reports_the_caps_once_every_deployment_has_one(self) -> None:
        self.api.add_deployment("cpu", replicas=0, max_units="2")
        self.api.add_deployment("gpu", replicas=0, capabilities="gpu", max_units="3")
        self._start()
        self.assertEqual(self.controller.get_status().max_task_concurrency, 5 * WORKERS_PER_UNIT)

        self._start(make_config(max_task_concurrency=4))
        self.assertEqual(self.controller.get_status().max_task_concurrency, 4)

        self.api.add_deployment("any", replicas=0, capabilities="memory")
        self._start()
        self.assertEqual(self.controller.get_status().max_task_concurrency, NO_LIMIT)

    async def test_max_task_concurrency_is_rounded_up_to_a_whole_unit(self) -> None:
        """As the other worker managers do: a unit larger than the cap still starts, and only one."""
        self.api.add_deployment("cpu", replicas=0, workers_per_unit="4")
        self._start(make_config(max_task_concurrency=2))

        self._command(8)
        self.assertEqual(self.controller._targets, {"cpu": 1})

    async def test_a_new_unit_without_room_waits_for_a_read_then_leaves(self) -> None:
        self.api.add_deployment("cpu", replicas=1)
        self._start()
        serving, extra = replica_pod("cpu", "aaaaa"), replica_pod("cpu", "bbbbb")
        self._heartbeat(serving)
        self._heartbeat(extra)
        self.assertEqual(self._state(extra), UnitState.waiting, "it may be an extra pod of a rolling update")

        await self._sync()
        self.assertEqual(self._state(extra), UnitState.leaving)
        self.assertTrue(self.controller.is_unit_active(serving))

    async def test_a_hello_is_answered_by_the_unit_s_state(self) -> None:
        """A unit with room is admitted, one without waits and gets no order, and one that leaves is refused."""
        self.api.add_deployment("cpu", replicas=1)
        self._start()
        serving, extra = replica_pod("cpu", "aaaaa"), replica_pod("cpu", "bbbbb")
        self.assertEqual(self.controller.on_unit_hello(serving), HelloAnswer.admit)
        self.assertEqual(self.controller.on_unit_hello(extra), HelloAnswer.ask_again)
        self.assertTrue(self.controller.is_unit_serving(extra), "it is not told to leave")
        self.assertFalse(self.controller.is_unit_active(extra), "it gets no order")

        await self._sync()
        self.assertEqual(self.controller.on_unit_hello(extra), HelloAnswer.refuse)
        self.assertFalse(self.controller.is_unit_serving(extra))

    async def test_a_heartbeat_registers_no_unit(self) -> None:
        """A unit says hello before its first heartbeat: an unknown one, such as a lost unit back, is told to leave."""
        self.api.add_deployment("cpu", replicas=1)
        self._start()
        self.controller.on_unit_heartbeat(replica_pod("cpu", "aaaaa"), WORKERS_PER_UNIT, 0)
        self.assertEqual(self.controller.get_connected_unit_ids(), [])
        self.assertFalse(self.controller.is_unit_serving(replica_pod("cpu", "aaaaa")))

    async def test_an_extra_pod_of_a_rolling_update_serves(self) -> None:
        self.api.add_deployment("cpu", replicas=1)
        self.api.set_pods("cpu", pods=2, ready=1)  # the update started a new pod before it stops the old one
        self._start()
        self._heartbeat(replica_pod("cpu", "aaaaa"))
        self._heartbeat(replica_pod("cpu", "bbbbb"))
        self.assertTrue(self.controller.is_unit_active(replica_pod("cpu", "bbbbb")))

    async def test_a_unit_of_an_unknown_deployment_leaves_after_a_read(self) -> None:
        self.api.add_deployment("cpu", replicas=1)
        self._start()
        stranger = replica_pod("other", "aaaaa")
        self._heartbeat(stranger)
        self.assertEqual(self._state(stranger), UnitState.waiting)

        await self._sync()
        self.assertEqual(self._state(stranger), UnitState.leaving)

    async def test_the_replacement_of_a_lost_pod_serves_in_place_of_its_silent_unit(self) -> None:
        """A pod lost with its node sends nothing more: its replacement serves without waiting for the unit timeout."""
        self.api.add_deployment("cpu", replicas=1)
        self._start()
        lost, replacement = replica_pod("cpu", "aaaaa"), replica_pod("cpu", "bbbbb")
        self._heartbeat(lost, assigned_tasks=2)
        self._silence(lost, WORKER_MANAGER_EKS_SILENT_UNIT_SECONDS + 1)

        self._heartbeat(replacement)
        self.assertTrue(self.controller.is_unit_active(replacement))
        self.assertEqual(self._state(lost), UnitState.leaving)
        await self._sync()
        self.assertEqual(self.api.writes(), [], "the silent unit holds no pod")

    async def test_the_replacement_of_a_deleted_pod_serves_while_the_pod_drains(self) -> None:
        """A pod that Kubernetes deletes, such as in a node drain, drains on its own, and Kubernetes starts another."""
        self.api.add_deployment("cpu", replicas=1)
        self._start()
        deleted, replacement = replica_pod("cpu", "aaaaa"), replica_pod("cpu", "bbbbb")
        self._heartbeat(deleted, assigned_tasks=2)

        self.controller.on_unit_draining(deleted)
        self._heartbeat(replacement)
        self.assertTrue(self.controller.is_unit_active(replacement))
        self.assertFalse(self.controller.is_unit_serving(deleted))

        self.controller.on_unit_heartbeat(deleted, WORKERS_PER_UNIT, 2)  # the heartbeats of its drain go on
        await self._sync()
        self.assertEqual(self.api.writes(), [], "the deleted pod holds no replica")

    async def test_a_silent_unit_is_deleted_after_the_unit_timeout(self) -> None:
        self.api.add_deployment("cpu", replicas=2)
        self._start()
        deadlocked, gone = replica_pod("cpu", "aaaaa"), replica_pod("cpu", "bbbbb")
        self.api.pods.add(deadlocked)
        for unit_id in (deadlocked, gone):
            self._heartbeat(unit_id)
            self._silence(unit_id, self.config.worker_manager_config.unit_timeout_seconds + 1)

        await self._sync()
        pods = "/api/v1/namespaces/default/pods"
        self.assertCountEqual(self.api.writes(), [("DELETE", f"{pods}/{deadlocked}"), ("DELETE", f"{pods}/{gone}")])
        self.assertEqual(self.controller._units, {})
        self.assertEqual(self.controller._lost_unit_ids, set(), "a pod that is gone already needs no delete")
        self.assertEqual(
            self.api.delete_options[f"{pods}/{deadlocked}"]["gracePeriodSeconds"],
            WORKER_MANAGER_EKS_LOST_POD_GRACE_SECONDS,
            "a deadlocked pod is killed soon, whatever its terminationGracePeriodSeconds",
        )

    async def test_a_silent_unit_is_deleted_only_from_a_deployment_of_this_worker_manager(self) -> None:
        """A pod of another Deployment is not this worker manager's to delete, and a pod's name is escaped."""
        self.api.add_deployment("cpu", replicas=2)
        self._start()
        stranger, odd = replica_pod("other", "aaaaa"), "cpu-../../x-bbbbb"
        for unit_id in (stranger, odd):
            self._heartbeat(unit_id)
            self._silence(unit_id, self.config.worker_manager_config.unit_timeout_seconds + 1)

        await self._sync()
        self.assertEqual(self.api.writes(), [("DELETE", "/api/v1/namespaces/default/pods/cpu-..%2F..%2Fx-bbbbb")])
        self.assertEqual(self.controller._units, {})

    async def test_a_failing_write_holds_up_no_other(self) -> None:
        self.api.add_deployment("a", replicas=0)
        self.api.add_deployment("b", replicas=0, capabilities="gpu")
        self._start()
        self.api.failing_paths.add("/apis/apps/v1/namespaces/default/deployments/a/scale")
        self.controller.on_command(
            [
                WorkerManagerCommand.DesiredTaskConcurrencyRequest(taskConcurrency=WORKERS_PER_UNIT, capabilities=[]),
                WorkerManagerCommand.DesiredTaskConcurrencyRequest(
                    taskConcurrency=WORKERS_PER_UNIT, capabilities=["gpu"]
                ),
            ]
        )

        await self._sync()
        self.assertEqual((self.api.replicas("a"), self.api.replicas("b")), (0, 1))

    async def test_job_mode_creates_a_job_per_unit_and_ends_units_without_a_write(self) -> None:
        self.api.add_deployment("cpu", replicas=0)
        self._start(make_config(unit_kind=EKSUnitKind.job))
        self._command(2 * WORKERS_PER_UNIT)
        await self._sync()
        self.assertEqual(sorted(self.api.jobs), ["cpu-00000", "cpu-00001"])
        job = self.api.jobs["cpu-00000"]
        self.assertEqual(job["metadata"]["labels"], {"scaler/deployment": "cpu"})
        self.assertEqual(job["spec"]["template"]["spec"]["restartPolicy"], "OnFailure")

        unit = "cpu-00000-aaaaa"
        self._heartbeat(unit)
        self.assertTrue(self.controller.is_unit_active(unit))
        self._command(0)
        await self._sync()
        self.assertEqual(self._state(unit), UnitState.leaving)
        self.assertEqual(len(self.api.writes()), 2, "a unit that leaves ends its Job when it exits")

        self._silence(unit, self.config.worker_manager_config.unit_timeout_seconds + 1)
        await self._sync()
        self.assertEqual(self.api.writes()[-1], ("DELETE", f"/api/v1/namespaces/default/pods/{unit}"), "not its Job")

    async def test_job_mode_counts_the_unfinished_jobs_of_a_deployment(self) -> None:
        self.api.add_deployment("cpu", replicas=0)
        self._start(make_config(unit_kind=EKSUnitKind.job))
        self._command(2 * WORKERS_PER_UNIT)
        await self._sync()
        self.api.finish_job("cpu-00000")

        self._age_last_read()
        self._command(2 * WORKERS_PER_UNIT)
        await self._sync()
        self.assertEqual(sorted(self.api.jobs), ["cpu-00000", "cpu-00001", "cpu-00002"], "a Job replaces the one done")

    async def test_a_shutdown_ends_once_every_deployment_runs_no_pod(self) -> None:
        self.api.add_deployment("cpu", replicas=2)
        self._start()
        idle, busy = replica_pod("cpu", "aaaaa"), replica_pod("cpu", "bbbbb")
        self._heartbeat(idle)
        self._heartbeat(busy, assigned_tasks=1)

        self.controller.begin_shutdown()
        self.assertEqual([self._state(idle), self._state(busy)], [UnitState.leaving, UnitState.leaving])
        self.controller.on_unit_disconnect(idle)
        self.api.set_pods("cpu", pods=2, ready=1)
        self._age_last_read()
        await self._sync()
        self.assertEqual(self.api.replicas("cpu"), 1)

        self.controller.on_unit_disconnect(busy)
        self.api.set_pods("cpu", pods=1, ready=0)
        self._age_last_read()
        await self._sync()
        self.assertEqual(self.api.replicas("cpu"), 0)
        await asyncio.wait_for(self.controller.wait_until_shut_down(), timeout=1)

    async def test_a_shutdown_ends_without_a_pod_that_never_dialed(self) -> None:
        """Once every unit left, a pod that is still ready runs none, such as one that hung before it dialed."""
        self.api.add_deployment("cpu", replicas=2)
        self._start()
        unit = replica_pod("cpu", "aaaaa")
        self._heartbeat(unit)

        self.controller.begin_shutdown()
        self.controller.on_unit_disconnect(unit)
        self.api.set_pods("cpu", pods=2, ready=1)
        self._age_last_read()
        await self._sync()
        self.assertEqual(self.api.replicas("cpu"), 0)
        await asyncio.wait_for(self.controller.wait_until_shut_down(), timeout=1)

    async def test_a_failed_read_keeps_the_last_one(self) -> None:
        self.api.add_deployment("cpu", replicas=1)
        self._start()
        self._heartbeat(replica_pod("cpu", "aaaaa"))
        new = replica_pod("cpu", "bbbbb")
        self._heartbeat(new)

        self.api.fail_reads = True
        await self._sync()
        self.assertEqual(self._state(new), UnitState.waiting)
        self.assertIn("cpu", self.controller._deployments)

        self.api.fail_reads = False
        await self._sync()
        self.assertEqual(self._state(new), UnitState.leaving)

    async def test_a_command_reads_again_once_the_last_read_is_old(self) -> None:
        """A Deployment added while no request could reach it is found by a command, not only by a write."""
        self.api.add_deployment("cpu", replicas=0)
        self._start()
        self.api.add_deployment("gpu", replicas=0, capabilities="gpu")
        self._command(0)
        await self._sync()
        self.assertNotIn("gpu", self.controller.get_status().capabilities)

        self._age_last_read()
        self._command(0)
        await self._sync()
        self.assertEqual(self.controller.get_status().capabilities, {"gpu"})

    async def test_the_status_reports_every_capability_and_the_limit(self) -> None:
        self.api.add_deployment("small", replicas=1, capabilities="gpu")
        self.api.add_deployment("large", replicas=0, capabilities="gpu,memory")
        self._start()
        self._heartbeat(replica_pod("small", "aaaaa"), assigned_tasks=1)

        status = self.controller.get_status()
        self.assertEqual(status.capabilities, {"gpu", "memory"})
        self.assertEqual(status.max_task_concurrency, NO_LIMIT)
        self.assertEqual(status.assigned_tasks, 1)
        self.assertEqual((status.units.pending, status.units.active, status.units.draining), (0, 1, 0))
