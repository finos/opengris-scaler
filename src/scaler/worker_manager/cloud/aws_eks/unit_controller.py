import asyncio
import dataclasses
import enum
import logging
import math
import time
import urllib.parse
from typing import Dict, List, Optional, Set, assert_never

from typing_extensions import override

from scaler.config.constants import (
    NO_LIMIT,
    WORKER_MANAGER_EKS_LOST_POD_GRACE_SECONDS,
    WORKER_MANAGER_EKS_READ_MAX_AGE_SECONDS,
    WORKER_MANAGER_EKS_RETRY_SECONDS,
    WORKER_MANAGER_EKS_SILENT_UNIT_SECONDS,
    WORKER_MANAGER_EKS_SYNC_INTERVAL_SECONDS,
)
from scaler.config.section.aws_eks_worker_manager import EKSUnitKind, EKSWorkerManagerConfig
from scaler.protocol.capnp import UnitCounts, WorkerManagerCommand
from scaler.utility.capability import FrozenCapabilities, capabilities_to_list
from scaler.utility.cooldown import Cooldown
from scaler.worker_manager.cloud.aws_eks.deployments import (
    UnitDeployment,
    build_job,
    deployment_of_unit,
    read_deployments,
)
from scaler.worker_manager.cloud.aws_eks.kubernetes_api import KubernetesAPI, KubernetesAPIError
from scaler.worker_manager.desired_concurrency import serves
from scaler.worker_manager.mixins import HelloAnswer, UnitController, UnitControllerStatus

logger = logging.getLogger(__name__)

HTTP_FORBIDDEN = 403
HTTP_NOT_FOUND = 404


class UnitState(enum.Enum):
    waiting = enum.auto()  # said hello, and waits for a read that has room for it or that knows its Deployment
    serving = enum.auto()
    leaving = enum.auto()  # told to drain and exit, and never serves again


@dataclasses.dataclass
class Unit:
    unit_id: str  # the name of the unit's pod
    deployment_name: str
    state: UnitState
    dialed_at: float  # time.monotonic() of its first hello
    last_heartbeat: float  # time.monotonic()
    task_concurrency: int = 0  # the workers per unit of its Deployment when it last got an order
    active_task_concurrency: int = 0
    assigned_tasks: int = 0


class EKSUnitController(UnitController):
    """The units of an EKS worker manager: the pods of the Deployments that carry its annotation.

    Kubernetes owns the pods: it creates, names, restarts, and replaces them.
    This controller only sets how many pods each Deployment runs, and decides which unit serves and which one leaves.
    In job mode it creates a Job for each unit instead, which ends when its unit exits.
    It keeps nothing on disk: a worker manager that restarts finds its units again as they dial.

    The target of a Deployment is how many of its units serve.
    The target rises at once, as far as its max_units and max_task_concurrency leave room.
    It falls after the scale-down cooldown.
    The first command adopts as the target the replicas that are not leaving, so a restarted manager sheds nothing.

    The busiest units serve, as many as the target allows, plus the extra pods of a rolling update.
    The others leave.

    The replica count is the target plus the leaving units that still run tasks.
    It falls only as far as the pods that are not ready, since Kubernetes deletes those first.
    A unit that left removed its ready file, and a pod that serves did not.

    Every change to a Deployment follows a fresh read.
    A read is also due when a command arrives and the last read is WORKER_MANAGER_EKS_READ_MAX_AGE_SECONDS old.
    A read is also due when a count waits for pods to stop being ready.

    A unit that sends no heartbeat for unit_timeout_seconds is lost: its pod is deleted, with a short grace period.
    """

    def __init__(
        self,
        config: EKSWorkerManagerConfig,
        api: KubernetesAPI,
        deployments: Dict[str, UnitDeployment],
        refused: Dict[str, str],
    ) -> None:
        self._config = config
        self._api = api
        self._namespace = config.namespace
        self._unit_timeout_seconds = config.worker_manager_config.unit_timeout_seconds
        self._scale_down_cooldown_seconds = config.worker_manager_config.scale_down_cooldown_seconds
        self._max_task_concurrency = config.worker_manager_config.max_task_concurrency

        self._deployments: Dict[str, UnitDeployment] = {}  # by name and sorted by it, as the last read found them
        self._refused: Dict[str, str] = {}  # why each Deployment with the annotation runs no unit, by name
        self._read_at = 0.0  # time.monotonic() at the start of the last read that succeeded
        self._read_requested = False
        self._apply_read(deployments, refused, time.monotonic())

        self._targets: Dict[str, int] = {}  # by Deployment name, and a Deployment without one keeps its replicas
        self._cooldowns: Dict[str, Cooldown] = {}
        self._units: Dict[str, Unit] = {}  # by unit id
        self._lost_unit_ids: Set[str] = set()  # units whose pod, or Job, is to delete
        self._shutting_down = False
        self._shut_down = asyncio.Event()
        self._sync_task: Optional[asyncio.Task[None]] = None
        self._sync_not_before = 0.0  # time.monotonic()

    @override
    def on_command(self, requests: List[WorkerManagerCommand.DesiredTaskConcurrencyRequest]) -> None:
        if self._shutting_down:
            return

        if self._is_read_stale():
            self._read_requested = True  # finds a Deployment added while no request could reach it

        for deployment in self._deployments.values():
            self._targets[deployment.name] = self._get_target(deployment)

        task_concurrencies = self._route(requests)
        shares = self._limit(
            {
                name: self._wanted_units(self._deployments[name], task_concurrency)
                for name, task_concurrency in task_concurrencies.items()
            }
        )
        for name, units in shares.items():
            self._lower_target(self._deployments[name], units)
        for name, units in shares.items():
            self._raise_target(self._deployments[name], units)

    @override
    def on_unit_hello(self, unit_id: str) -> HelloAnswer:
        """A pod that says hello is a unit of the Deployment its name names: it is admitted once it has room."""
        unit = self._units.get(unit_id)
        if unit is None:
            now = time.monotonic()
            unit = Unit(unit_id, deployment_of_unit(unit_id), UnitState.waiting, dialed_at=now, last_heartbeat=now)
            self._units[unit_id] = unit
            self._lost_unit_ids.discard(unit_id)
            logger.info(f"unit {unit_id!r} of Deployment {unit.deployment_name!r} dialed")
        if unit.state == UnitState.waiting:
            self._order_units()

        match unit.state:
            case UnitState.waiting:
                return HelloAnswer.ask_again
            case UnitState.serving:
                return HelloAnswer.admit
            case UnitState.leaving:
                return HelloAnswer.refuse
            case _:
                assert_never(unit.state)

    @override
    def on_unit_heartbeat(self, unit_id: str, active_task_concurrency: int, assigned_tasks: int) -> None:
        unit = self._units.get(unit_id)
        if unit is None:
            return  # only a hello registers a unit: one that comes back after it was lost is told to leave

        unit.last_heartbeat = time.monotonic()
        unit.active_task_concurrency = active_task_concurrency
        unit.assigned_tasks = assigned_tasks

    @override
    def on_unit_draining(self, unit_id: str) -> None:
        """Kubernetes deletes the pod, and counts it no more: forget its unit, so that the replacement pod serves."""
        unit = self._units.pop(unit_id, None)
        if unit is None:
            return

        logger.info(f"unit {unit_id!r} drains on its own while {unit.state.name}: Kubernetes deletes its pod")
        self._set_if_shut_down()

    @override
    def on_unit_disconnect(self, unit_id: str) -> None:
        unit = self._units.pop(unit_id, None)
        if unit is None:
            return

        logger.info(f"unit {unit_id!r} left while {unit.state.name}")
        self._set_if_shut_down()

    @override
    def is_unit_serving(self, unit_id: str) -> bool:
        unit = self._units.get(unit_id)
        return unit is not None and unit.state in (UnitState.waiting, UnitState.serving)

    @override
    def is_unit_active(self, unit_id: str) -> bool:
        unit = self._units.get(unit_id)
        return unit is not None and unit.state == UnitState.serving

    @override
    def get_unit_task_concurrency(self, unit_id: str) -> int:
        unit = self._units.get(unit_id)
        return unit.task_concurrency if unit is not None else 0

    @override
    def get_connected_unit_ids(self) -> List[str]:
        return list(self._units)

    @override
    def get_status(self) -> UnitControllerStatus:
        serving = self._units_in(UnitState.serving)
        not_dialed = sum(
            max(0, deployment.replicas - len(self._units_of(deployment.name)))
            for deployment in self._deployments.values()
        )
        max_task_concurrency = self._max_task_concurrency
        deployments = self._deployments.values()
        if deployments and all(deployment.max_units != NO_LIMIT for deployment in deployments):
            capped = sum(deployment.max_units * deployment.workers_per_unit for deployment in deployments)
            max_task_concurrency = capped if max_task_concurrency == NO_LIMIT else min(max_task_concurrency, capped)

        return UnitControllerStatus(
            max_task_concurrency=max_task_concurrency,
            capabilities=self._get_capabilities(),
            active_task_concurrency=sum(unit.active_task_concurrency for unit in serving),
            assigned_tasks=sum(unit.assigned_tasks for unit in self._units.values()),
            units=UnitCounts(
                creating=0,
                pending=not_dialed + len(self._units_in(UnitState.waiting)),
                active=len(serving),
                draining=len(self._units_in(UnitState.leaving)),
                abandoned=0,
                stopping=0,
            ),
        )

    @override
    def begin_shutdown(self) -> None:
        """Every unit leaves, and each replica count falls as its pods stop being ready."""
        if self._shutting_down:
            return

        logger.info(f"shutting down: {len(self._units)} unit(s) leave")
        self._shutting_down = True
        for unit in self._units.values():
            unit.state = UnitState.leaving
        self._set_if_shut_down()

    @override
    def is_shutting_down(self) -> bool:
        return self._shutting_down

    @override
    async def wait_until_shut_down(self) -> None:
        await self._shut_down.wait()

    @override
    async def routine(self) -> None:
        self._sweep_silent_units()
        self._order_units()
        self._start_sync()
        self._set_if_shut_down()

    @override
    async def terminate(self) -> None:
        """Touch nothing: the pods drain when the link closes, and in replica mode wait for the next run."""
        if self._sync_task is not None:
            self._sync_task.cancel()
        logger.info(f"leaving {len(self._units)} unit(s) and the replica counts as they are")

    def _route(self, requests: List[WorkerManagerCommand.DesiredTaskConcurrencyRequest]) -> Dict[str, int]:
        """The task concurrency asked of each Deployment.

        Of the Deployments that serve it, a request goes to:

        1. the one with the fewest capabilities
        2. then the first by name

        What exceeds its max_units goes to the next one by name with the same capabilities.
        What exceeds the max_units of the last one waits.
        """
        task_concurrencies = dict.fromkeys(self._deployments, 0)
        for request in requests:
            requested = set(request.capabilities)
            candidates = sorted(
                (deployment for deployment in self._deployments.values() if serves(deployment.capabilities, requested)),
                key=lambda deployment: (len(deployment.capabilities), deployment.name),
            )
            remaining = request.taskConcurrency
            for deployment in candidates:
                if deployment.capabilities != candidates[0].capabilities:
                    continue

                share = remaining
                if deployment.max_units != NO_LIMIT:
                    room = deployment.max_units * deployment.workers_per_unit - task_concurrencies[deployment.name]
                    share = min(remaining, room)
                task_concurrencies[deployment.name] += share
                remaining -= share
        return task_concurrencies

    def _limit(self, units: Dict[str, int]) -> Dict[str, int]:
        """Share max_task_concurrency out a whole unit at a time, in turn, among the Deployments that want more.

        Those with the same capabilities take one turn together: the first by name that wants more gets the unit.
        The last unit may go past it: as the other worker managers do, the cap is rounded up to whole units.
        """
        if self._max_task_concurrency == NO_LIMIT:
            return units

        granted = dict.fromkeys(units, 0)
        remaining = self._max_task_concurrency
        while True:
            served: Set[FrozenCapabilities] = set()
            for name, wanted in units.items():
                deployment = self._deployments[name]
                if granted[name] < wanted and remaining > 0 and deployment.capabilities not in served:
                    granted[name] += 1
                    remaining -= deployment.workers_per_unit
                    served.add(deployment.capabilities)
            if not served:
                return granted

    def _wanted_units(self, deployment: UnitDeployment, task_concurrency: int) -> int:
        """The units that `task_concurrency` needs, or the target while the demand fills it to within the hysteresis.

        Either way, no more than the Deployment's max_units.
        """
        units = task_concurrency / deployment.workers_per_unit
        target = self._get_target(deployment)
        held_units = math.ceil(units + deployment.scale_down_hysteresis_units) if task_concurrency > 0 else 0
        wanted = target if math.ceil(units) < target <= held_units else math.ceil(units)
        if deployment.max_units == NO_LIMIT:
            return wanted
        return min(wanted, deployment.max_units)

    def _lower_target(self, deployment: UnitDeployment, units: int) -> None:
        """Lower the target to `units` once it stayed above them for the whole scale-down cooldown."""
        cooldown = self._cooldowns.setdefault(deployment.name, Cooldown(self._scale_down_cooldown_seconds))
        if units >= self._get_target(deployment):
            cooldown.reset()
            return

        cooldown.start_if_not_running()
        if cooldown.remaining_seconds() is not None:
            return

        cooldown.reset()
        self._set_target(deployment, units)

    def _raise_target(self, deployment: UnitDeployment, units: int) -> None:
        """Raise the target to `units` at once, as far as the targets of all Deployments fit max_task_concurrency.

        That cap is rounded up to whole units.
        """
        target = self._get_target(deployment)
        if self._max_task_concurrency != NO_LIMIT:
            used = sum(self._get_target(other) * other.workers_per_unit for other in self._deployments.values())
            room_units = math.ceil(max(0, self._max_task_concurrency - used) / deployment.workers_per_unit)
            units = min(units, target + room_units)
        if units > target:
            self._set_target(deployment, units)

    def _set_target(self, deployment: UnitDeployment, units: int) -> None:
        logger.info(f"Deployment {deployment.name!r}: {self._get_target(deployment)} -> {units} serving unit(s)")
        self._targets[deployment.name] = units

    def _get_target(self, deployment: UnitDeployment) -> int:
        if self._shutting_down:
            return 0

        target = self._targets.get(deployment.name)
        if target is not None:
            return target
        return max(0, deployment.replicas - self._count_busy_leaving(deployment.name))

    def _order_units(self) -> None:
        """Order every waiting unit, and every unit that serves beyond what its Deployment allows now."""
        for unit in self._units_in(UnitState.waiting):
            if self._shutting_down:
                unit.state = UnitState.leaving
            elif unit.deployment_name not in self._deployments and self._read_at > unit.dialed_at:
                logger.warning(
                    f"unit {unit.unit_id!r} leaves: no Deployment named {unit.deployment_name!r} has the annotation "
                    f"{self._config.deployment_annotation}. Its pod must pass its own name as --unit-id"
                )
                unit.state = UnitState.leaving

        for deployment in self._deployments.values():
            self._order_units_of(deployment)

        if self._units_in(UnitState.waiting):
            self._read_requested = True

    def _order_units_of(self, deployment: UnitDeployment) -> None:
        """The busiest units serve, serving ones before new ones, older before newer.

        The others leave.
        A new unit that finds no room waits for a read that started after it dialed.
        It may be an extra pod of a rolling update.
        """
        now = time.monotonic()
        candidates = [unit for unit in self._units_of(deployment.name) if unit.state != UnitState.leaving]
        candidates.sort(
            key=lambda unit: (
                self._is_silent(unit, now),  # it has likely lost its pod, which Kubernetes replaced
                -unit.assigned_tasks,
                unit.state != UnitState.serving,
                unit.dialed_at,
            )
        )
        room = self._get_target(deployment) + max(0, deployment.pods - deployment.replicas)

        for unit in candidates[:room]:
            unit.task_concurrency = deployment.workers_per_unit
            if unit.state != UnitState.serving:
                logger.info(f"unit {unit.unit_id!r} serves")
                unit.state = UnitState.serving

        for unit in candidates[room:]:
            if unit.state == UnitState.waiting and self._read_at <= unit.dialed_at:
                continue

            logger.info(f"unit {unit.unit_id!r} leaves, with {unit.assigned_tasks} assigned task(s)")
            unit.state = UnitState.leaving

    def _sweep_silent_units(self) -> None:
        now = time.monotonic()
        for unit in list(self._units.values()):
            if now - unit.last_heartbeat <= self._unit_timeout_seconds:
                continue

            del self._units[unit.unit_id]
            if unit.deployment_name not in self._deployments:
                logger.warning(f"unit {unit.unit_id!r} sent no heartbeat for {self._unit_timeout_seconds}s")
                continue

            logger.warning(f"unit {unit.unit_id!r} sent no heartbeat for {self._unit_timeout_seconds}s: deleting it")
            self._lost_unit_ids.add(unit.unit_id)

    def _start_sync(self) -> None:
        if self._sync_task is not None or time.monotonic() < self._sync_not_before or not self._needs_sync():
            return

        self._sync_task = asyncio.ensure_future(self._sync())
        self._sync_task.add_done_callback(self._on_sync_done)

    def _on_sync_done(self, task: asyncio.Task[None]) -> None:
        self._sync_task = None
        if not task.cancelled() and task.exception() is not None:
            logger.error("failed to sync the Deployments", exc_info=task.exception())
        self._sync_not_before = max(self._sync_not_before, time.monotonic() + WORKER_MANAGER_EKS_SYNC_INTERVAL_SECONDS)
        self._set_if_shut_down()

    async def _sync(self) -> None:
        """Read the Deployments, then make the changes that the fresh numbers still call for."""
        started_at = time.monotonic()
        try:
            deployments, refused = await asyncio.to_thread(read_deployments, self._api, self._config)
        except Exception as error:
            logger.warning(f"failed to read the Deployments, keeping the last read: {error!r}")
            self._sync_not_before = time.monotonic() + WORKER_MANAGER_EKS_RETRY_SECONDS
            return

        self._apply_read(deployments, refused, started_at)
        self._order_units()
        failed = False
        for deployment in list(self._deployments.values()):
            if self._get_replicas_to_set(deployment) == deployment.replicas:
                continue
            try:
                await self._change(deployment)
            except Exception as error:
                logger.warning(f"failed to change Deployment {deployment.name!r}, trying again: {error!r}")
                failed = True
        for unit_id in list(self._lost_unit_ids):
            try:
                await self._delete(unit_id)
            except Exception as error:
                logger.warning(f"failed to delete the pod of unit {unit_id!r}, trying again: {error!r}")
                failed = True
        if failed:
            self._sync_not_before = time.monotonic() + WORKER_MANAGER_EKS_RETRY_SECONDS

    def _apply_read(self, deployments: Dict[str, UnitDeployment], refused: Dict[str, str], started_at: float) -> None:
        for name, reason in refused.items():
            if self._refused.get(name) != reason:
                logger.error(f"Deployment {name!r} is refused, so this worker manager does not scale it: {reason}")
        for name in self._deployments.keys() - deployments.keys():
            logger.warning(f"Deployment {name!r} is gone or refused: no longer scaled, its units keep their orders")
        for name in deployments.keys() - self._deployments.keys():
            deployment = deployments[name]
            logger.info(
                f"Deployment {name!r}: {deployment.workers_per_unit} worker(s) per unit, capabilities "
                f"{capabilities_to_list(deployment.capabilities)}, {deployment.replicas} replica(s)"
            )

        self._deployments = deployments
        self._refused = refused
        self._read_at = started_at
        self._read_requested = False

    def _needs_sync(self) -> bool:
        """A read was asked for, a lost unit waits for its delete, or a Deployment waits for a change."""
        if self._read_requested or self._lost_unit_ids:
            return True

        for deployment in self._deployments.values():
            replicas = self._get_replicas_to_set(deployment)
            if replicas != deployment.replicas:
                return True
            # A count held up by ready pods may fall once they stop being ready, which only a read shows.
            if self._get_wanted_replicas(deployment) < replicas and self._is_read_stale():
                return True
        return False

    def _get_wanted_replicas(self, deployment: UnitDeployment) -> int:
        return self._get_target(deployment) + self._count_busy_leaving(deployment.name)

    def _get_replicas_to_set(self, deployment: UnitDeployment) -> int:
        """The wanted replicas, but no fewer than the pods still ready or, in job mode, the Jobs still unfinished."""
        wanted = self._get_wanted_replicas(deployment)
        if wanted >= deployment.replicas or self._config.unit_kind == EKSUnitKind.job:
            return max(wanted, deployment.replicas)
        if self._shutting_down and not self._units_of(deployment.name):
            return 0  # every unit left: a pod still ready runs none, such as one that hung before it dialed
        return max(wanted, min(deployment.ready, deployment.replicas))

    def _is_read_stale(self) -> bool:
        return time.monotonic() - self._read_at > WORKER_MANAGER_EKS_READ_MAX_AGE_SECONDS

    async def _change(self, deployment: UnitDeployment) -> None:
        replicas = self._get_replicas_to_set(deployment)
        if self._config.unit_kind == EKSUnitKind.job:
            await self._create_jobs(deployment, replicas - deployment.replicas)
            return

        await asyncio.to_thread(
            self._api.request,
            "PATCH",
            f"/apis/apps/v1/namespaces/{self._namespace}/deployments/{deployment.name}/scale",
            {"spec": {"replicas": replicas}},
            "application/merge-patch+json",
        )
        logger.info(f"Deployment {deployment.name!r}: {deployment.replicas} -> {replicas} replica(s)")
        # A pod in excess of the new count is going: it no longer counts as an extra pod of a rolling update.
        self._deployments[deployment.name] = dataclasses.replace(
            deployment, replicas=replicas, pods=min(deployment.pods, replicas)
        )

    async def _create_jobs(self, deployment: UnitDeployment, count: int) -> None:
        created = 0
        try:
            for _ in range(count):
                job = await asyncio.to_thread(
                    self._api.request,
                    "POST",
                    f"/apis/batch/v1/namespaces/{self._namespace}/jobs",
                    build_job(deployment, self._namespace),
                )
                created += 1
                logger.info(f"created Job {job['metadata']['name']!r} of Deployment {deployment.name!r}")
        finally:
            unfinished = deployment.replicas + created
            self._deployments[deployment.name] = dataclasses.replace(
                deployment, replicas=unfinished, pods=unfinished, ready=unfinished
            )

    async def _delete(self, unit_id: str) -> None:
        """Delete the pod of a lost unit, so that Kubernetes starts another: its Deployment, or its Job.

        The pod gets a short grace period: a unit that hangs cannot drain, and its replacement starts at once.
        """
        path = f"/api/v1/namespaces/{self._namespace}/pods/{urllib.parse.quote(unit_id, safe='')}"
        options = {"propagationPolicy": "Background", "gracePeriodSeconds": WORKER_MANAGER_EKS_LOST_POD_GRACE_SECONDS}
        try:
            await asyncio.to_thread(self._api.request, "DELETE", path, options)
            logger.info(f"deleted {path}")
        except KubernetesAPIError as error:
            if error.status == HTTP_FORBIDDEN:
                logger.error(f"may not delete {path}, which stays: {error}")
            elif error.status != HTTP_NOT_FOUND:
                raise
        self._lost_unit_ids.discard(unit_id)

    def _set_if_shut_down(self) -> None:
        if not self._shutting_down or self._units or self._sync_task is not None:
            return
        if self._config.unit_kind == EKSUnitKind.replica and any(d.replicas for d in self._deployments.values()):
            return
        self._shut_down.set()

    def _get_capabilities(self) -> FrozenCapabilities:
        """Every capability that a Deployment offers."""
        return frozenset(name for deployment in self._deployments.values() for name in deployment.capabilities)

    def _count_busy_leaving(self, deployment_name: str) -> int:
        """The leaving units that still run tasks, each of which holds its pod. A silent one has likely lost it."""
        now = time.monotonic()
        return sum(
            unit.state == UnitState.leaving and unit.assigned_tasks > 0 and not self._is_silent(unit, now)
            for unit in self._units_of(deployment_name)
        )

    @staticmethod
    def _is_silent(unit: Unit, now: float) -> bool:
        return now - unit.last_heartbeat > WORKER_MANAGER_EKS_SILENT_UNIT_SECONDS

    def _units_of(self, deployment_name: str) -> List[Unit]:
        return [unit for unit in self._units.values() if unit.deployment_name == deployment_name]

    def _units_in(self, state: UnitState) -> List[Unit]:
        return [unit for unit in self._units.values() if unit.state == state]
