import psutil

from scaler.io.mixins import AsyncBinder, AsyncPublisher
from scaler.protocol.capnp import InformationRequest, Resource, StateObject, StateScheduler
from scaler.protocol.helpers import to_capnp_cpu
from scaler.scheduler.controllers.config_controller import ConfigController
from scaler.scheduler.controllers.mixins import (
    ClientControllerMixin,
    InformationControllerMixin,
    ObjectControllerMixin,
    TaskControllerMixin,
    WorkerControllerMixin,
)
from scaler.scheduler.controllers.worker_manager_controller import WorkerManagerController
from scaler.scheduler.otel_metrics import SchedulerMetrics
from scaler.utility.memory import get_memory_limit_and_available, get_process_memory
from scaler.utility.mixins import Looper


class InformationController(InformationControllerMixin, Looper):
    def __init__(self, config_controller: ConfigController) -> None:
        self._config_controller = config_controller

        self._process = psutil.Process()
        self._metrics = SchedulerMetrics()

        self._monitor_binder: AsyncPublisher
        self._binder: AsyncBinder
        self._client_controller: ClientControllerMixin
        self._object_controller: ObjectControllerMixin
        self._task_controller: TaskControllerMixin
        self._worker_controller: WorkerControllerMixin
        self._worker_manager_controller: WorkerManagerController

    def register_managers(
        self,
        monitor_binder: AsyncPublisher,
        binder: AsyncBinder,
        client_controller: ClientControllerMixin,
        object_controller: ObjectControllerMixin,
        task_controller: TaskControllerMixin,
        worker_controller: WorkerControllerMixin,
        worker_manager_controller: WorkerManagerController,
    ) -> None:
        self._monitor_binder = monitor_binder
        self._binder = binder
        self._client_controller = client_controller
        self._object_controller = object_controller
        self._task_controller = task_controller
        self._worker_controller = worker_controller
        self._worker_manager_controller = worker_manager_controller

    async def on_request(self, request: InformationRequest) -> None:
        # TODO: implement commands
        pass

    async def routine(self) -> None:
        await self.__send_scheduler_state()
        await self.__send_object_state()

    async def __send_object_state(self) -> None:
        """The biggest objects, and how many tasks hold each one, which is what a full store is made of."""
        details = self._object_controller.get_largest_objects(self._config_controller.get_config("object_report_limit"))

        objects = [
            StateObject.ObjectDetail(
                objectId=detail.object_id,
                name=detail.name,
                objectType=detail.content_type,
                size=detail.size,
                creator=detail.creator,
                taskCount=self._task_controller.get_task_count(detail.object_id),
            )
            for detail in details
        ]

        await self._monitor_binder.send(
            StateObject(objects=objects, totalObjects=self._object_controller.object_count())
        )

    async def __send_scheduler_state(self) -> None:
        _, mem_available = get_memory_limit_and_available()
        state = StateScheduler(
            binder=self._binder.get_status(),
            scheduler=Resource(cpu=to_capnp_cpu(self._process.cpu_percent()), rss=get_process_memory(self._process)),
            rssFree=mem_available,
            clientManager=self._client_controller.get_status(),
            objectManager=self._object_controller.get_status(),
            taskManager=self._task_controller.get_status(),
            workerManager=self._worker_controller.get_status(),
            scalingManager=self._worker_manager_controller.get_status(),
        )
        self._metrics.record(state)
        await self._monitor_binder.send(state)
