import struct
from typing import Any, Dict, List, Tuple

import bidict

from scaler.config.constants import RESOURCE_CPU_MAX, RESOURCE_CPU_UNITS_PER_PERCENT
from scaler.protocol import capnp
from scaler.protocol.capnp import ObjectID as CapnpObjectID
from scaler.utility.identifiers import ObjectID as ScalerObjectID

OBJECT_ID_FORMAT = "!QQQQ"


def to_capnp_cpu(cpu_percent: float) -> int:
    """A psutil cpu_percent() reading as a Resource's cpu, clamped: one over a sub-millisecond interval can overflow."""
    return min(max(int(cpu_percent * RESOURCE_CPU_UNITS_PER_PERCENT), 0), RESOURCE_CPU_MAX)


def to_capnp_object_id(object_id: ScalerObjectID) -> CapnpObjectID:
    field0, field1, field2, field3 = struct.unpack(OBJECT_ID_FORMAT, object_id)
    return capnp.ObjectID(field0=field0, field1=field1, field2=field2, field3=field3)


def from_capnp_object_id(capnp_object_id: CapnpObjectID) -> ScalerObjectID:
    return ScalerObjectID(
        struct.pack(
            OBJECT_ID_FORMAT,
            capnp_object_id.field0,
            capnp_object_id.field1,
            capnp_object_id.field2,
            capnp_object_id.field3,
        )
    )


def split_arguments(task: capnp.Task, values: List[Any]) -> Tuple[List[Any], Dict[str, Any]]:
    """Split the values of a task's arguments into the positional ones and the keyword ones."""
    args: List[Any] = []
    kwargs: Dict[str, Any] = {}
    for argument, value in zip(task.functionArgs, values, strict=True):
        if argument.keyword:
            kwargs[argument.keyword] = value
        else:
            args.append(value)
    return args, kwargs


PROTOCOL: bidict.bidict[str, type] = bidict.bidict(
    {
        "task": capnp.Task,
        "taskCancel": capnp.TaskCancel,
        "taskCancelConfirm": capnp.TaskCancelConfirm,
        "taskResult": capnp.TaskResult,
        "taskLog": capnp.TaskLog,
        "graphTask": capnp.GraphTask,
        "objectInstruction": capnp.ObjectInstruction,
        "clientHeartbeat": capnp.ClientHeartbeat,
        "clientHeartbeatEcho": capnp.ClientHeartbeatEcho,
        "workerHeartbeat": capnp.WorkerHeartbeat,
        "workerHeartbeatEcho": capnp.WorkerHeartbeatEcho,
        "workerManagerHeartbeat": capnp.WorkerManagerHeartbeat,
        "workerManagerHeartbeatEcho": capnp.WorkerManagerHeartbeatEcho,
        "workerManagerCommand": capnp.WorkerManagerCommand,
        "stateClient": capnp.StateClient,
        "stateObject": capnp.StateObject,
        "stateBalanceAdvice": capnp.StateBalanceAdvice,
        "stateScheduler": capnp.StateScheduler,
        "stateWorker": capnp.StateWorker,
        "stateTask": capnp.StateTask,
        "stateGraphTask": capnp.StateGraphTask,
        "clientDisconnect": capnp.ClientDisconnect,
        "clientShutdownResponse": capnp.ClientShutdownResponse,
        "processorInitialized": capnp.ProcessorInitialized,
        "informationRequest": capnp.InformationRequest,
        "informationResponse": capnp.InformationResponse,
        "workerDisconnectNotification": capnp.WorkerDisconnectNotification,
        "unitShutdown": capnp.UnitShutdown,
        "workerManagerDisconnectNotification": capnp.WorkerManagerDisconnectNotification,
        "processorStop": capnp.ProcessorStop,
        "unitHello": capnp.UnitHello,
        "unitAdmit": capnp.UnitAdmit,
        "unitDraining": capnp.UnitDraining,
        "otelBatch": capnp.OtelBatch,
    }
)
