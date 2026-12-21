import struct
from typing import Any, Dict, List, Tuple

import bidict

from scaler.config.constants import RESOURCE_CPU_MAX, RESOURCE_CPU_UNITS_PER_PERCENT
from scaler.protocol import capnp
from scaler.protocol.capnp import ObjectID as CapnpObjectID
from scaler.utility.identifiers import ObjectID as ScalerObjectID

OBJECT_ID_FORMAT = "!QQQQ"

# TaskCapability.value is an Int64
CAPABILITY_VALUE_MIN = -(2**63)
CAPABILITY_VALUE_MAX = 2**63 - 1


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


def capabilities_to_dict(capabilities: dict[str, int] | list[capnp.TaskCapability]) -> Dict[str, int]:
    if isinstance(capabilities, dict):
        return dict(capabilities)

    return {capability.name: capability.value for capability in capabilities}


def dict_to_capabilities(capabilities: dict[str, int] | list[capnp.TaskCapability]) -> list[capnp.TaskCapability]:
    """Convert capabilities into a list of freshly-built capnp ``TaskCapability`` structs.

    The capnp Python extension does not natively populate a ``List(TaskCapability)`` field from a
    Python ``dict`` (only the dict's keys are iterated, leaving every struct's ``value`` at its
    default), and assigning an existing capnp list reader to a builder field has the same effect:
    the destination list is sized to the source but each entry retains its default values. This
    helper rebuilds every entry as a new struct so both ``name`` and ``value`` reach the wire.
    """
    if isinstance(capabilities, dict):
        for name, value in capabilities.items():
            _check_capability(name, value)
        return [capnp.TaskCapability(name=name, value=value) for name, value in capabilities.items()]
    return [capnp.TaskCapability(name=c.name, value=c.value) for c in capabilities]


def _check_capability(name: Any, value: Any) -> None:
    """Raise in the caller what serializing the capability raises later, on the client agent's thread."""
    if not isinstance(name, str):
        raise TypeError(f"a capability name must be a str, not {type(name).__name__}: {name!r}")
    if not isinstance(value, int):
        raise TypeError(f"capability {name!r} must have an int value, not {type(value).__name__}: {value!r}")
    if not CAPABILITY_VALUE_MIN <= value <= CAPABILITY_VALUE_MAX:
        raise OverflowError(f"capability {name!r} has a value beyond 64 bits: {value}")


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
        "telemetryBatch": capnp.TelemetryBatch,
    }
)
