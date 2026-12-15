import dataclasses
import pickle
from typing import Optional

import cloudpickle
import tblib.pickling_support

from scaler.utility.exceptions import TaskExceptionNotSerializableError
from scaler.utility.metadata.worker_info import NOTE_PREFIX, WorkerInfo, describe_worker


@dataclasses.dataclass(frozen=True)
class _Failure:
    """What the client gets instead of the result of a task that failed."""

    exception: Optional[bytes]  # None if it cannot be pickled
    description: str
    worker_info: Optional[WorkerInfo]


def serialize_failure(exception: BaseException, worker_info: Optional[WorkerInfo] = None) -> bytes:
    """`worker_info` is where the task failed, None if that was not on a worker."""
    payload: Optional[bytes]
    try:
        # Without this, only the exception classes that existed when the process started keep their traceback.
        tblib.pickling_support.install(exception)
        # As for results, cloudpickle keeps the classes that the client's script defines.
        payload = cloudpickle.dumps(exception, protocol=pickle.HIGHEST_PROTOCOL)
    except Exception:  # it holds a lock, a socket, a file handle or the like
        payload = None

    try:
        description = f"{type(exception).__name__}: {exception}"
    except Exception:
        description = type(exception).__name__

    return pickle.dumps(_Failure(payload, description, worker_info), protocol=pickle.HIGHEST_PROTOCOL)


def deserialize_failure(payload: bytes) -> BaseException:
    failure: _Failure = pickle.loads(payload)
    exception = _deserialize_exception(failure)
    if failure.worker_info is not None:
        _attach_worker_info(exception, failure.worker_info)

    return exception


def _attach_worker_info(exception: BaseException, worker_info: WorkerInfo) -> None:
    # Not by assignment and add_note(): a class such as a frozen dataclass refuses them.
    attributes = vars(exception)
    attributes["worker_info"] = worker_info

    # The exception of a nested task has a note already, which compares its worker with the one of the outer task.
    # A class can set __notes__ to anything, as Python's own traceback module expects.
    notes = [note for note in attributes.get("__notes__") or () if not str(note).startswith(NOTE_PREFIX)]
    attributes["__notes__"] = [*notes, describe_worker(worker_info)]


def _deserialize_exception(failure: _Failure) -> BaseException:
    if failure.exception is None:
        return TaskExceptionNotSerializableError(failure.description)

    try:
        exception: BaseException = pickle.loads(failure.exception)
        return exception
    except Exception as error:  # the client has no package that defines the class, or another version of it
        not_loaded = TaskExceptionNotSerializableError(f"{failure.description} (the client cannot load this exception)")
        not_loaded.__cause__ = error
        return not_loaded
