class TaskNotFoundError(Exception):
    pass


class WorkerDiedError(Exception):
    pass


class NoWorkerError(Exception):
    pass


class DisconnectedError(Exception):
    pass


class ProcessorDiedError(Exception):
    pass


class TaskCancelUnsupportedError(Exception):
    """A proxy execution backend cannot stop a running task, so the cancel fails and the task reports its result."""

    pass


class SchedulerError(Exception):
    """The scheduler failed while it was applying a transition for this task, so the task cannot continue."""

    pass


class TaskExceptionNotSerializableError(Exception):
    """The worker cannot pickle a task's exception, or the client cannot load it. The message has its type and text."""

    pass


class DeserializeObjectError(Exception):
    pass


class MissingObjects(Exception):
    pass


class ClientCancelledException(Exception):
    pass


class ClientShutdownException(Exception):
    pass


class ClientQuitException(Exception):
    pass


class ObjectStorageException(Exception):
    pass


class CapnpDeserializationError(Exception):
    """Raised when scaler.protocol.capnp fails to decode a wire message,
    including unknown enum ordinals from a newer schema."""

    pass
