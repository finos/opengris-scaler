class WorkerDiedError(Exception):
    pass


class DisconnectedError(Exception):
    """The client cannot reach the scheduler or the object storage, or has lost it."""

    pass


class ProcessorDiedError(Exception):
    """The process that ran the task died, for example because it used too much memory."""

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
    """The worker cannot load the task's function or one of its arguments."""

    pass


class MissingObjects(Exception):
    """A task refers to an object that its client has not sent, or has cleared since."""

    pass


class ClientShutdownException(Exception):
    pass


class ClientQuitException(Exception):
    """The client is used after its user disconnected it."""

    pass


class ObjectStorageException(Exception):
    pass


class CapnpDeserializationError(Exception):
    """Raised when scaler.protocol.capnp fails to decode a wire message,
    including unknown enum ordinals from a newer schema."""

    pass
