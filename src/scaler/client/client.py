import atexit
import dataclasses
import functools
import logging
import sys
import warnings
import weakref
from collections import Counter
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from types import TracebackType
from typing import Any, Callable, Dict, Generator, Iterable, List, Mapping, Optional, Self, Tuple, Type, TypeVar, Union

from opentelemetry import baggage, trace
from opentelemetry.context import Context, attach, detach, get_current
from opentelemetry.trace import Span, SpanKind

from scaler.client.agent.bridge import ClientAgentBridge, check_browser_runtime, create_default_bridge
from scaler.client.agent.future_manager import ClientFutureManager
from scaler.client.future import ScalerFuture
from scaler.client.object_buffer import ObjectBuffer, ObjectCache
from scaler.client.object_reference import ObjectReference
from scaler.client.serializer.default import DefaultSerializer
from scaler.client.serializer.mixins import Serializer
from scaler.config.common.security import SecurityConfig
from scaler.config.constants import CLIENT_DISCONNECT_CANCEL_TIMEOUT_SECONDS
from scaler.config.defaults import DEFAULT_CLIENT_TIMEOUT_SECONDS, DEFAULT_HEARTBEAT_INTERVAL_SECONDS
from scaler.config.types.address import AddressConfig
from scaler.io.mixins import NetworkBackend, SyncConnector
from scaler.io.network_backends import get_network_backend_from_env
from scaler.protocol.capnp import ClientDisconnect, ClientShutdownResponse, GraphTask, Task
from scaler.protocol.helpers import capabilities_to_dict, dict_to_capabilities
from scaler.utility.exceptions import MissingObjectError
from scaler.utility.graph.optimization import cull_graph
from scaler.utility.graph.topological_sorter import TopologicalSorter
from scaler.utility.identifiers import ClientID, ObjectID, TaskID
from scaler.utility.metadata.profile_result import ProfileResult
from scaler.utility.metadata.task_flags import TaskFlags, retrieve_task_flags_from_task
from scaler.utility.otel import trace_context_field
from scaler.utility.otel.semantic_conventions import (
    CLIENT_GRAPH_SPAN,
    CLIENT_ID_ATTRIBUTE,
    CLIENT_TASK_SPAN,
    RESERVED_ATTRIBUTE_PREFIX,
    TASK_ID_ATTRIBUTE,
)

if sys.platform != "emscripten":
    from scaler.worker.agent.processor.processor import Processor
else:
    Processor = None  # type: ignore[assignment]


logger = logging.getLogger(__name__)

tracer = trace.get_tracer(__name__)

# the baggage of the client.baggage() blocks the current thread or asyncio task is in, per client
_block_baggage: ContextVar[Mapping[ClientID, Dict[str, str]]] = ContextVar("scaler_client_block_baggage", default={})


_T = TypeVar("_T")


@dataclasses.dataclass
class _CallNode:
    func: Callable[..., Any]
    args: Tuple[str, ...]

    def __post_init__(self) -> None:
        if not callable(self.func):
            raise TypeError(f"the first item of the tuple must be function, get {self.func}")

        if not isinstance(self.args, tuple):
            raise TypeError(f"arguments must be tuple, get {self.args}")

        for arg in self.args:
            if not isinstance(arg, str):
                raise TypeError(f"argument `{arg}` must be a string and the string has to be in the graph")


_clients: "weakref.WeakSet[Client]" = weakref.WeakSet()


@atexit.register
def _disconnect_clients() -> None:
    """For a script that ends without `disconnect()`: the agents' threads have stopped once `__del__()` runs."""
    for client in list(_clients):
        client.disconnect()


class Client:
    def __init__(
        self,
        scheduler_address: Optional[str] = None,
        *,
        profiling: Optional[bool] = None,
        timeout_seconds: int = DEFAULT_CLIENT_TIMEOUT_SECONDS,
        heartbeat_interval_seconds: int = DEFAULT_HEARTBEAT_INTERVAL_SECONDS,
        serializer: Serializer = DefaultSerializer(),
        stream_output: bool = False,
        object_storage_address: Optional[str] = None,
        security_config: Optional[SecurityConfig] = None,
        capabilities: Optional[Dict[str, int]] = None,
        baggage: Optional[Mapping[str, Any]] = None,
        address: Optional[str] = None,
    ) -> None:
        """
        The Scaler Client used to send tasks to a scheduler.

        :param scheduler_address: Address of Scheduler to submit work to. If None, will attempt to auto-detect
                       when running inside a worker context.
        :type scheduler_address: Optional[str]
        :param profiling: Deprecated, has no effect: every task is profiled, see `ScalerFuture.profiling_info()`.
        :type profiling: Optional[bool]
        :param timeout_seconds: Seconds without an answer from the scheduler, also while connecting to it.
                                After them, the client's futures and calls raise `DisconnectedError`.
        :type timeout_seconds: int
        :param heartbeat_interval_seconds: Frequency of heartbeat to scheduler in seconds
        :type heartbeat_interval_seconds: int
        :param stream_output: If True, stdout/stderr will be streamed to client during task execution
        :type stream_output: bool
        :param object_storage_address: Override object storage address (e.g., for Docker/Kubernetes port mapping).
                                       If None, a client inside a worker given no scheduler address uses
                                       its worker's address. Any other client uses the address the
                                       scheduler advertises.
        :type object_storage_address: Optional[str]
        :param capabilities: Capabilities of every task this client submits, e.g. `{"gpu": 1}`. A submission's own
                             `capabilities` replaces them. If None, a client inside a worker takes the capabilities of
                             the task it runs in, and any other client uses `{}`.
        :type capabilities: Optional[Dict[str, int]]
        :param baggage: OpenTelemetry baggage of every task this client submits, e.g. `{"job": "backtest-42"}`: each
                        span of those tasks carries it as attributes, as strings. `baggage()` adds baggage for a block
                        of submits.
        :type baggage: Optional[Mapping[str, Any]]
        :param address: Deprecated name of `scheduler_address`.
        :type address: Optional[str]
        """
        if address is not None:
            if scheduler_address is not None:
                raise TypeError("pass scheduler_address or its deprecated name address, not both")
            warnings.warn("Client(address=...) is deprecated, use scheduler_address=...", DeprecationWarning, 2)
            scheduler_address = address

        if profiling is not None:
            warnings.warn("Client(profiling=...) is deprecated: every task is profiled", DeprecationWarning, 2)

        self.__initialize__(
            scheduler_address,
            timeout_seconds,
            heartbeat_interval_seconds,
            serializer,
            stream_output,
            object_storage_address,
            security_config,
            capabilities,
            baggage,
        )

    def __initialize__(
        self,
        scheduler_address: Optional[str],
        timeout_seconds: int,
        heartbeat_interval_seconds: int,
        serializer: Serializer = DefaultSerializer(),
        stream_output: bool = False,
        object_storage_address: Optional[str] = None,
        security_config: Optional[SecurityConfig] = None,
        capabilities: Optional[Dict[str, int]] = None,
        baggage: Optional[Mapping[str, Any]] = None,
    ) -> None:
        check_browser_runtime()
        self._baggage = _validate_baggage(baggage or {})

        self._bridge: Optional[ClientAgentBridge] = None
        self._connector_agent: Optional[SyncConnector] = None

        self._serializer = serializer

        self._stream_output = stream_output
        self._identity = ClientID.generate_client_id()
        self._security_config = security_config
        self._capabilities = self.__resolve_capabilities(capabilities)

        self._backend: NetworkBackend = get_network_backend_from_env()

        self._scheduler_address = self.__resolve_scheduler_address(scheduler_address)
        object_storage_address = self.__resolve_object_storage_address(scheduler_address, object_storage_address)
        self._timeout_seconds = timeout_seconds
        self._heartbeat_interval_seconds = heartbeat_interval_seconds

        self._future_manager = ClientFutureManager(self._serializer)
        self._bridge = create_default_bridge(
            identity=self._identity,
            scheduler_address=self._scheduler_address,
            network_backend=self._backend,
            future_manager=self._future_manager,
            timeout_seconds=self._timeout_seconds,
            heartbeat_interval_seconds=self._heartbeat_interval_seconds,
            serializer=self._serializer,
            object_storage_address=object_storage_address,
            security_config=self._security_config,
        )
        self._bridge.start()

        # The object storage server is accessed by the client agent, on its event loop.
        self._object_buffer = ObjectBuffer(self._identity, self._serializer, self._bridge.connector, self._bridge)
        self._future_factory = functools.partial(
            ScalerFuture,
            serializer=self._serializer,
            connector_agent=self._bridge.connector,
            object_buffer=self._object_buffer,
            bridge=self._bridge,
        )

        self._connector_agent = self._bridge.connector  # last, as it makes `disconnect()` wait for the agent
        _clients.add(self)

    @property
    def identity(self) -> ClientID:
        return self._identity

    def __del__(self) -> None:
        self.disconnect()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self, exc_type: Optional[Type[BaseException]], exc_val: Optional[BaseException], exc_tb: Optional[TracebackType]
    ) -> None:
        self.disconnect()

    def __getstate__(self) -> Dict[str, Any]:
        """
        Serializes the client object's state.

        Client serialization is useful when a client reference is used within a remote task:


        .. code:: python

            client = Client(...)

            def fibonacci(client: Client, n: int):
                if n == 0:
                    return 0
                elif n == 1:
                    return 1
                else:
                    a = client.submit(fibonacci, n - 1)
                    b = client.submit(fibonacci, n - 2)
                    return a.result() + b.result()

            print(client.submit(fibonacci, client, 7).result())


        When serializing the client, only saves the address parameters and the capabilities. When deserialized, a new
        client object connecting to the same scheduler and remote logger will be instantiated.
        """

        return {
            "scheduler_address": repr(self._scheduler_address),
            "stream_output": self._stream_output,
            "timeout_seconds": self._timeout_seconds,
            "heartbeat_interval_seconds": self._heartbeat_interval_seconds,
            "capabilities": self._capabilities,
            "baggage": self._baggage,
        }

    def __setstate__(self, state: Dict[str, Any]) -> None:
        # TODO: fix copy the serializer
        self.__initialize__(
            scheduler_address=state["scheduler_address"],
            stream_output=state["stream_output"],
            timeout_seconds=state["timeout_seconds"],
            heartbeat_interval_seconds=state["heartbeat_interval_seconds"],
            capabilities=state["capabilities"],
            baggage=state["baggage"],
        )

    @contextmanager
    def baggage(self, **baggage: Any) -> Generator[None, None, None]:
        """
        Add OpenTelemetry baggage to every task this client submits inside the block, over the client's own baggage.

        .. code:: python

            with client.baggage(stage="aggregate"):
                client.submit(aggregate, results)

        Blocks nest, the innermost winning, and apply to the thread or asyncio task that entered them. Keys starting
        with `scaler.` are reserved.
        """
        block_baggage = _block_baggage.get()
        client_block_baggage = {**block_baggage.get(self._identity, {}), **_validate_baggage(baggage)}
        token = _block_baggage.set({**block_baggage, self._identity: client_block_baggage})
        try:
            yield
        finally:
            _block_baggage.reset(token)

    def submit(self, fn: Callable[..., _T], /, *args: Any, **kwargs: Any) -> ScalerFuture[_T]:
        """
        Submit a single task (function with arguments) to the scheduler, and return a future.

        See `submit_verbose()` for additional parameters.

        :param fn: function to be executed remotely
        :type fn: Callable
        :param args: positional arguments will be passed to function
        :param kwargs: keyword arguments will be passed to function
        :return: future of the submitted task
        :rtype: ScalerFuture
        """

        return self.submit_verbose(fn, args, kwargs)

    def submit_verbose(
        self,
        fn: Callable[..., _T],
        args: Tuple[Any, ...],
        kwargs: Dict[str, Any],
        *,
        capabilities: Optional[Dict[str, int]] = None,
    ) -> ScalerFuture[_T]:
        """
        Submit a single task (function with arguments) to the scheduler, and return a future. Possibly route the task to
        specific workers.

        :param fn: function to be executed remotely
        :type fn: Callable
        :param args: positional arguments will be passed to function
        :param kwargs: keyword arguments will be passed to function
        :param capabilities: capabilities used for routing the tasks, e.g. `{"gpu": 1}`.
                             If None, uses the client's capabilities.
        :type capabilities: Optional[Dict[str, int]]
        :return: future of the submitted task
        :rtype: ScalerFuture
        """

        self.__assert_client_not_stopped()

        call_cache: Dict[int, ObjectCache] = {}
        function_object_id = self._object_buffer.buffer_send_function(fn, call_cache).object_id
        task, future = self.__build_task(
            function_object_id, args, kwargs, call_cache, delayed=True, capabilities=capabilities
        )

        self._object_buffer.commit_send_objects()

        # after the upload: if Ctrl-C ends that, the task is never sent, and nobody would confirm its cancel
        self._future_manager.add_future(future)
        assert self._connector_agent is not None
        self._connector_agent.send(task)
        return future

    def map(
        self, fn: Callable[..., _T], *iterables: Iterable[Any], capabilities: Optional[Dict[str, int]] = None
    ) -> List[_T]:
        """
        Apply function to every item of iterables, collecting the results in a list.

        This works like Python's built-in map(), where each iterable provides one argument to the function.

        Example:
            >>> def add(x, y):
            ...     return x + y
            >>> client.map(add, [1, 2, 3], [4, 5, 6])
            [5, 7, 9]

        :param fn: function to be executed remotely
        :type fn: Callable[..., _T]
        :param iterables: one or more iterables, each providing one argument to the function
        :type iterables: Iterable[Any]
        :param capabilities: capabilities used for routing the tasks, e.g. `{"gpu": 1}`.
                             If None, uses the client's capabilities.
        :type capabilities: Optional[Dict[str, int]]
        :return: list of results, where each result is the return value of fn
        :rtype: List[_T]
        """
        if len(iterables) == 0:
            raise TypeError("map() requires at least one iterable")

        return self.starmap(fn, zip(*iterables), capabilities=capabilities)

    def starmap(
        self, fn: Callable[..., _T], iterable: Iterable[Iterable[Any]], *, capabilities: Optional[Dict[str, int]] = None
    ) -> List[_T]:
        """
        Apply function to every item of iterable, where each item is an iterable of arguments to unpack.

        This works like Python's itertools.starmap() and multiprocessing.Pool.starmap().

        Example:
            >>> def add(x, y):
            ...     return x + y
            >>> client.starmap(add, [(1, 4), (2, 5), (3, 6)])
            [5, 7, 9]

        :param fn: function to be executed remotely
        :type fn: Callable[..., _T]
        :param iterable: iterable of argument iterables to unpack and pass to the function
        :type iterable: Iterable[Iterable[Any]]
        :param capabilities: capabilities used for routing the tasks, e.g. `{"gpu": 1}`.
                             If None, uses the client's capabilities.
        :type capabilities: Optional[Dict[str, int]]
        :return: list of results, where each result is the return value of fn
        :rtype: List[_T]
        """
        iterable_list = [tuple(args) for args in iterable]

        self.__assert_client_not_stopped()

        call_cache: Dict[int, ObjectCache] = {}
        function_object_id = self._object_buffer.buffer_send_function(fn, call_cache).object_id
        submissions = [
            self.__build_task(function_object_id, args, {}, call_cache, delayed=False, capabilities=capabilities)
            for args in iterable_list
        ]

        self._object_buffer.commit_send_objects()
        assert self._connector_agent is not None
        for task, future in submissions:
            self._future_manager.add_future(future)
            self._connector_agent.send(task)

        try:
            return [future.result() for _, future in submissions]
        except BaseException:
            # As Executor.map() does: nobody can read the other results anymore. Nobody needs the scheduler's answers.
            for _, future in reversed(submissions):  # a worker that stops a task starts its next one
                with suppress(TimeoutError):
                    future.cancel(timeout=0)
            raise

    def get(
        self,
        graph: Mapping[str, Union[Any, Tuple[Union[Callable[..., Any], str], ...]]],
        keys: Iterable[str],
        *,
        block: bool = True,
        capabilities: Optional[Dict[str, int]] = None,
    ) -> Dict[str, Any]:
        """
        .. code-block:: python
           :linenos:
            graph = {
                "a": 1,
                "b": 2,
                "c": (inc, "a"),
                "d": (inc, "b"),
                "e": (add, "c", "d")
            }

        :param graph: dictionary presentation of task graphs
        :type graph: Mapping[str, Union[Any, Tuple[Union[Callable, str], ...]]]
        :param keys: list of keys want to get results from computed graph
        :type keys: Iterable[str]
        :param block: if True, it will directly return a dictionary that maps from keys to results
        :return: dictionary of mapping keys to futures, or map to results if block=True is specified
        :param capabilities: capabilities used for routing the tasks, e.g. `{"gpu": 1}`.
                             If None, uses the client's capabilities.
        :type capabilities: Optional[Dict[str, int]]
        :rtype: Dict[str, Any]
        """

        self.__assert_client_not_stopped()

        if capabilities is None:
            capabilities = self._capabilities

        keys = list(keys)
        graph = cull_graph(graph, keys)

        call_cache: Dict[int, ObjectCache] = {}
        node_name_to_argument, call_graph = self.__split_data_and_graph(graph, call_cache)
        self.__check_graph(node_name_to_argument, call_graph, keys)

        graph_task, graph_span, compute_futures, finished_futures = self.__construct_graph(
            node_name_to_argument, call_graph, keys, call_cache, block, capabilities
        )

        self._object_buffer.commit_send_objects()

        # future needs to be added first to avoid having task completes too early
        self._future_manager.add_future(
            self._future_factory(
                task=Task(
                    taskId=graph_task.taskId,
                    source=self._identity,
                    metadata=b"",
                    funcObjectId=b"",
                    functionArgs=[],
                    capabilities=dict_to_capabilities(capabilities),
                ),
                is_delayed=not block,
                group_task_id=graph_task.taskId,
                span=graph_span,
            )
        )
        for future in compute_futures.values():
            self._future_manager.add_future(future)

        assert self._connector_agent is not None
        self._connector_agent.send(graph_task)

        # preserve the future insertion order based on inputted keys
        futures = {}
        for key in keys:
            if key in compute_futures:
                futures[key] = compute_futures[key]
            else:
                futures[key] = finished_futures[key]

        if not block:
            # just return futures
            return futures

        return {key: future.result() for key, future in futures.items()}

    def send_object(self, obj: Any, name: Optional[str] = None) -> ObjectReference:
        """
        send object to scheduler, this can be used to cache very large data to scheduler, and reuse it in multiple
        tasks

        :param obj: object to send, it will be serialized and send to scheduler
        :type obj: Any
        :param name: give a name to the cached argument
        :type name: Optional[str]
        :return: object reference
        :rtype ObjectReference
        """

        self.__assert_client_not_stopped()

        cache = self._object_buffer.buffer_send_object(obj, name, {})
        return ObjectReference(cache.object_name, len(cache.object_payload), cache.object_id)

    def clear(self) -> None:
        """
        clear all resources used by the client, this will cancel all running futures and invalidate all existing object
        references
        """

        # It's important to be ensure that all running futures are cancelled/finished before clearing object, or else we
        # might end up with tasks indefinitely waiting on no longer existing objects.
        self._future_manager.cancel_all_futures()

        self._object_buffer.clear()

    def disconnect(self) -> None:
        """
        disconnect from connected scheduler, this will not shut down the scheduler
        """

        # Handle case where the object exists but __initialize__ never ran (e.g. built by __new__
        # during a failed unpickling), so none of the attributes below exist yet.
        if not hasattr(self, "_connector_agent"):
            return

        # Initialization did not finish, such as on Ctrl-C: nothing to disconnect, and the agent thread is a daemon.
        if self._connector_agent is None:
            return

        assert self._bridge is not None
        if not self._bridge.is_alive():
            self.__destroy()
            return

        logger.info(f"ScalerClient: disconnect from {self._scheduler_address!r}")

        try:
            self._future_manager.cancel_all_futures(CLIENT_DISCONNECT_CANCEL_TIMEOUT_SECONDS)
        finally:  # also on Ctrl-C, as the scheduler then cancels the rest
            self._connector_agent.send(ClientDisconnect(disconnectType=ClientDisconnect.DisconnectType.disconnect))
            self.__destroy()

    def __receive_shutdown_response(self) -> None:
        assert self._connector_agent is not None
        message = self._connector_agent.receive()
        if message is None:
            # The agent lost the scheduler first: it may quit before YMQ has flushed the response on the wire.
            return

        assert isinstance(message, ClientShutdownResponse)
        if not message.accepted:
            raise ValueError("Scheduler is in protected mode. Can't shutdown")

    def shutdown(self) -> None:
        """
        shutdown all workers that connected to the scheduler this client connects to, it will cancel all other
        clients' ongoing tasks, please be aware shutdown might not success if scheduler is configured as protected mode,
        then it cannot shut down scheduler and the workers
        """

        assert self._bridge is not None and self._connector_agent is not None
        if not self._bridge.is_alive():
            self.__destroy()
            return

        logger.info(f"ScalerClient: request shutdown for {self._scheduler_address!r}")

        self._future_manager.cancel_all_futures(CLIENT_DISCONNECT_CANCEL_TIMEOUT_SECONDS)

        self._connector_agent.send(ClientDisconnect(disconnectType=ClientDisconnect.DisconnectType.shutdown))
        try:
            self.__receive_shutdown_response()
        finally:
            self.__destroy()

    def __build_task(
        self,
        function_object_id: ObjectID,
        args: Tuple[Any, ...],
        kwargs: Dict[str, Any],
        call_cache: Dict[int, ObjectCache],
        delayed: bool,
        capabilities: Optional[Dict[str, int]],
    ) -> Tuple[Task, ScalerFuture[Any]]:
        task_id = TaskID.generate_task_id()

        if capabilities is None:
            capabilities = self._capabilities

        function_args: List[Task.Argument] = []
        for keyword, arg in [*(("", arg) for arg in args), *kwargs.items()]:
            if not isinstance(keyword, str):
                raise TypeError("keywords must be strings")  # as a call with **kwargs raises

            function_args.append(
                Task.Argument(
                    type=Task.Argument.ArgumentType.objectID,
                    data=self.__get_object_id(arg, None, call_cache),
                    keyword=keyword,
                    shared=Client.__is_shared(arg),
                )
            )

        task_flags_bytes = self.__get_task_flags().serialize()

        span, span_context = self.__start_span(CLIENT_TASK_SPAN, task_id)

        task = Task(
            taskId=task_id,
            source=self._identity,
            metadata=task_flags_bytes,
            funcObjectId=function_object_id,
            functionArgs=function_args,
            capabilities=dict_to_capabilities(capabilities),
            **trace_context_field(span_context),
        )

        # the caller registers the future, once every task of the call is built
        return task, self._future_factory(task=task, is_delayed=delayed, group_task_id=None, span=span)

    def __get_object_id(self, arg: Any, name: Optional[str], call_cache: Dict[int, ObjectCache]) -> ObjectID:
        """Buffers the argument for the next upload, unless it refers to an object that the client has sent already."""
        if not isinstance(arg, ObjectReference):
            return self._object_buffer.buffer_send_object(arg, name, call_cache).object_id

        if not self._object_buffer.is_valid_object_id(arg.object_id):
            raise MissingObjectError(f"unknown object: {arg.object_id!r}.")

        return arg.object_id

    @staticmethod
    def __is_shared(arg: Any) -> bool:
        """Whether the tasks of a processor share the argument, where each gets its own copy otherwise."""
        return isinstance(arg, (ObjectReference, Client))  # a client connects again for every copy

    def __split_data_and_graph(
        self,
        graph: Dict[str, Union[Any, Tuple[Union[Callable[..., Any], str], ...]]],
        call_cache: Dict[int, ObjectCache],
    ) -> Tuple[Dict[str, Tuple[ObjectID, Any]], Dict[str, _CallNode]]:
        call_graph = {}
        node_name_to_argument: Dict[str, Tuple[ObjectID, Any]] = dict()

        for node_name, node in graph.items():
            if isinstance(node, tuple) and len(node) > 0 and callable(node[0]):
                call_graph[node_name] = _CallNode(func=node[0], args=node[1:])  # type: ignore[arg-type]
                continue

            node_name_to_argument[node_name] = (self.__get_object_id(node, node_name, call_cache), node)

        return node_name_to_argument, call_graph

    @staticmethod
    def __check_graph(
        node_to_argument: Dict[str, Tuple[ObjectID, Any]], call_graph: Dict[str, _CallNode], keys: List[str]
    ) -> None:
        duplicate_keys = [key for key, count in dict(Counter(keys)).items() if count > 1]
        if duplicate_keys:
            raise KeyError(f"duplicate key detected in argument keys: {duplicate_keys}")

        # sanity check graph
        for key in keys:
            if key not in call_graph and key not in node_to_argument:
                raise KeyError(f"key {key} has to be in graph")

        sorter: TopologicalSorter[str] = TopologicalSorter()
        for node_name, node in call_graph.items():
            for arg in node.args:
                if arg not in node_to_argument and arg not in call_graph:
                    raise KeyError(f"argument {arg} in node '{node_name}': {node} is not defined in graph")

            sorter.add(node_name, *node.args)

        # check cyclic dependencies
        sorter.prepare()

    def __construct_graph(
        self,
        node_name_to_arguments: Dict[str, Tuple[ObjectID, Any]],
        call_graph: Dict[str, _CallNode],
        keys: List[str],
        call_cache: Dict[int, ObjectCache],
        block: bool,
        capabilities: Dict[str, int],
    ) -> Tuple[GraphTask, Span, Dict[str, ScalerFuture[Any]], Dict[str, ScalerFuture[Any]]]:
        graph_task_id = TaskID.generate_task_id()

        node_name_to_task_id = {node_name: TaskID.generate_task_id() for node_name in call_graph.keys()}

        task_flags_bytes = self.__get_task_flags().serialize()

        task_id_to_tasks = dict()
        graph_span, graph_context = self.__start_span(CLIENT_GRAPH_SPAN, graph_task_id)

        for node_name, node in call_graph.items():
            task_id = node_name_to_task_id[node_name]
            function_cache = self._object_buffer.buffer_send_function(node.func, call_cache)

            arguments: List[Task.Argument] = []
            for arg in node.args:
                if arg in call_graph:
                    arguments.append(
                        Task.Argument(type=Task.Argument.ArgumentType.task, data=node_name_to_task_id[arg])
                    )
                    continue

                object_id, data = node_name_to_arguments[arg]
                arguments.append(
                    Task.Argument(
                        type=Task.Argument.ArgumentType.objectID, data=object_id, shared=Client.__is_shared(data)
                    )
                )

            task_id_to_tasks[task_id] = Task(
                taskId=task_id,
                source=self._identity,
                metadata=task_flags_bytes,
                funcObjectId=function_cache.object_id,
                functionArgs=arguments,
                capabilities=dict_to_capabilities(capabilities),
                **trace_context_field(graph_context),
            )

        result_task_ids = [node_name_to_task_id[key] for key in keys if key in call_graph]
        graph_task = GraphTask(
            taskId=graph_task_id, source=self._identity, targets=result_task_ids, graph=list(task_id_to_tasks.values())
        )

        compute_futures = {}
        ready_futures = {}
        for key in keys:
            if key in call_graph:
                compute_futures[key] = self._future_factory(
                    task=task_id_to_tasks[node_name_to_task_id[key]],
                    is_delayed=not block,
                    group_task_id=graph_task_id,
                    span=trace.INVALID_SPAN,  # the graph's span covers its tasks
                )

            elif key in node_name_to_arguments:
                argument, data = node_name_to_arguments[key]
                future: ScalerFuture[Any] = self._future_factory(
                    task=Task(
                        taskId=TaskID.generate_task_id(),
                        source=self._identity,
                        metadata=b"",
                        funcObjectId=b"",
                        functionArgs=[],
                        capabilities=[],
                    ),
                    is_delayed=False,
                    group_task_id=graph_task_id,
                    span=trace.INVALID_SPAN,
                )
                future.set_result(data, ProfileResult())
                ready_futures[key] = future

            else:
                raise ValueError(f"cannot find {key=} in graph")

        return graph_task, graph_span, compute_futures, ready_futures

    def __start_span(self, name: str, task_id: TaskID) -> Tuple[Span, Context]:
        """Start the span a task or graph's future ends, and the context its tasks carry: the span, with the baggage.

        The span starts under the current context, not with it as an argument: its own context takes its baggage from
        the current one.
        """
        token = attach(self.__submit_context())
        try:
            span = tracer.start_span(name, kind=SpanKind.PRODUCER, attributes={TASK_ID_ATTRIBUTE: task_id.hex()})
            return span, trace.set_span_in_context(span)
        finally:
            detach(token)

    def __submit_context(self) -> Context:
        """The current context with this client's baggage and ID in its baggage.

        Lowest first: the baggage already current (a parent task's), the client's baggage, its `baggage()` blocks, and
        its ID, which replaces a parent client's.
        """
        submit_context = get_current()
        submit_baggage = {
            **self._baggage,
            **_block_baggage.get().get(self._identity, {}),
            CLIENT_ID_ATTRIBUTE: self._identity.decode(),
        }
        for key, value in submit_baggage.items():
            submit_context = baggage.set_baggage(key, value, submit_context)
        return submit_context

    def __get_task_flags(self) -> TaskFlags:
        parent_task_priority = self.__get_parent_task_priority()

        if parent_task_priority is not None:
            task_priority = parent_task_priority + 1
        else:
            task_priority = 0

        return TaskFlags(priority=task_priority, stream_output=self._stream_output)

    def __assert_client_not_stopped(self) -> None:
        end = self._future_manager.get_end()
        if end is not None:
            raise end

    def __destroy(self) -> None:
        if self._bridge is not None and not sys.is_finalizing():
            self._bridge.join()

        if self._connector_agent is not None:
            self._connector_agent.destroy()

        self._backend.destroy()

    @staticmethod
    def __get_parent_task_priority() -> Optional[int]:
        """If the client is running inside a Scaler processor, returns the priority of the associated task."""
        if Processor is None:
            return None

        current_processor = Processor.get_current_processor()

        if current_processor is None:
            return None

        current_task = current_processor.current_task()
        assert current_task is not None

        return retrieve_task_flags_from_task(current_task).priority

    @staticmethod
    def __resolve_capabilities(capabilities: Optional[Dict[str, int]]) -> Dict[str, int]:
        """The capabilities of the client's tasks: a client inside a worker given none takes its task's."""
        if capabilities is not None:
            return dict(capabilities)

        current_processor = Processor.get_current_processor() if Processor is not None else None
        if current_processor is None:
            return {}

        current_task = current_processor.current_task()
        assert current_task is not None

        return capabilities_to_dict(current_task.capabilities)

    def __resolve_scheduler_address(self, scheduler_address: Optional[str]) -> AddressConfig:
        """Resolve the scheduler address based on the provided address and worker context."""
        # Provided address always takes precedence
        if scheduler_address is not None:
            return AddressConfig.from_string(scheduler_address)

        # No address provided, check if we're running inside a worker context
        current_processor = Processor.get_current_processor() if Processor is not None else None
        if current_processor is None:
            raise ValueError(
                "No scheduler address provided and not running inside a worker context. "
                "Please provide a scheduler address when creating the Client outside of a worker."
            )

        # Return the scheduler address from the current processor
        return current_processor.scheduler_address()

    @staticmethod
    def __resolve_object_storage_address(
        scheduler_address: Optional[str], object_storage_address: Optional[str]
    ) -> Optional[str]:
        """The address to reach object storage on, None to use the one the scheduler advertises.

        A client inside a worker takes its worker's address only if it takes its worker's scheduler too.
        A client given a scheduler address may be on another cluster, and uses what that one advertises.
        """
        if object_storage_address is not None:
            return object_storage_address

        if scheduler_address is not None:
            return None

        current_processor = Processor.get_current_processor() if Processor is not None else None
        if current_processor is None:
            return None

        return str(current_processor.object_storage_address())


def _validate_baggage(baggage: Mapping[str, Any]) -> Dict[str, str]:
    """The baggage as OpenTelemetry holds it, strings; a key under Scaler's own prefix is refused."""
    reserved = [key for key in baggage if key.startswith(RESERVED_ATTRIBUTE_PREFIX)]
    if reserved:
        raise ValueError(f"baggage keys starting with {RESERVED_ATTRIBUTE_PREFIX!r} are reserved: {reserved}")
    return {key: str(value) for key, value in baggage.items()}
