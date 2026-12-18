Telemetry
=========

Scaler exports traces, metrics, and logs to an `OpenTelemetry <https://opentelemetry.io/>`_ collector over OTLP/HTTP.

Enable export
-------------

1. Install the SDK and exporter on every machine that runs a scheduler, worker manager, or worker:

   .. code-block:: bash

       pip install opengris-scaler[otel]

2. Give the scheduler the collector endpoint, in its environment or as ``otlp_endpoint`` in its ``[scheduler]`` section:

   .. code-block:: bash

       export OTEL_EXPORTER_OTLP_ENDPOINT=http://collector:4318

- Every other process relays to the scheduler by default (see below), so the scheduler's endpoint is enough; ``OTEL_SDK_DISABLED=true`` turns export off.
- Workers and processors inherit the environment of the worker manager that starts them.
- The object storage server exports with opentelemetry-cpp, built into Scaler, so it needs no extra; ``otlp_endpoint`` in its ``[object_storage_server]`` section (``--otlp-endpoint``) gives it an endpoint of its own.
- A cloud worker manager (ECS, ORB AWS EC2, OCI) passes some of its ``OTEL_*`` variables to the units it starts (see :ref:`telemetry-cloud-units`).
- ``otlp_endpoint`` in the ``[scheduler]`` or a ``[[worker_manager]]`` section (``--otlp-endpoint``) sets the endpoint for that process in place of ``OTEL_EXPORTER_OTLP_ENDPOINT``, so one configuration file can send each component to the collector address it reaches.
- Workers that reach the collector at another address, such as cloud units behind NAT, export to ``advertised_otlp_endpoint`` (``--advertised-otlp-endpoint``) of their worker manager instead; it applies to local workers and to units alike.
- Both replace ``OTEL_EXPORTER_OTLP_ENDPOINT`` only, so for the scheduler, a worker manager, and its local workers, a signal-specific endpoint such as ``OTEL_EXPORTER_OTLP_TRACES_ENDPOINT``, headers, and certificates still come from the environment.
- A cloud worker manager whose units install from ``requirements_txt`` refuses to start when its units would export (``--advertised-otlp-endpoint``, or relay to a worker manager with an endpoint) but the requirements install ``opengris-scaler`` without the ``otel`` or ``all`` extra.
- On Windows, a worker or processor that is stopped loses the telemetry it has not exported yet, up to ``OTEL_BSP_SCHEDULE_DELAY`` of spans: Windows stops them without letting them flush.
- The SDK reads every other setting from the standard `OTEL_* variables <https://opentelemetry.io/docs/specs/otel/configuration/sdk-environment-variables/>`_, for example ``OTEL_EXPORTER_OTLP_HEADERS`` and ``OTEL_METRIC_EXPORT_INTERVAL``.

.. _telemetry-cloud-units:

Cloud unit environment
----------------------

A cloud worker manager (ECS, ORB AWS EC2, OCI) starts each unit with these of its ``OTEL_*`` variables:

- Every ``OTEL_*`` variable outside ``OTEL_EXPORTER_OTLP_*``, such as ``OTEL_RESOURCE_ATTRIBUTES``, ``OTEL_TRACES_SAMPLER``, and ``OTEL_BSP_SCHEDULE_DELAY``, so a unit samples, batches, and describes its telemetry as its worker manager does.
- Without ``advertised_otlp_endpoint``: no ``OTEL_EXPORTER_OTLP_*`` variable. The unit relays to its worker manager, so it needs no collector address or credentials.
- With ``advertised_otlp_endpoint``: ``OTEL_EXPORTER_OTLP_ENDPOINT`` set to it, and the worker manager's ``OTEL_EXPORTER_OTLP_HEADERS``, ``OTEL_EXPORTER_OTLP_TIMEOUT``, ``OTEL_EXPORTER_OTLP_COMPRESSION``, and ``OTEL_EXPORTER_OTLP_PROTOCOL``. The unit reaches the same collector at another address, with the same credentials.
- Never a signal-specific variable, such as ``OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`` or ``OTEL_EXPORTER_OTLP_TRACES_HEADERS``: a signal-specific endpoint would override ``advertised_otlp_endpoint``.
- Never ``OTEL_EXPORTER_OTLP_CERTIFICATE``, ``OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE``, or ``OTEL_EXPORTER_OTLP_CLIENT_KEY``: they name files on the worker manager's host.
- The cloud provider stores these variables with the unit (the ECS task overrides, the EC2 user data, the OCI container). With ``advertised_otlp_endpoint``, that includes an ``OTEL_EXPORTER_OTLP_HEADERS`` token, so set it only if those places may hold it.

Configuration examples
----------------------

Each example is a ``scaler config.toml`` file; the same keys work as flags on ``scaler_scheduler`` and ``scaler_worker_manager``.

The scheduler's endpoint alone exports the whole cluster: relaying is on by default, so the worker manager, its workers, and their processors send their telemetry through the scheduler.

.. code-block:: toml

    [scheduler]
    bind_address = "tcp://127.0.0.1:6378"
    object_storage_address = "tcp://127.0.0.1:6379"
    otlp_endpoint = "http://collector:4318"

    [[worker_manager]]
    type = "native"
    scheduler_address = "tcp://127.0.0.1:6378"
    worker_manager_id = "wm-native"
    # no endpoint of its own, and telemetry_relay defaults to true: it relays up to the scheduler

A worker manager that reaches the collector exports directly, with its workers, and keeps their telemetry off the scheduler:

.. code-block:: toml

    [[worker_manager]]
    type = "native"
    scheduler_address = "tcp://10.0.0.5:6378"
    worker_manager_id = "wm-rack-2"
    otlp_endpoint = "http://10.0.0.9:4318"

Cloud units that reach the collector at another address than their worker manager does export to ``advertised_otlp_endpoint``:

.. code-block:: toml

    [[worker_manager]]
    type = "orb_aws_ec2"
    worker_manager_id = "wm-orb"
    # ... the worker manager's other settings
    otlp_endpoint = "http://10.0.0.9:4318"
    # the collector as the units reach it through NAT
    advertised_otlp_endpoint = "http://203.0.113.10:4318"

A worker manager whose telemetry must not leave it turns relaying off, and with no endpoint of its own exports nothing:

.. code-block:: toml

    [[worker_manager]]
    type = "native"
    scheduler_address = "tcp://127.0.0.1:6378"
    worker_manager_id = "wm-quiet"
    telemetry_relay = false

The same, from the command line:

.. code-block:: bash

    scaler_scheduler tcp://127.0.0.1:6378 --object-storage-address tcp://127.0.0.1:6379 --otlp-endpoint http://collector:4318
    scaler_worker_manager native tcp://127.0.0.1:6378 --worker-manager-id wm-quiet --telemetry-relay false

Relay
-----

A process with no endpoint of its own sends its telemetry to the process that supervises it, which exports it or passes it up:

.. code-block:: text

    processor -> worker -> worker manager -> (a cloud unit's manager -> its parent worker manager) -> scheduler

- A process with an endpoint of its own (``otlp_endpoint``, ``advertised_otlp_endpoint``, or ``OTEL_EXPORTER_OTLP_ENDPOINT``) exports directly, and exports what the processes it supervises relay to it.
- A worker manager relays when its parent forwards: the scheduler, or a parent worker manager, says so in its heartbeat echo, and the first one decides before the manager creates a unit.
- A worker manager tells each worker it starts whether to relay.
- So with only the scheduler's endpoint set, every worker manager, worker, and processor relays up to it; a worker manager with its own endpoint keeps its workers' telemetry off the scheduler.
- ``telemetry_relay = false`` in a ``[[worker_manager]]`` section (``--telemetry-relay false``) makes that worker manager and its workers export nothing when they have no endpoint of their own.
- A relaying process exports into a buffer, and sends it to its parent every second; a processor also sends after each task and as its worker stops it, and a worker manager keeps receiving while its units stop.
- The top of the chain posts each batch unparsed to ``<OTEL_EXPORTER_OTLP_ENDPOINT>/v1/traces``, ``/v1/metrics``, or ``/v1/logs`` with ``OTEL_EXPORTER_OTLP_HEADERS``, from a thread.
- A process that would relay but lacks the ``otel`` extra logs a warning and exports nothing.
- A full buffer drops new batches and logs a warning with the count.
- Relaying costs more than exporting directly: give the processes that can reach the collector an endpoint of their own.
- The object storage server has no connection to the scheduler, so an exporting scheduler pulls the server's buffered telemetry every second over its own connection to the server.
- The object storage server records nothing until that first pull, and a server with an endpoint of its own exports directly instead.

Services
--------

Each process reports itself with ``service.namespace=scaler`` and one of these ``service.name`` values:

- ``scaler-scheduler``
- ``scaler-worker-manager``
- ``scaler-worker``: the worker agent
- ``scaler-processor``: the process that runs task functions
- ``scaler-object-storage``

Resource attributes ``scaler.worker.id``, ``scaler.worker_manager.id``, and ``scaler.unit.id`` identify workers and worker managers.

Traces
------

Each task is one trace:

.. code-block:: text

    scaler.client.task                   from submit to the task's outcome reaching the client
    └─ scaler.scheduler.task             from arrival to a terminal state, one span event per transition
       ├─ scaler.scheduler.queued        waiting for a worker with room in its queue
       └─ scaler.worker.task             from arrival at the worker to the result or cancel it sends back
          ├─ scaler.worker.queued        waiting in the worker's queue for its processor
          └─ scaler.processor.execute    the function call, recording the exception of a failed task
             ├─ scaler.processor.fetch_objects
             │  └─ scaler.object_storage.get    the object storage server answering one fetch
             ├─ scaler.processor.deserialize_arguments    this task's own copy of each argument
             ├─ <spans the task function starts>
             └─ scaler.processor.store_result
                └─ scaler.object_storage.set

- A task requeued after its worker died or a balance cancel gets another ``scaler.scheduler.queued`` span, and a suspended task another ``scaler.worker.queued`` span.
- A worker that exits holding a task ends its ``scaler.worker.task`` span with an error status and a ``worker_exited`` event.
- A task whose processor died, or finished it while suspended, gets an ``ending`` event on ``scaler.worker.task`` when the worker takes it off that processor, before the worker sends its result.
- A scheduler that exits holding a task ends its ``scaler.scheduler.task`` span with an error status and a ``scheduler_exited`` event.
- The client does not install the SDK: ``scaler.client.task`` records only when the calling application configured OpenTelemetry, and joins the caller's trace.
- ``scaler.client.task`` ends when the client receives the result, failure, or cancel confirmation, before a delayed future fetches the result object, and with an error status when the task failed.
- A graph is one ``scaler.client.graph`` span, from submit to the graph's outcome reaching the client, with each of its tasks' ``scaler.scheduler.task`` spans under it.
- Without a client span, ``scaler.scheduler.task`` starts the trace.
- The task function runs inside ``scaler.processor.execute``, so spans it starts with the OpenTelemetry API nest under it.
- ``scaler.scheduler.task`` carries ``scaler.task.id``, ``scaler.task.function``, and the terminal ``scaler.task.state``, and ends with an error status when the task failed.
- Every span of a task carries ``scaler.client.id``, the client that submitted it, through baggage; a client created inside a task replaces its parent's, and its tasks' spans nest under that task's ``scaler.processor.execute`` in the same trace.
- With a client span, every Scaler process follows the client's sampling decision.
- Without one, the scheduler decides by the standard ``OTEL_TRACES_SAMPLER`` variable, and the worker and processor follow it.
- Each object storage request that carries a trace context is a ``scaler.object_storage.set``, ``get``, ``delete``, or ``duplicate`` span, under the span current where the request was made, with ``scaler.object.id`` and ``scaler.object_storage.payload_bytes``.
- A get or duplicate that waits for an object not set yet lasts until the object arrives.
- A request without a trace context, such as the scheduler's deletes, gets no span; the metrics count every request.

A worker manager reconciles its units toward the desired task concurrency on its own schedule, so each unit it creates or destroys is a trace of its own, linked to the span that caused it:

.. code-block:: text

    scaler.scheduler.scaling_decision            the scaling policy changed a manager's desired task concurrency

    scaler.worker_manager.create_unit            links to the decision; from creating one unit to its admission
    └─ scaler.worker.start                       a native worker, from process start to its first heartbeat echo

    scaler.worker_manager.create_unit            a cloud unit's manager starting its worker, linked to the create_unit
    └─ scaler.worker.start                       that started the unit

    scaler.worker_manager.drain_unit             links to the decision; from shedding one unit to its drain ending
    scaler.worker_manager.destroy_unit           links to the decision; one call that destroys the unit

- ``scaler.scheduler.scaling_decision`` carries ``scaler.worker_manager.id``, ``scaler.worker_manager.desired_task_concurrency``, and ``scaler.worker_manager.previous_task_concurrency``.
- ``scaler.worker_manager.create_unit`` carries ``scaler.unit.id``, and ends with an error status when creating the unit raised or the unit stopped before its admission.
- ``create_unit`` carries a ``created`` event when the create call returns, and an ``abandoned`` event when the unit was shed while its create call was in flight.
- ``scaler.worker.start`` carries an ``admitted`` event when its worker manager admits the unit.
- A unit its worker manager refuses ends ``scaler.worker.start`` with a ``refused`` event and no error status.
- ``scaler.worker.start`` ends with an error status when the worker exits before it reaches the scheduler for any other reason.
- A ``create_unit`` links to the ``scaling_decision`` that last changed the desired concurrency, including a create that replaces a lost unit hours later.
- A cloud worker manager starts each unit with ``TRACEPARENT`` set to the ``create_unit`` span that started it, and the unit's manager links its own ``create_unit`` spans to it.
- A cloud unit's ``create_unit`` span covers its cloud API calls and its boot, and ends when its manager is admitted, before that manager creates its worker.
- Each call that destroys a unit is a ``scaler.worker_manager.destroy_unit`` span, carrying ``scaler.unit.id`` and ending with an error status when the call raised; a retried destroy gets another.
- A unit shed to scale down drains first: ``scaler.worker_manager.drain_unit``, carrying ``scaler.unit.id``, lasts from the shed, after ``--scale-down-cooldown-seconds``, until the unit leaves the drain.
- ``drain_unit`` ends with an error status when the drain did not finish: past ``--drain-timeout-seconds``, the unit went silent, or its manager destroyed it first.
- A shed unit links its ``drain_unit`` and ``destroy_unit`` to the ``scaling_decision`` that lowered the desired concurrency.
- A unit drained or destroyed because it was lost, because it exited, or because its manager is shutting down has no link.
- A worker manager spans each AWS API call boto3 makes (ECS, ORB AWS EC2), such as ``EC2.DescribeInstances``, under the ``create_unit`` or ``destroy_unit`` span that made it, with ``rpc.service``, ``rpc.method``, ``aws.region``, and ``aws.request_id``.
- Those calls carry the span's context to AWS in the ``X-Amzn-Trace-Id`` header.
- OCI API calls have no spans: the OCI SDK has no OpenTelemetry support.

Baggage
-------

Give a client's tasks `baggage <https://opentelemetry.io/docs/concepts/signals/baggage/>`_, and every span of those tasks carries it as attributes:

.. code-block:: python

    with Client(address=address, baggage={"team": "rates", "job": "backtest-42"}) as client:
        results = client.map(simulate, range(1000))

        with client.baggage(stage="aggregate"):
            client.submit(aggregate, results)

- ``baggage`` on the client applies to everything it submits; a ``client.baggage()`` block adds baggage to the submits inside it.
- A task's baggage is, lowest first: the baggage current when it is submitted, the client's baggage, its ``baggage()`` blocks with the innermost winning, and ``scaler.client.id``.
- A ``baggage()`` block applies to that client only, in the thread or asyncio task that entered it.
- Values are sent as strings, and keys starting with ``scaler.`` are reserved.
- A client created inside a task inherits the task's baggage, and adds its own over it.
- Baggage travels in the W3C ``baggage`` header: user code that calls other services through instrumented HTTP libraries sends it on, so baggage must never hold a secret.

Spans in task code
------------------

A task function creates spans with the OpenTelemetry API; they nest under ``scaler.processor.execute`` and carry the task's baggage:

.. code-block:: python

    from opentelemetry import trace

    tracer = trace.get_tracer("my_package")

    def simulate(seed: int) -> float:
        with tracer.start_as_current_span("simulate.load") as span:
            span.set_attribute("seed", seed)
            data = load(seed)
        with tracer.start_as_current_span("simulate.run"):
            return run(data)

- The processor exports them with its own spans: the task code needs only ``opentelemetry-api``, which Scaler depends on.
- Without ``OTEL_EXPORTER_OTLP_ENDPOINT`` set for the worker, the calls are no-ops.

Metrics
-------

The scheduler refreshes these values every ``status_report_interval_seconds``, samples the event loop lag every second, and exports every ``OTEL_METRIC_EXPORT_INTERVAL``:

- ``scaler.scheduler.tasks``: tasks per ``state``; terminal states count every task that reached them
- ``scaler.scheduler.workers``: connected workers, per ``state``: ``serving``, or ``draining`` once a worker takes no new task
- ``scaler.scheduler.processors``: processors per ``state`` (``busy``, ``idle``, ``suspended``)
- ``scaler.scheduler.clients``: connected clients
- ``scaler.scheduler.objects``: objects the scheduler tracks
- ``scaler.object_storage.bytes``: bytes the object storage server holds
- ``scaler.worker_manager.units``: the units each worker manager reports, per ``state``: ``creating``, ``pending``, ``active``, ``draining``, ``abandoned``, or ``stopping``
- ``scaler.worker.cpu.utilization`` and ``scaler.worker.memory.rss``: CPU in cores and resident memory in bytes of each worker's agent process, with ``scaler.worker.id`` and ``host.name``
- ``scaler.processor.cpu.utilization`` and ``scaler.processor.memory.rss``: the same for each processor, with ``scaler.worker.id`` and ``process.pid``
- These four come from the worker heartbeats ``scaler top`` shows, with one series per worker or processor: 1000 workers of 4 processors each export 4000 series of each processor metric.
- ``scaler.scheduler.event_loop.lag``: how late the scheduler's event loop wakes a sleeping coroutine, in seconds, as a histogram with bucket boundaries from 1 ms to 10 s

The object storage server exports, every ``OTEL_METRIC_EXPORT_INTERVAL``:

- ``scaler.object_storage.requests`` and ``scaler.object_storage.request.bytes``: requests answered, and the object bytes they carried in or out, per ``scaler.object_storage.request`` (``setObject``, ``getObject``, ``deleteObject``, ``duplicateObjectID``, ``infoGetTotal``, ``telemetryGet``)
- ``scaler.object_storage.request.duration``: from a request's arrival to its answer, a wait for an object not set yet included, as a histogram with bucket boundaries from 100 us to 300 s
- ``scaler.object_storage.objects``, ``scaler.object_storage.unique_objects``, and ``scaler.object_storage.bytes``: object IDs the server holds, the distinct payloads behind them, and their bytes
- ``scaler.object_storage.pending_requests`` and ``scaler.object_storage.pending_objects``: get and duplicate requests waiting for an object not set yet, and the distinct objects they wait for
- ``scaler.object_storage.oldest_pending``: seconds the oldest of those requests has waited

Logs
----

- Every process exports the records of the ``scaler`` logger at its configured logging level; the object storage server exports its own log records the same way.
- A record logged while a span is current carries its trace and span ID: the scheduler's and worker's records about a task carry the task's span, and the object storage server's records while it answers a traced request carry that request's span.
- The scheduler's lifecycle records carry an event name, in the OTLP log record's ``event_name`` field, and the IDs involved:

  - ``scaler.worker.connected``, ``scaler.worker.draining``, ``scaler.worker.disconnected`` (with ``scaler.worker.disconnect_reason``)
  - ``scaler.client.connected``, ``scaler.client.disconnected``
