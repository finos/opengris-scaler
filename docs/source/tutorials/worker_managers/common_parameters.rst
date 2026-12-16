Common Worker Manager Parameters
================================

All worker managers in Scaler share a set of common configuration parameters. Not every worker manager supports every parameter — specific docs note any differences.

.. note::
    For more details on Scaler configuration, see :doc:`../commands`.

Networking
----------

* ``scheduler_address`` (positional, required): The address of the scheduler (e.g., ``tcp://127.0.0.1:8516``).
* ``--worker-scheduler-address`` (``-wsa``): Scheduler address used by spawned workers. If omitted, it defaults to ``scheduler_address``.
* ``--worker-manager-id`` (``-wmi``, required): A stable identifier for this worker manager instance. Must be unique across all managers connected to the same scheduler. The scheduler uses this ID to associate workers with their manager and to detect duplicate connections.
* ``--max-task-concurrency`` (``-mtc``): Maximum total number of workers that can be active across all spawned instances or containers (default: number of CPUs). Set to ``-1`` for no limit. For worker managers that spawn multi-worker machines (e.g. ORB AWS EC2, AWS Raw ECS, AWS HPC, OCI HPC), the number of instances spawned is ``ceil(max_task_concurrency / workers_per_instance)``, so the actual worker count may exceed ``max_task_concurrency`` by up to ``workers_per_instance - 1`` due to rounding up to the nearest whole instance.

  **Example** — ``--max-task-concurrency 10`` with an EC2 instance type that has 4 vCPUs (e.g. ``c5.xlarge``):

  .. math::

      \lceil 10 / 4 \rceil = 3 \text{ instances} \times 4 \text{ workers} = 12 \text{ workers active}

  The ceiling ensures enough instances are launched to reach at least 10 workers, at the cost of up to 3 extra workers (``4 - 1``).
  A scaling policy's request rounds up to whole instances the same way, so a per-manager ``max_task_concurrency`` bound of a vanilla or waterfall policy can be exceeded by up to ``workers_per_instance - 1``.
* ``--object-storage-address`` (``-osa``): Optional object storage server address override (e.g., ``tcp://127.0.0.1:8517``). If omitted, workers use the address advertised by scheduler heartbeats.
* ``--config`` (``-c``): Path to a TOML configuration file.

Draining and Nesting
--------------------

A new unit says hello to its worker manager and dials the scheduler only once the manager admits it.
A unit shed before its admission, such as one still booting when the desired task concurrency drops, holds no task, so the worker manager destroys it at once.
A worker manager retires an admitted unit by draining it: the unit takes no new task, finishes its running tasks, then exits.
A cloud worker manager runs a native worker manager in each resource it provisions. That child takes its desired task concurrency from its parent instead of the scheduler (see ``--parent-address`` in :doc:`baremetal_native`).

* ``--drain-timeout-seconds`` (``-drt``): Seconds a unit may take to finish its running tasks after it is told to drain, before the worker manager destroys it by force (default: ``-1``).

  * ``-1``: no deadline. The drain runs until the running tasks finish, however long they take. A cloud resource keeps running, and billing, until then.
  * ``0``: the drain ends at once. The worker manager starts to destroy a shed unit within a second, and its running tasks run again elsewhere.
  * A positive number: the drain runs for at most that many seconds. A cloud worker manager passes the same timeout to its child, then waits 31 seconds more for the child to destroy its workers by force before it destroys the resource.
* ``--unit-timeout-seconds`` (``-uts``): Seconds a unit may go without a heartbeat before the worker manager counts it as lost, destroys it by force, and replaces it (default: ``600``). A unit that sends no heartbeat, such as a deadlocked worker or a lost cloud resource, is caught this way. A local worker process that exits, also one that is killed, is replaced at once. A new unit has longer to send its first heartbeat: 60 seconds for a local process, ``--unit-startup-timeout-seconds`` for a cloud resource.

  The same timeout covers the link to the parent: the scheduler, or the parent worker manager. A worker manager that loses that link keeps its units and dials the parent again every second. It drains its units and exits only once it has heard nothing from the parent for that long.
  A scheduler that restarts loses its tasks, which it keeps in memory, and the kept units serve the next scheduler at the same address.
  While the first worker manager is connected, the scheduler refuses another one started with the same ``--worker-manager-id``.
* ``--liveness-file``: Path of a file that the worker manager touches every ``--heartbeat-interval-seconds``.
  Only a worker manager whose event loop runs touches it, so a file that stops changing means the worker manager hangs.
  A Kubernetes liveness probe then restarts the container of a worker manager that hangs:

  .. code:: yaml

      livenessProbe:
        exec:
          command: ["sh", "-c", "test $(( $(date +%s) - $(stat -c %Y /tmp/scaler-alive) )) -lt 60"]
        periodSeconds: 10

* ``--unit-startup-timeout-seconds`` (``-usts``): Seconds a cloud unit (ORB AWS EC2 instance, AWS Raw ECS task, OCI Raw container instance) may take to send its first heartbeat before the worker manager counts it as lost (default: ``600``). Raise it when the units install scaler from source, which builds its C++ dependencies on each unit.
* ``--children-address`` (``-ca``): Address the worker manager binds for its units to dial. Local worker processes default to ``127.0.0.1`` on port 0. On port 0, the units dial the port the OS picked at bind time. ORB AWS EC2, AWS Raw ECS, and OCI Raw require it: each provisioned resource runs a native worker manager that dials this address, so it must be reachable from those resources.
* ``--advertised-children-address`` (``-aca``): ORB AWS EC2, AWS Raw ECS, and OCI Raw only. Address the units dial, written into their start command. Defaults to ``--children-address``. On port 0, the units dial the port ``--children-address`` bound, as with 1:1 NAT such as an EC2 public IP. Set it when the units reach the worker manager through NAT, such as an EC2 public IP that is not on any local interface.

Worker Behavior
---------------

These parameters control individual worker processes started by the worker manager.

* ``--per-worker-task-queue-size`` (``-wtqs``): Task queue size per worker (default: ``1000``).
* ``--heartbeat-interval-seconds`` (``-his``): Interval at which workers send heartbeats to the scheduler in seconds (default: ``2``).
* ``--death-timeout-seconds`` (``-dts``): Seconds before a worker is considered dead if no heartbeat is received (default: ``300``).
* ``--garbage-collect-interval-seconds`` (``-gc``): Interval at which the worker runs garbage collection in seconds (default: ``30``).
* ``--trim-memory-threshold-bytes`` (``-tm``): Threshold for trimming libc's memory in bytes (default: ``1073741824``, i.e., 1 GB).
* ``--hard-processor-suspend`` (``-hps``): When set, suspends worker processors using SIGTSTP instead of a synchronization event.
* ``--io-threads`` (``-it``): Number of IO threads per worker (default: ``1``).
* ``--per-worker-capabilities`` (``-pwc``): Comma-separated list of capabilities (e.g., ``"linux,cpu=4"``).
  Each entry is either a bare capability name (e.g., ``linux``, meaning unlimited) or ``name=integer`` (e.g., ``cpu=4``).
  Capability names must not be empty strings: entries like ``=1`` or a value without an integer after ``=``
  (e.g., ``cpu=``) are rejected.

Logging and Event Loop
----------------------

* ``--event-loop`` (``-el``): Event loop type: ``builtin`` or ``uvloop`` (default: ``builtin``).
* ``--logging-level`` (``-ll``): Logging level: ``DEBUG``, ``INFO``, ``WARNING``, ``ERROR``, ``CRITICAL`` (default: ``WARNING``).
* ``--logging-paths`` (``-lp``): Paths where logs are written. Defaults to ``/dev/stdout``. Multiple paths can be specified.
* ``--logging-config-file`` (``-lcf``): Path to a Python logging configuration file (``.conf`` format).
