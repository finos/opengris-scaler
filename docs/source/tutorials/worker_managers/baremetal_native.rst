Baremetal Native Worker Manager
===============================

The Baremetal Native worker manager spawns worker subprocesses on the local machine. It is the simplest way to run Scaler across multiple CPU cores and is the recommended starting point for most users.

The scheduler's scaling policy decides how many workers it runs. For a fixed pool, pair it with ``scaling=static``, which always asks for ``--max-task-concurrency`` workers.

Quick Start (Python API)
------------------------

The fastest way to get going is with ``SchedulerClusterCombo``, which starts a scheduler, object storage server, and a worker manager that runs ``n_workers`` workers, in a single Python process:

.. code-block:: python

   from scaler import Client, SchedulerClusterCombo

   def add(a, b):
       return a + b

   if __name__ == "__main__":
       cluster = SchedulerClusterCombo(address="tcp://127.0.0.1:8516", n_workers=4)

       with Client(address="tcp://127.0.0.1:8516") as client:
           future = client.submit(add, 2, 3)
           print(future.result())  # 5

       cluster.shutdown()

``cluster.shutdown()`` drains the workers, then stops the worker manager, then the scheduler. ``drain_timeout_seconds`` takes the values of ``--drain-timeout-seconds`` (see :doc:`common_parameters`): ``-1`` (the default) waits for the running tasks to finish, ``0`` drops them at once.

Quick Start (CLI — Static Scaling)
-----------------------------------

Scaler has three components that must run together: a **scheduler**, **workers**, and your **client** code.

Start the scheduler with ``scaling=static``, then start a worker manager, then submit work from a client.

**Terminal 1 — Object storage server:**

.. code-block:: bash

   scaler_object_storage_server tcp://127.0.0.1:8517

**Terminal 2 — Scheduler:**

.. code-block:: bash

   scaler_scheduler tcp://127.0.0.1:8516 --object-storage-address tcp://127.0.0.1:8517 \
       --policy-content "allocate=even_load; scaling=static"

.. note::
   The scheduler monitor endpoint defaults to scheduler port + 2 (for example, ``tcp://127.0.0.1:8518``), or port 0 when the scheduler binds port 0.

**Terminal 3 — Workers:**

.. code-block:: bash

   scaler_worker_manager baremetal_native tcp://127.0.0.1:8516 --worker-manager-id wm-native --max-task-concurrency 4

**Terminal 4 — Client (save as** ``my_client.py`` **and run** ``python my_client.py`` **):**

.. code-block:: python

   from scaler import Client

   def add(a, b):
       return a + b

   with Client(address="tcp://127.0.0.1:8516") as client:
       future = client.submit(add, 2, 3)
       print(future.result())  # 5

Quick Start (CLI — Elastic Scaling)
------------------------------------

With ``scaling=vanilla``, the scheduler's scaling policy starts and stops workers as the load changes.

**Terminal 1 — Object storage server:**

.. code-block:: bash

   scaler_object_storage_server tcp://127.0.0.1:8517

**Terminal 2 — Scheduler:**

.. code-block:: bash

   scaler_scheduler tcp://127.0.0.1:8516 \
       --object-storage-address tcp://127.0.0.1:8517 \
       --policy-content "allocate=even_load; scaling=vanilla"


**Terminal 3 — Baremetal Native Worker Manager:**

.. code-block:: bash

   scaler_worker_manager baremetal_native tcp://127.0.0.1:8516 \
       --max-task-concurrency 4

**Terminal 4 — Client (save as** ``my_client.py`` **and run** ``python my_client.py`` **):**

.. code-block:: python

   from scaler import Client

   def square(x):
       return x * x

   with Client(address="tcp://127.0.0.1:8516") as client:
       futures = client.map(square, range(100))
       print([f.result() for f in futures])

Or use a TOML configuration file:

.. code-block:: bash

   scaler config.toml

.. code-block:: toml
   :caption: config.toml

   [object_storage_server]
   bind_address = "tcp://127.0.0.1:8517"

   [scheduler]
   bind_address = "tcp://127.0.0.1:8516"
   object_storage_address = "tcp://127.0.0.1:8517"

   [[worker_manager]]
   type = "baremetal_native"
   scheduler_address = "tcp://127.0.0.1:8516"
   worker_manager_id = "NAT|default"
   max_task_concurrency = 4
   logging_level = "INFO"
   task_timeout_seconds = 60

How It Works
------------

The worker manager connects to the scheduler and waits for scaling commands. On every heartbeat the scheduler sends a ``setDesiredTaskConcurrency`` command that declares the desired worker count per capability set. The worker manager spawns worker subprocesses to converge toward that target, and replaces a worker that dies on its own.

A worker that exits tells its manager, which replaces it at once. A worker that is killed or hangs sends nothing, and is replaced once it misses heartbeats for ``--unit-timeout-seconds``.

To shed a worker, the manager drains it: the worker takes no new task, the scheduler takes back its queued tasks, and the worker exits once its running task finishes. With ``--drain-timeout-seconds``, a worker that has not finished in time is terminated, and its task runs again elsewhere; ``0`` starts to terminate a shed worker within a second.

Configuration Reference
------------------------

.. note::
   For a full list of shared parameters, see :doc:`common_parameters`.

Baremetal Native Parameters
~~~~~~~~~~~~~~~~~~~~~~~~~~~

* ``scheduler_address`` (positional, required): Address of the scheduler (e.g., ``tcp://127.0.0.1:8516``).
* ``--max-task-concurrency`` (``-mtc``): Maximum number of worker subprocesses. Set to ``-1`` for no limit (default: number of CPUs − 1).
* ``--num-of-workers`` (``-n``): Alias for ``--max-task-concurrency``.
* ``--preload``: Python module path to preload in each worker before it accepts tasks (e.g., ``my_package.preload``).
* ``--parent-address`` (``-pa``) and ``--unit-id``: Set by a cloud worker manager in the command that starts this one in each resource it provisions. This worker manager then takes its desired task concurrency from that parent instead of the scheduler.

Common Parameters
~~~~~~~~~~~~~~~~~

For networking, worker behavior, logging, and event loop options, see :doc:`common_parameters`.
