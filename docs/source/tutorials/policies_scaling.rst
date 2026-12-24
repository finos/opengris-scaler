Scaling Policies
================

Select a scaling policy with ``--scaling-policy`` or ``scaling.policy`` under ``[scheduler]``.
Use ``scaler_scheduler --config config.toml`` for task concurrency and per-manager settings.

Quick Start (copy/paste)
------------------------

The example below starts a scheduler and one native worker manager using the **default** ``vanilla`` scaling policy.

.. tabs::

    .. group-tab:: config.toml

        .. code-block:: toml

            [object_storage_server]
            bind_address = "tcp://127.0.0.1:8517"

            [scheduler]
            bind_address = "tcp://127.0.0.1:8516"
            object_storage_address = "tcp://127.0.0.1:8517"

            [[worker_manager]]
            type = "native"
            scheduler_address = "tcp://127.0.0.1:8516"
            object_storage_address = "tcp://127.0.0.1:8517"
            worker_manager_id = "NAT|default"
            max_task_concurrency = 8

        Run command:

        .. code-block:: bash

            scaler config.toml

    .. group-tab:: command line

        .. code-block:: bash

            scaler_object_storage_server tcp://127.0.0.1:8517 &
            scaler_scheduler tcp://127.0.0.1:8516 \
                --object-storage-address tcp://127.0.0.1:8517 &
            scaler_worker_manager native tcp://127.0.0.1:8516 \
                --object-storage-address tcp://127.0.0.1:8517 \
                --worker-manager-id "NAT|default" \
                --max-task-concurrency 8

Other policy choices for the scheduler above:

.. tabs::

    .. group-tab:: config.toml

        .. code-block:: toml

            [scheduler]
            # Fixed capacity: every worker manager runs its advertised maximum
            scaling.policy = "static"

        .. code-block:: toml

            [scheduler]
            # Capability-aware autoscaling (recommended pair)
            allocation.policy = "capability"
            scaling.policy = "capability"

    .. group-tab:: command line

        .. code-block:: bash

            # Fixed capacity: every worker manager runs its advertised maximum
            scaler_scheduler tcp://127.0.0.1:8516 \
                --object-storage-address tcp://127.0.0.1:8517 \
                --scaling-policy static

            # Capability-aware autoscaling (recommended pair)
            scaler_scheduler tcp://127.0.0.1:8516 \
                --object-storage-address tcp://127.0.0.1:8517 \
                --allocation-policy capability \
                --scaling-policy capability

Scaling
-------

The scaling policy controls how worker capacity grows or shrinks.

* ``static``

  * Requests a fixed task concurrency from each worker manager, whatever the load.
  * ``static`` requests the maximum task concurrency each worker manager advertises.

    * A worker manager started with ``--max-task-concurrency -1`` advertises no maximum: the scheduler sends it no command and logs an error.
      Give it a count in TOML, see `Static counts`_.

  * ``scaling.task_concurrency`` requests the same count from each manager, capped at its maximum.
    A count of ``0`` stops every worker.

* ``vanilla`` (default)

  * General autoscaling for homogeneous clusters.
  * Scale up when ``tasks / workers > 10``.
  * Scale down when ``tasks / workers < 1``.
  * ``workers`` counts active workers only: a draining worker takes no new task.
  * The optional bounds keep each named worker manager within a range, see `Vanilla bounds`_.

* ``capability``

  * Capability-aware autoscaling for heterogeneous clusters.
  * Groups demand by capability and scales per capability group.
  * A worker manager serves a group when it offers every capability the group requires.
  * Scale up when ``tasks / capable_workers > 5``.
  * Scale down when ``tasks / capable_workers < 0.5``.

* ``waterfall``

  * Scales worker managers in priority order, see `Waterfall`_.

Static counts
-------------

Set a count per worker manager under ``scaling.managers``:

.. code-block:: toml

    [scheduler]
    scaling.policy = "static"
    scaling.managers.native-local.task_concurrency = 8
    scaling.managers.ecs-burst.task_concurrency = 0

* Use the exact ``worker_manager_id`` as the key. Quote IDs such as ``"NAT|default"``.
* Each count is capped at the worker manager's heartbeat ``max_task_concurrency``.
* A worker manager without an entry gets its heartbeat's ``max_task_concurrency``, as with plain ``static``.
* Use either ``scaling.task_concurrency`` or ``scaling.managers``, not both.
* A negative count or a repeated ``worker_manager_id`` is refused at startup.

Vanilla bounds
--------------

Set optional bounds per worker manager under ``scaling.managers``:

.. code-block:: toml

    [scheduler]
    scaling.policy = "vanilla"
    scaling.managers.native-local = { min_task_concurrency = 8, max_task_concurrency = 8 }
    scaling.managers.ecs-burst.max_task_concurrency = 100

* The effective cap is the smaller of the configured and advertised limits.
  Omit ``max_task_concurrency`` to keep only the advertised limit.
* The worker manager never gets fewer than its floor, clamped to the effective cap, even with no tasks.
* A worker manager without an entry ranges from ``0`` to its heartbeat's ``max_task_concurrency``.
* A floor above its cap, a negative count, or a repeated ``worker_manager_id`` is refused at startup.

An entry whose floor equals its cap holds a fixed pool next to worker managers that scale.
In the example, ``native-local`` always runs 8 workers, and ``ecs-burst`` scales with the load.
When the load shrinks, ``vanilla`` counts the workers held at other managers' floors as supply.
So a few tasks over an idle fixed pool do not start a worker on ``ecs-burst``.

Notes:

* The desired worker count emitted in ``setDesiredTaskConcurrency`` is capped by each manager heartbeat's ``max_task_concurrency``.
* Threshold values are currently fixed in code.

Waterfall
---------

``waterfall`` scales worker managers in tiers.
Set a priority for each worker manager in TOML.

Waterfall Quick Start (copy/paste)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

This example uses two native worker managers to simulate two tiers.
The scheduler uses the limits advertised by the worker managers.

.. tabs::

    .. group-tab:: config.toml

        .. code-block:: toml

            [object_storage_server]
            bind_address = "tcp://127.0.0.1:8517"

            [scheduler]
            bind_address = "tcp://127.0.0.1:8516"
            object_storage_address = "tcp://127.0.0.1:8517"
            scaling.policy = "waterfall"
            scaling.managers."NAT|local1".priority = 1
            scaling.managers."NAT|burst1".priority = 2

            [[worker_manager]]
            type = "native"
            scheduler_address = "tcp://127.0.0.1:8516"
            object_storage_address = "tcp://127.0.0.1:8517"
            worker_manager_id = "NAT|local1"
            max_task_concurrency = 8

            [[worker_manager]]
            type = "native"
            scheduler_address = "tcp://127.0.0.1:8516"
            object_storage_address = "tcp://127.0.0.1:8517"
            worker_manager_id = "NAT|burst1"
            max_task_concurrency = 50

        Run command:

        .. code-block:: bash

            scaler config.toml

    .. group-tab:: command line

        Save the ``[scheduler]`` section from the ``config.toml`` tab as ``config.toml``.

        .. code-block:: bash

            scaler_object_storage_server tcp://127.0.0.1:8517 &
            scaler_scheduler --config config.toml &
            scaler_worker_manager native tcp://127.0.0.1:8516 \
                --object-storage-address tcp://127.0.0.1:8517 \
                --worker-manager-id "NAT|local1" \
                --max-task-concurrency 8 &
            scaler_worker_manager native tcp://127.0.0.1:8516 \
                --object-storage-address tcp://127.0.0.1:8517 \
                --worker-manager-id "NAT|burst1" \
                --max-task-concurrency 50

Manager settings
~~~~~~~~~~~~~~~~

``scaling.managers`` requires at least one worker manager for waterfall scaling.
Each entry specifies a ``priority`` and optional concurrency bounds.

priority
~~~~~~~~

``priority`` defines tier order for each manager rule.

* Type: integer.
* Smaller number = higher preference.
* ``1`` is preferred before ``2`` for scale-up decisions.
* For scale-down, higher values are reduced before lower values.

Use ``priority`` to encode cost or latency tiers, for example local capacity first and burst capacity second.

worker_manager_id
~~~~~~~~~~~~~~~~~

``worker_manager_id`` binds a rule to a specific connected worker manager.

* Must match the manager heartbeat ID exactly.
* Must be non-empty.
* Must be unique per scheduler.
* Each ID can appear only once in ``scaling.managers``.

If a manager connects without a matching rule, it is ignored by waterfall scaling.

max_task_concurrency
~~~~~~~~~~~~~~~~~~~~

``max_task_concurrency`` defines the rule-level capacity cap for a manager.

* Type: non-negative integer.
* The effective cap is ``min(rule.max_task_concurrency, heartbeat.max_task_concurrency)`` over the finite values.
* A heartbeat ``max_task_concurrency`` of ``-1`` means no limit: an online manager with no effective cap absorbs all
  remaining demand at its priority, while a finite rule cap still caps it.
* A lower-priority manager only scales above its floor after all higher-priority managers reach their effective caps.
* A higher-priority manager only scales down after lower-priority managers are drained to their floors.
* A manager's worker count includes active workers only: a draining worker takes no new task.
* Omitted: the cap is the manager's heartbeat ``max_task_concurrency``.

min_task_concurrency
~~~~~~~~~~~~~~~~~~~~

``min_task_concurrency`` defines the rule-level floor for a manager.

* Type: non-negative integer, at most the rule's ``max_task_concurrency``.
* Omitted: the floor is ``0``.
* The effective floor is ``min(rule.min_task_concurrency, heartbeat.max_task_concurrency)`` for finite heartbeat caps.
* A heartbeat cap of ``-1`` leaves the floor unchanged.
* The manager never gets fewer than its floor, even with no tasks.
* The floor applies to tasks without capabilities only; capability requests stay driven by demand.
* Every floor counts toward the demand first: only demand beyond the sum of the floors fills tiers in priority order.
* A floor on a lower tier keeps that tier warm, and demand it covers starts nothing on a higher tier.

A rule whose floor equals its cap holds a fixed pool, next to tiers that scale on demand:

.. code-block:: toml

    [scheduler]
    scaling.policy = "waterfall"
    scaling.managers.native-local = { priority = 1, max_task_concurrency = 8, min_task_concurrency = 8 }
    scaling.managers.ecs-burst.priority = 2

``native-local`` always runs 8 workers, and only demand beyond them reaches ``ecs-burst``.
To set a floor without a cap, omit ``max_task_concurrency``:
``scaling.managers.orb-warm = { priority = 3, min_task_concurrency = 2 }``.

Behavior and limits
~~~~~~~~~~~~~~~~~~~

* Waterfall does not change the allocation policy. The default is ``even_load``.
  Set ``allocation.policy = "capability"`` under ``[scheduler]`` to match tasks to workers by capability.
* Ratio thresholds are fixed at ``10`` for scale-up and ``1`` for scale-down.
* Threshold values are not runtime-configurable.
