Waterfall Engine
================

``waterfall_v1`` is a rule-based engine for multi-manager deployments.
You define a CSV-like ``policy_content`` where each line is one manager rule.

Quick Start (copy/paste)
------------------------

This example uses two native worker managers to simulate two tiers.

.. tabs::

    .. group-tab:: config.toml

        .. code-block:: toml

            [object_storage_server]
            bind_address = "tcp://127.0.0.1:8517"

            [scheduler]
            bind_address = "tcp://127.0.0.1:8516"
            object_storage_address = "tcp://127.0.0.1:8517"
            policy_engine_type = "waterfall_v1"
            policy_content = """
            #  priority, worker_manager_id, max_task_concurrency
                     1,        NAT|local1,                   8
                     2,        NAT|burst1,                  50
            """

            [[worker_manager]]
            type = "baremetal_native"
            scheduler_address = "tcp://127.0.0.1:8516"
            object_storage_address = "tcp://127.0.0.1:8517"
            worker_manager_id = "NAT|local1"
            max_task_concurrency = 8

            [[worker_manager]]
            type = "baremetal_native"
            scheduler_address = "tcp://127.0.0.1:8516"
            object_storage_address = "tcp://127.0.0.1:8517"
            worker_manager_id = "NAT|burst1"
            max_task_concurrency = 50

        Run command:

        .. code-block:: bash

            scaler config.toml

    .. group-tab:: command line

        .. code-block:: bash

            scaler_object_storage_server tcp://127.0.0.1:8517 &
            scaler_scheduler tcp://127.0.0.1:8516 \
                --object-storage-address tcp://127.0.0.1:8517 \
                --policy-engine-type waterfall_v1 \
                --policy-content $'1,NAT|local1,8\n2,NAT|burst1,50' &
            scaler_worker_manager baremetal_native tcp://127.0.0.1:8516 \
                --object-storage-address tcp://127.0.0.1:8517 \
                --worker-manager-id NAT|local1 \
                --max-task-concurrency 8 &
            scaler_worker_manager baremetal_native tcp://127.0.0.1:8516 \
                --object-storage-address tcp://127.0.0.1:8517 \
                --worker-manager-id NAT|burst1 \
                --max-task-concurrency 50

Policy Content (CSV-like)
-------------------------

``policy_content`` is a newline-separated CSV-like list. Each non-empty line is one rule:

.. code-block:: text

    priority,worker_manager_id[,max_task_concurrency[,min_task_concurrency]]

Example:

.. code-block:: text

    1,NAT|local1,8
    2,NAT|burst1,50

Rules are evaluated as a priority ladder.

* Scale-up goes from smaller ``priority`` values to larger values.
* Scale-down is the reverse, so higher-priority-number tiers drain first.
* Empty or malformed rule lines fail fast.

priority
--------

``priority`` defines tier order for each manager rule.

* Type: integer.
* Smaller number = higher preference.
* ``1`` is preferred before ``2`` for scale-up decisions.
* For scale-down, higher values are reduced before lower values.

Use ``priority`` to encode cost or latency tiers, for example local capacity first and burst capacity second.

worker_manager_id
-----------------

``worker_manager_id`` binds a rule to a specific connected worker manager.

* Must match the manager heartbeat ID exactly.
* Must be non-empty.
* Must be unique per scheduler.
* Each ID can appear only once in ``policy_content``.

If a manager connects without a matching rule, it is ignored by waterfall scaling.

max_task_concurrency
--------------------

``max_task_concurrency`` defines the rule-level capacity cap for a manager.

* Type: integer.
* The effective cap is ``min(rule.max_task_concurrency, heartbeat.max_task_concurrency)`` over the finite values.
* A heartbeat ``max_task_concurrency`` of ``-1`` means no limit: an online manager with no effective cap absorbs all
  remaining demand at its priority, while a finite rule cap still caps it.
* A lower-priority manager only scales above its floor after all higher-priority managers reach their effective caps.
* A higher-priority manager only scales down after lower-priority managers are drained to their floors.
* A manager's worker count includes serving workers only: a draining worker takes no new task.
* Omitted or empty: the cap is the manager's heartbeat ``max_task_concurrency``.

min_task_concurrency
--------------------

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

.. code-block:: text

    #  priority, worker_manager_id, max_task_concurrency, min_task_concurrency
             1,      native-local,                    8,                    8
             2,         ecs-burst,                  100

``native-local`` always runs 8 workers, and only demand beyond them reaches ``ecs-burst``.
To set a floor without a cap, leave the cap column empty: ``3,orb-warm,,2``.

Engine behavior and limits
--------------------------

* Allocation policy is fixed to ``capability``: tasks that declare capabilities are only assigned to workers that
  advertise those capabilities; tasks without capabilities can be assigned to any worker.
* Ratio thresholds are fixed at ``10`` for scale-up and ``1`` for scale-down.
* Threshold values are not runtime-configurable.
