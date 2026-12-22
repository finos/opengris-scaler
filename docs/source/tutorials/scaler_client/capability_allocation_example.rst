Capability Allocation Example
=============================

Shows how to use capabilities for task routing.

.. literalinclude:: ../../../../examples/task_capabilities.py
   :language: python

What the example does:

* Starts a scheduler with capability-aware allocation policy.
* Adds a worker manager that advertises ``gpu`` capability.
* Submits one task with ``capabilities={"gpu"}`` and another with no capability requirement.

Why this matters:

* Capability constraints route tasks to compatible workers.
* Non-constrained tasks can use general workers, improving cluster utilization.

How tasks and workers are matched:

* The scheduler only looks at capabilities if its allocation policy does, such as ``allocate=capability``. See :doc:`../policy_engine`.
* A worker must offer every capability the task requires.

.. _client-capabilities:

Client capabilities
-------------------

Pass a set of capability names to ``Client`` to apply them to every task it submits.
The client copies the names at construction.
Clients and task submissions accept any ``collections.abc.Set``, including frozen sets and dictionary key views.
Pass ``mapping.keys()`` rather than the dictionary itself.
Each name must contain one or more letters, digits, dots, underscores or hyphens.
A submission's own ``capabilities`` overrides the client's set. Pass ``set()`` to require none.
A client serialized into a task keeps its capabilities.

.. code:: python

    with Client(scheduler_address="tcp://127.0.0.1:2345", capabilities={"gpu"}) as client:
        client.submit(gpu_task, 16.0)  # requires gpu
        client.submit_verbose(cpu_task, args=(16.0,), kwargs={}, capabilities=set())  # requires nothing
