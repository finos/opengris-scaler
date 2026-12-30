Scheduler Policies
==================

**Allocation** assigns tasks to workers.
**Scaling** decides how many workers each worker manager runs.
Choose the policies independently with ``--allocation-policy`` and ``--scaling-policy``.
The scheduler defaults to ``even_load`` allocation and ``vanilla`` scaling.
``SchedulerClusterCombo`` defaults to ``static`` scaling.

Allocation
----------

* ``even_load``

  * Spreads tasks across workers evenly.
  * Best for homogeneous workers where any worker can run any task.

* ``capability``

  * Routes tasks to workers whose capabilities match task requirements.
  * Best for heterogeneous clusters (for example CPU-only + GPU workers).
  * Pair with ``capability`` scaling so scale-up requests are also capability-aware.

Capability routing example:

.. literalinclude:: ../../../examples/task_capabilities.py
   :language: python

Scaling
-------

See :doc:`policies_scaling` for configuration and examples of all four policies.

.. list-table::
   :header-rows: 1
   :widths: 18 28 54

   * - Scaling Policy
     - Description
     - Best For
   * - ``static``, ``vanilla``, ``capability``
     - Fixed capacity or demand-based scaling.
     -
       * One manager or a small manager set
       * Homogeneous workloads: ``even_load + vanilla``
       * Capability-aware workloads: ``capability + capability``
   * - ``waterfall``
     - Priority-based multi-manager scaling.
     -
       * Strict tier preference across managers
       * Cost tiers (local/on-prem first, cloud overflow second)
       * Latency tiers where preferred resources fill first
       * Deterministic scale-up and scale-down order

.. toctree::
   :maxdepth: 1
   :hidden:

   policies_scaling
