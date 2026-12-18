Disconnect Client
=================

Shows how to disconnect a client session, clear client resources, and optionally stop the cluster.

.. literalinclude:: ../../../../examples/disconnect_client.py
   :language: python

What the example does:

* Starts a local cluster and creates a client.
* Calls :py:func:`~Client.clear()` to cancel unfinished tasks and clear client-owned resources.
* Calls :py:func:`~Client.disconnect()` to close only this client session.

Use ``disconnect`` when you want to close one client without stopping the scheduler.

What happens to the tasks:

* ``clear()`` and ``disconnect()`` cancel every task that has not ended, and delete every result that was not read.
* ``disconnect()`` waits at most 10 seconds until these tasks have stopped. The scheduler cancels the ones that take longer.
* A script that ends without ``disconnect()`` disconnects its clients when it exits.

Shutdown behavior
-----------------

By default, the scheduler runs in protected mode. See :ref:`protected <protected>` for details.

If protected mode is disabled, clients can stop the cluster by calling :py:func:`~Client.shutdown()`.
The scheduler asks every worker manager to drain its workers: each worker finishes its running task and starts none of its queued ones.
The scheduler exits once the last worker manager is gone.
