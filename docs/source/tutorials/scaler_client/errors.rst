Errors
======

When a task raises an exception, ``result()`` raises the same one, with its traceback from the worker.
``exception()`` returns it.

Scaler has a few errors of its own, which ``scaler`` exports:

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Error
     - Meaning
   * - ``ProcessorDiedError``
     - The process that ran the task died, for example because it used too much memory. The text has its exit code, see :ref:`exit-codes`.
   * - ``DeserializeObjectError``
     - The worker cannot load the function or an argument, for example because it does not have a package that they use.
   * - ``TaskExceptionNotSerializableError``
     - The task raised an exception that the worker cannot send or the client cannot load. The text has its type and text.
   * - ``SchedulerError``
     - The scheduler failed while it handled the task. Its log has the reason.
   * - ``DisconnectedError``
     - The client cannot reach the scheduler or the object storage, or has lost it.
   * - ``ClientQuitError``
     - The client is used after ``disconnect()``, ``shutdown()`` or the end of its ``with`` block.
   * - ``MissingObjectError``
     - A task refers to an object that the client has cleared, or that another client sent.
       Also raised by ``result()`` if the client has cleared a result before it was read.

Losing the cluster
------------------

``DisconnectedError`` names what the client lost, and the reason if there is one:

.. code:: text

    DisconnectedError: scheduler tcp://10.0.0.7:2345 did not answer for 60 seconds

* Every future whose result the client has not read yet raises it, and so does every later ``submit()``, ``map()``, ``starmap()``, ``get()`` and ``send_object()``.
* ``clear()``, ``disconnect()`` and ``shutdown()`` return without an error, and ``shutdown()`` stops nothing.
* That client stays disconnected: create a new one and submit the tasks again.
* ``Client()`` raises ``DisconnectedError`` at once for a scheduler of another major version of Scaler, such as 2.x.
  The client's log then says ``Invalid YMQ magic string received``.
* The scheduler cancels the tasks of a client that it has not heard from for its ``client_timeout_seconds``.
* ``Client(timeout_seconds=...)`` sets how long the scheduler may be silent, also while the client connects to it.
  The default is 60 seconds.
  Connecting stops sooner, after 51 seconds, when YMQ has retried 8 times.

Where a task failed
-------------------

The exception ends with where the task ran, and how that differs from the client:

.. code:: text

    ModuleNotFoundError: No module named 'pyarrow'
    Worker host gpu-workers-7d9f, Python 3.11.15 (client: Python 3.13.14)
    A function or class that the client's script defines needs the same Python minor version.
    Packages that differ, as name (worker version, client version):
      numpy (2.2.6, 2.4.6), pandas (3.0.3, 3.1.2), pyarrow (missing, 26.0.0)
      and 186 more, see error.worker_info.packages

* The host of a worker in Kubernetes is the name of its pod.
* The list names the packages that the process of the task had imported or could not import.
  If that process died, it names the packages that the client had imported.

``worker_info`` of the exception holds the whole list:

* ``host`` and ``python_version``.
* ``packages``: the version of every package that is installed on the worker, by its name in lower case with dashes.
* ``imported_modules``: what the process of the task had imported or could not import, ``None`` if it died.

.. code:: python

    from scaler import Client


    def parse(text: str) -> int:
        return int(text)


    with Client(scheduler_address="tcp://127.0.0.1:2345") as client:
        error = client.submit(parse, "one").exception()
        print(repr(error), error.worker_info.host, error.worker_info.packages["cloudpickle"])

Type checkers do not know this attribute, so typed code reads it with ``getattr(error, "worker_info")``.

A task that another task submitted keeps the worker that it failed on, also when the outer task lets the error through.

.. _exit-codes:

Exit codes of a process that died
---------------------------------

The text of ``ProcessorDiedError`` ends with the exit code of the process that ran the task:

* ``-9 (SIGKILL)``: something killed the process, usually the operating system or Kubernetes because the memory was used up.
* ``-11 (SIGSEGV)`` and ``-6 (SIGABRT)``: native code crashed, such as a C extension.
* ``0`` or a positive number: the task ended the process, for example with ``sys.exit()`` or ``os._exit()``.
  ``ProcessPoolExecutor`` raises the ``SystemExit`` in the script instead, which ends it.

On Windows, a crash has a large positive number, such as ``3221225477`` for an access violation.

Different Python versions
-------------------------

Scaler runs a task on a worker of any Python version.
Whether that works depends on where its function and the classes of its arguments come from:

* **An installed package**: they are sent by name, so the worker runs its own version of them.
* **Your script or notebook**: they are sent as bytecode, which only works with the same minor version, such as 3.13.
  With another one the process of the task can crash, which raises ``ProcessorDiedError``, or the task can return a wrong result.

To share a scheduler between several Python versions, give the workers a capability such as ``python313`` and submit with it.
See :doc:`capability_allocation_example`.
