Task Errors
===========

When a task raises an exception, ``result()`` raises the same one, with its traceback from the worker.
``exception()`` returns it.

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


    with Client(address="tcp://127.0.0.1:2345") as client:
        error = client.submit(parse, "one").exception()
        print(repr(error), error.worker_info.host, error.worker_info.packages["cloudpickle"])

A task that another task submitted keeps the worker that it failed on, also when the outer task lets the error through.

Different Python versions
-------------------------

Scaler runs a task on a worker of any Python version.
Whether that works depends on where its function and the classes of its arguments come from:

* **An installed package**: they are sent by name, so the worker runs its own version of them.
* **Your script or notebook**: they are sent as bytecode, which only works with the same minor version, such as 3.13.
  With another one the process of the task can crash, which raises ``ProcessorDiedError``, or the task can return a wrong result.

To share a scheduler between several Python versions, give the workers a capability such as ``python313`` and submit with it.
See :doc:`capability_allocation_example`.
