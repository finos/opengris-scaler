Client Submit Tasks
===================

Use :py:func:`~Client.submit()` for one task (function + arguments).
Call ``result()`` to retrieve the value.

``submit(fn, *args, **kwargs)`` runs ``fn(*args, **kwargs)`` on a worker, as ``concurrent.futures.Executor.submit()`` does.
When the arguments do not fit the function, ``result()`` raises the ``TypeError``.

Read the results before the client disconnects, which the end of a ``with Client(...)`` block or of the script does.
Unfinished tasks are cancelled then, and a result that ``result()`` did not fetch yet is lost.

.. literalinclude:: ../../../../examples/simple_client.py
   :language: python

What the example does:

* Starts a local scheduler + workers with ``SchedulerClusterCombo``.
* Connects a client to that scheduler address.
* Calls :py:func:`~Client.submit()` once per task input.
* Resolves each returned future with ``result()`` and aggregates the values.

Use ``submit`` when you need one-off calls or per-task argument differences.

Reusing the same object across tasks
------------------------------------

Each call sends its function and arguments as they are at that moment, as ``ProcessPoolExecutor`` does.
A change between two calls reaches the tasks of the second one, also a change to what the function is bound to.

Every task gets its own copy of an argument, so it can change the argument without another task seeing it.
The same goes for a function that holds data, such as a bound method, a ``functools.partial`` or a callable object.
The tasks that run on the same processor share any other function, and a client argument.

What the client saves:

* One :py:func:`~Client.map()`, :py:func:`~Client.starmap()` or :py:func:`~Client.get()` call serializes an object once, however many of its tasks use it.
* Equal bytes are uploaded once, also when they come from different calls or objects.

Each :py:func:`~Client.submit()` call serializes its function and arguments again, which takes about 0.3 s for 100 MB.
That includes a large global of your script that the function reads.

Sending a heavy object explicitly
---------------------------------

Use :py:func:`~Client.send_object()` for a large object that many tasks only read.
It returns a lightweight reference that you can pass wherever an argument is expected, and saves:

* **Deserialization**: each processor deserializes the object once, and its tasks share it.
  A plain argument is deserialized for every task, and so is a function that holds data.
* **Serialization**: the client serializes the object once.
  A plain argument is serialized again for every :py:func:`~Client.submit()` call.

.. testcode:: python

    import random

    from scaler import Client, SchedulerClusterCombo


    def lookup(heavy_map_ref, index: int):
        return heavy_map_ref[index]


    def main():
        address = "tcp://127.0.0.1:2345"
        cluster = SchedulerClusterCombo(scheduler_address=address, n_workers=3)
        heavy_map = b"1" * 10_000_000
        arguments = [random.randint(0, 100) for _ in range(100)]

        with Client(scheduler_address=address) as client:
            heavy_map_ref = client.send_object(heavy_map, name="heavy_map")
            futures = [client.submit(lookup, heavy_map_ref, i) for i in arguments]
            print([future.result() for future in futures])

        cluster.shutdown()


    if __name__ == "__main__":
        main()

Notes for :py:func:`~Client.send_object()`:

* The payload is serialized and uploaded once; each task then carries only a small reference.
* Do not change the object in a task: the next task on the same processor would see the change.
* Pass the returned reference as a function argument of its own, positional or by keyword.
* Do not nest object references inside other containers (for example lists or dicts).

Task profiling
--------------

Once a task completes, ``profiling_info()`` of its future says what it used:

* ``duration_s``: the runtime in seconds.
* ``cpu_time_s``: the CPU time in seconds.
* ``memory_peak``: the memory growth in bytes. It is sampled every second, so a short task can show 0.

.. code:: python

    from scaler import Client


    def calculate(sec: int):
        return sec * 1


    client = Client(scheduler_address="tcp://127.0.0.1:2345")
    future = client.submit(calculate, 1)
    future.result()

    info = future.profiling_info()
    print(info.duration_s, info.cpu_time_s, info.memory_peak)
