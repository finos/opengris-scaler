Client Submit Tasks
===================

Use :py:func:`~Client.submit()` for one task (function + arguments).
Call ``result()`` to retrieve the value.

``submit(fn, *args, **kwargs)`` runs ``fn(*args, **kwargs)`` on a worker, as ``concurrent.futures.Executor.submit()`` does.
When the arguments do not fit the function, ``result()`` raises the ``TypeError``.

Read the results before the client disconnects, which the end of a ``with Client(...)`` block does.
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

When the same Python object is passed to several tasks, Scaler serializes and uploads it only once
and reuses that upload for every task that references it -- whether the tasks come from a single
:py:func:`~Client.map()` / :py:func:`~Client.get()` call or from many separate
:py:func:`~Client.submit()` calls. This happens automatically; no code change is required.

Every task gets its own copy of an argument, so it can change the argument without another task seeing it.
The tasks that run on the same processor share the function, with everything it is bound to, and a client argument.

Two layers cooperate here. A client-side cache keyed by object identity (``id(obj)``) avoids
re-serializing the same object. Identical serialized bytes are uploaded once, also when they come from
different objects.

There is one caveat: if you **mutate an object in place** and submit it again, the identity cache
returns the pre-mutation snapshot and the task receives the stale bytes. Pass ``reserialize=True`` to
re-serialize that call's arguments and refresh the cache:

.. code:: python

    data = load_dataframe()
    client.submit_verbose(train, (data,), {})                    # serialized, uploaded, cached

    data.drop(columns=["unused"], inplace=True)                  # mutated in place
    client.submit_verbose(train, (data,), {}, reserialize=True)  # re-serialized and re-uploaded

``reserialize`` re-serializes the call's arguments but only re-uploads the ones whose content actually
changed -- passing it for an object that turned out not to have changed costs a re-serialization, not a
re-upload.

``reserialize`` is available on :py:func:`~Client.submit_verbose()`, :py:func:`~Client.map()`,
:py:func:`~Client.starmap()` and :py:func:`~Client.get()`. :py:func:`~Client.submit()` forwards its
keyword arguments to your function, so use :py:func:`~Client.submit_verbose()` when you need the
flag. It affects only the objects in that one call; every other cached object is untouched.

Sending a heavy object explicitly
---------------------------------

Use :py:func:`~Client.send_object()` for a large object that many tasks only read.
It returns a lightweight reference that you can pass wherever an argument is expected, and saves:

* **Deserialization**: each processor deserializes the object once, and its tasks share it.
  A plain argument is deserialized for every task.
* **Serialization**: the client serializes the object once.
  The automatic cache cannot do that for built-ins (``bytes``, ``str``, ``list``, ``dict``, ``tuple``) that many
  separate :py:func:`~Client.submit()` calls reuse.

.. testcode:: python

    import random

    from scaler import Client, SchedulerClusterCombo


    def lookup(heavy_map_ref, index: int):
        return heavy_map_ref[index]


    def main():
        address = "tcp://127.0.0.1:2345"
        cluster = SchedulerClusterCombo(address=address, n_workers=3)
        heavy_map = b"1" * 10_000_000
        arguments = [random.randint(0, 100) for _ in range(100)]

        with Client(address=address) as client:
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


    client = Client(address="tcp://127.0.0.1:2345")
    future = client.submit(calculate, 1)
    future.result()

    info = future.profiling_info()
    print(info.duration_s, info.cpu_time_s, info.memory_peak)
