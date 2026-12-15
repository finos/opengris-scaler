Graph Task
==========

Use graph tasks when work has explicit dependencies.
Scaler accepts a `DAG <https://en.wikipedia.org/wiki/Directed_acyclic_graph>`_ and executes nodes in dependency order.

.. literalinclude:: ../../../../examples/graphtask_client.py
   :language: python

What the example does:

* Defines a small dependency graph with constants and function calls.
* Uses :py:func:`~Client.get()` to evaluate graph nodes.
* Requests selected keys and receives a dictionary of computed values.

How ``get()`` reads a graph:

* A tuple that starts with a function is a call. Its other items are the keys whose values the function gets.
* Any other value is data, and stays as it is. Dask replaces a string or a list that names other keys with their values.
* A graph ends as a whole, also with ``block=False``: if one key fails or is cancelled, the unfinished keys end with it.

Choose graph submission when dependency scheduling is part of the problem, not just parallel mapping.
