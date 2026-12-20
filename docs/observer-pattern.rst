:title: observer-pattern
:section: 7
:footer: observer-pattern 0.1.0
:header: Miscellaneous Information Manual

NAME
====

observer-pattern - eventforge, message-driven task execution with pub-sub, executors and RPC

SYNOPSIS
========

::

   from eventforge import MessageQueue, WorkQueue, Executor, ExecutionMode
   from eventforge import RPCServer, RPCClient, task

   python -m eventforge.worker --import MODULE --service NAME --port PORT

DESCRIPTION
===========

The repository observer-pattern holds the Python package ``eventforge``, the execution and dispatch layer of the pair
with registry-pattern, which builds JSON-safe envelopes from domain objects, while eventforge ships them across
threads, processes or the network and runs the work at the other end.
It also works alone as an in-process task runner, which bypasses all transport overhead.
The core needs Python 3.8 or later and pydantic, and with it no broker.

The design has two choices.
One is the kind of exchange, pub-sub with no return value, or request-reply with one.
The other is where the other side lives, in this process or in another.

   ============== ==================== ================================
   \              local                remote
   ============== ==================== ================================
   pub-sub        ``MessageQueue``     ``RemoteQueue``
   request-reply  ``Executor``         ``RPCServer`` and ``RPCClient``
   ============== ==================== ================================

A ``Transport`` is where local or remote lives, so the same ``MessageQueue`` runs in this process on ``MemoryTransport``,
or across a network on a TCP transport.
``@task`` composes an ``Executor``, an optional ``MessageQueue`` and observers into one decorated callable.

USAGE
=====

Publish and subscribe on a topic, and ask a question over the same queue::

   from eventforge import MessageQueue

   queue = MessageQueue()

   @queue.on("events.user")
   def handle_event(message):
       print(f"Received: {message.topic} -> {message.payload}")

   queue.publish("events.user", {"action": "login", "user": "alice"})
   # Received: events.user -> {'action': 'login', 'user': 'alice'}

   @queue.on("math.add")
   def add_handler(message):
       queue.reply(message, message.payload["a"] + message.payload["b"])

   print(queue.request("math.add", {"a": 10, "b": 20}, timeout=5.0).payload)    # 30

On ``MemoryTransport`` a topic may hold ``**``, which matches any number of segments; a single ``*`` matches nothing
there.

Run a callable in a thread pool and fetch its result by id::

   from eventforge import Executor, ExecutionMode

   def heavy_task(n):
       return sum(range(n))

   with Executor(mode=ExecutionMode.THREAD, max_workers=4) as executor:
       task_id = executor.submit(heavy_task, 1_000_000)
       print(executor.result(task_id).value)       # 499999500000

``ExecutionMode`` is ``SEQUENTIAL`` (inline, the default), ``THREAD`` (for I/O) or ``PROCESS`` (for CPU-bound work).
A ``TaskResult`` has ``value``, ``error``, ``status`` and ``execution_time``.

Call a method by name, over a queue::

   from eventforge import RPCServer, RPCClient

   server = RPCServer(queue, service_name="calculator")

   @server.register()
   def add(a: int, b: int) -> int:
       return a + b

   server.serve(blocking=False)
   print(RPCClient(queue, service_name="calculator").call("add", 10, 20))    # 30
   server.stop()

Over a TCP-backed queue the same call reaches another process or machine.
``RoundRobinRPCClient`` spreads calls over a pool of clients, and ``with_retry`` adds retries with exponential
backoff.

QUEUES
======

``MessageQueue``
   Topic-keyed pub-sub over one transport, with ``on`` or ``subscribe``, ``publish``, and ``request`` and ``reply``.

``WorkQueue``
   A ``MessageQueue`` that hands each enqueued message to one consumer, with ack and nack, a visibility timeout that
   requeues what is not acked, retries, a ``TOPIC.dead_letter`` topic after ``max_retries``, and ``QueueFullError``
   backpressure.
   It is in-process only.

``RemoteQueue``
   A push-only switchboard across nodes: a node that only sends needs no queue of its own.

TRANSPORTS
==========

``MemoryTransport``
   In-process and thread-safe, the default, with no serialization and no sockets.

``TCPServerTransport(host, port)`` and ``TCPClientTransport(host, port)``
   Length-prefixed JSON over TCP, a 4-byte big-endian length and then the JSON.
   The server is ``start()`` ed and the client ``connect()`` ed.
   There is no authentication and no TLS, so use it on a trusted network.

``RedisTransport``, ``NatsTransport``, ``ZenohTransport``
   Broker-backed pub-sub, imported from ``eventforge.transports.redis``, ``.nats`` and ``.zenoh`` and installed with
   the extras ``redis``, ``nats`` and ``zenoh``.
   A plain ``import eventforge`` never needs them.

A transport implements ``send``, ``receive``, ``receive_async``, ``subscribe``, ``unsubscribe`` and ``close``.

COMMAND
=======

**python -m eventforge.worker --import** *MODULE* **--service** *NAME* **--port** *PORT*
   Runs a worker: it imports *MODULE*, which defines a non-empty ``HANDLERS`` dictionary of names and callables and
   may define ``SERVICE_NAME``, binds a TCP server on *PORT*, builds the queue and the ``RPCServer``, and registers
   every handler.
   A demander connects with ``RPCClient`` or ``RoundRobinRPCClient`` over the same service name.

The pool is for a trusted network and is no durable job queue, since the demander needs every server address, there is no
broker and no discovery, and ``WorkQueue`` does not cross containers.

INSTALLATION
============

::

   pip install .                  # from a checkout of the repository
   pip install -e '.[redis]'      # the same, editable and with an extra

The extras are ``redis``, ``nats``, ``zenoh``, ``logfire``, ``dev`` and ``docs``.
The package is not on PyPI.

EXIT STATUS
===========

``eventforge.worker`` runs until it is stopped.
The library itself has no exit status.

DEVELOPMENT
===========

::

   make test       # pytest on tests/, the page test included
   make docs       # write man/observer-pattern.7 and site/observer-pattern/index.html from docs/observer-pattern.rst
   make install    # man/observer-pattern.7 into PREFIX/share/man/man7, PREFIX being ~/.local unless given
   make sphinx     # the Sphinx pages of docs/ into docs/_build

docs/observer-pattern.rst is the one source of the man page and the site page; pandoc renders both with docs/man.lua and
docs/template.html, and docs/conf.py leaves it out of the Sphinx project.
The Redis tests use ``fakeredis``, and the NATS tests are skipped unless a server listens on ``nats://localhost:4222``.
A test fails when a committed page differs from what ``make docs`` would write.
observer-pattern is a library, so it has no binary of its own and no completions.

SEE ALSO
========

registry-pattern(7)
