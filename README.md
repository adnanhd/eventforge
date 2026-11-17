# eventforge

[![Docker](https://img.shields.io/badge/Docker-deploy%2FDockerfile-2496ED?logo=docker&logoColor=white)](deploy/Dockerfile)
[![Apptainer](https://img.shields.io/badge/Apptainer-deploy%2Fapptainer-1D4ED8?logo=linuxcontainers&logoColor=white)](deploy/apptainer/eventforge.def)

Message-driven task execution with pub-sub, executors, and RPC.

`eventforge` is the **execution / dispatch** layer. Pair it with
[`registry-pattern`](https://github.com/adnanhd/registry-pattern) for the
**validation / serialization** layer:

- `registry-pattern` builds JSON-safe envelopes from your domain objects.
- `eventforge` ships them across threads, processes, or the network and
  runs the work on the other end.

The library is useful as a standalone in-process task runner too -- the
single-process path bypasses all transport overhead.

## Installation

The package is not on PyPI; install it from git or from a checkout
(Python 3.8 or later):

```bash
pip install git+https://github.com/adnanhd/observer-pattern.git
pip install -e '.[redis]'      # from a checkout, with an extra
```

Core install pulls only `pydantic` (+ `typing-extensions` before 3.10). The
Memory and TCP transports are stdlib. Optional extras: `redis`, `nats` and
`zenoh` add the broker-backed transports; `logfire` adds Pydantic Logfire
emission; `dev` and `docs` add the test and docs tooling.

## Concepts

The mental model is a 2x2. One axis is *what kind of exchange* you want;
the other is *where the other side lives*.

- **pub-sub** -- publish / subscribe, fire-and-forget. The sender does not
  get a return value; zero or more subscribers react.
- **request-reply** -- call / register, returns a value. One caller, one
  result.
- **local** -- same process.
- **remote** -- another process or machine, reached over a `Transport`.

|                  | local                  | remote        |
|------------------|------------------------|---------------|
| **pub-sub**      | `MessageQueue`         | `RemoteQueue` |
| **request-reply**| `Executor`             | RPC (`RPCServer` / `RPCClient`) |

`Executor` runs a callable in-process (sequential, thread, or process mode);
RPC (`RPCServer` / `RPCClient`) runs it in another process or machine, called
by name over a `Transport`.

The `Transport` (Memory or TCP) is *where* local-vs-remote actually lives:
the same `MessageQueue` API runs in-process on `MemoryTransport` or across
the network on a TCP transport. `@task` composes an `Executor` + an optional
`MessageQueue` + `Observers` into one decorated callable.

## Transport Layer

A `Transport` is the wire under a `MessageQueue`. Two ship in the core;
three more are available behind optional extras:

- `MemoryTransport` -- in-process, thread-safe, the default. Zero
  serialization, zero sockets.
- `TCPServerTransport(host, port)` / `TCPClientTransport(host, port)` --
  length-prefixed JSON over a TCP socket (`[4-byte big-endian length][JSON]`),
  for cross-process / cross-machine delivery. The server must be
  `.start()`ed; the client must be `.connect()`ed.
- `RedisTransport` -- broker-backed pub/sub over Redis `PUBLISH`/`PSUBSCRIBE`.
  `pip install eventforge[redis]`, then
  `from eventforge.transports.redis import RedisTransport`.
- `NatsTransport` -- broker-backed pub/sub over NATS.
  `pip install eventforge[nats]`, then
  `from eventforge.transports.nats import NatsTransport`.
- `ZenohTransport` -- pub/sub over Eclipse Zenoh (sync, no async bridge).
  `pip install eventforge[zenoh]`, then
  `from eventforge.transports.zenoh import ZenohTransport`.

The optional transports are not imported by `eventforge.transports`, so a
plain `import eventforge` never requires `redis`, `nats` or `zenoh`. They
serialize the same JSON wire as TCP.

All transports implement one small ABC, so they are interchangeable under
`MessageQueue`, `RPCServer`, and `RPCClient`:

```python
class Transport(ABC):
    def send(self, message: Message) -> None: ...
    def receive(self, topic, timeout=None) -> Message | None: ...
    async def receive_async(self, topic, timeout=None) -> Message | None: ...
    def subscribe(self, topic, callback) -> str: ...
    def unsubscribe(self, subscription_id) -> bool: ...
    def close(self) -> None: ...
```

Swapping transports is a constructor change; nothing above the transport
moves:

```python
from eventforge import MessageQueue
from eventforge.transports.tcp import TCPServerTransport

# in-process (default)
local = MessageQueue()

# cross-process: same MessageQueue API, different wire
transport = TCPServerTransport(host="127.0.0.1", port=9090)
transport.start()
networked = MessageQueue(transport=transport)

# broker-backed: same MessageQueue API again
from eventforge.transports.redis import RedisTransport
brokered = MessageQueue(transport=RedisTransport(host="localhost", port=6379))
```

The Redis, NATS and Zenoh transports are exactly this pattern; the
ABC is small enough that adding another (Kafka, ZeroMQ, ...) is just those six
methods -- nothing above the transport needs to know.

## Messaging

Pub-sub: fire-and-forget, no return value.

### MessageQueue (local, one channel)

`MessageQueue` is topic-keyed pub-sub over a single transport. Subscribe
with the `@queue.on(...)` decorator (or `subscribe`), publish with
`publish`. It also supports a request-reply helper (`request` / `reply`)
on top of the same channel.

```python
from eventforge import MessageQueue

queue = MessageQueue()

@queue.on("events.user")
def handle_event(message):
    print(f"Received: {message.topic} -> {message.payload}")

queue.publish("events.user", {"action": "login", "user": "alice"})
# Received: events.user -> {'action': 'login', 'user': 'alice'}

# Request-reply over the same queue
@queue.on("math.add")
def add_handler(message):
    a, b = message.payload["a"], message.payload["b"]
    queue.reply(message, a + b)

response = queue.request("math.add", {"a": 10, "b": 20}, timeout=5.0)
print(response.payload)  # 30
```

On `MemoryTransport` a subscribed topic may contain `**`, which matches any
number of segments (`events.**` gets `events.user` and `events.user.login`);
a single `*` currently matches nothing there. The same queue works across
processes by swapping in a TCP transport (see
[Transport Layer](#transport-layer)).

### WorkQueue (local, competing consumers)

`WorkQueue` is a `MessageQueue` that also hands each enqueued message to
exactly one consumer, with ack / nack, a visibility timeout that requeues
unacked messages, retries, a `{topic}.dead_letter` topic after
`max_retries`, and `QueueFullError` backpressure. It is in-process only.

```python
from eventforge import WorkQueue

wq = WorkQueue(max_retries=3, default_visibility_timeout=30.0)
wq.enqueue("jobs", {"n": 1})
wq.enqueue("jobs", {"n": 2})

msg = wq.dequeue("jobs", timeout=1.0)        # pull one message
print(msg.payload)                            # {'n': 1}
wq.ack(msg.headers["_wq_delivery_id"])        # nack() requeues or dead-letters

# push: consumers in one group share the topic round-robin
wq.consume("jobs", lambda m: wq.ack(m.headers["_wq_delivery_id"]))
print(wq.pending_count("jobs"))               # 0
wq.close()
```

### RemoteQueue (push-only switchboard across nodes)

`RemoteQueue` is a node-addressing layer over `MessageQueue`. It owns one
outbound TCP link per peer and routes `send` / `broadcast` to them; it
receives via an optional `local` MessageQueue (typically TCP-server-backed)
that peers push into. The model is **push-only**: a node sends to a named
peer, and receivers just `subscribe` locally -- there is no reaching into a
peer's private topics (that direction is request-reply; use RPC).

A node needs a `local` queue **only if it receives**. A pure sender does
not.

```python
from eventforge import MessageQueue, RemoteQueue
from eventforge.transports.tcp import TCPServerTransport

# --- Worker: RECEIVES, so it listens on a port and subscribes locally. ---
# (TCPServerTransport must be .start()ed before use.)
worker_srv = TCPServerTransport(host="0.0.0.0", port=9001)
worker_srv.start()
worker = RemoteQueue("worker-1", local=MessageQueue(transport=worker_srv))

@worker.on("work")
def run(msg):
    print(f"worker got: {msg.payload}")

# --- Coordinator: only SENDS, so it needs no local queue at all. ---
coord = RemoteQueue("coordinator")
coord.connect("worker-1", host="127.0.0.1", port=9001)  # own a TCP link by address

coord.send("worker-1", "work", {"task": 42})  # push to one peer
# -> worker got: {'task': 42}

coord.broadcast("work", {"task": 99})          # push to ALL connected peers
print(coord.peers)                             # ['worker-1']
```

To make it bidirectional, give the coordinator a `local` too and have the
worker `send` results back. To *pull* from a peer's topic, use
[Execution / RPC](#execution) instead -- `RemoteQueue` is push-only by
design.

## Execution

Request-reply: one call, one returned value.

### Executor (local)

`Executor` runs a callable in-process. Three modes: `SEQUENTIAL` (run
inline, the default), `THREAD` (thread pool, I/O-bound), `PROCESS` (process
pool, CPU-bound).

`submit` / `result` / `map` expose the `TaskResult`
(`.value` / `.error` / `.status` / `.execution_time`):

```python
from eventforge import Executor, ExecutionMode

def heavy_task(n):
    return sum(range(n))

# Submit a job and fetch its TaskResult by id.
with Executor(mode=ExecutionMode.THREAD, max_workers=4) as executor:
    task_id = executor.submit(heavy_task, 1_000_000)
    result = executor.result(task_id)
    print(result.value)

# Process pool for CPU-bound work, mapped over an iterable.
with Executor(mode=ExecutionMode.PROCESS, max_workers=4) as executor:
    for r in executor.map(heavy_task, [100_000, 200_000, 300_000]):
        print(r.value)
```

`submit` returns a `task_id`; `result(task_id)` blocks for the
`TaskResult`. In `SEQUENTIAL` mode the work runs inline at submit time.
Async variants (`submit_async`, `result_async`, `map_async`) mirror the
sync API.

### RPC (remote)

RPC is request-reply across a queue: `RPCServer` registers methods,
`RPCClient.call(method, *args)` invokes them **by name** and returns the
result. `method` is a name string only -- the callable lives on the server.
Run it over a TCP-backed `MessageQueue` to reach another process or machine;
the client API is identical whether the server is in-process or across the
network.

```python
from eventforge import MessageQueue, RPCServer, RPCClient

queue = MessageQueue()

# Server
server = RPCServer(queue, service_name="calculator")

@server.register()
def add(a: int, b: int) -> int:
    return a + b

@server.register()
def multiply(a: int, b: int) -> int:
    return a * b

server.serve(blocking=False)  # subscribe + return; True blocks the thread

# Client
client = RPCClient(queue, service_name="calculator")
print(client.call("add", 10, 20))   # 30
print(client.multiply(5, 6))        # 30 (dynamic method access)

server.stop()
```

`RoundRobinRPCClient([client1, client2, ...])` spreads `call`s across a
pool of clients (each typically pointed at a different worker); `with_retry`
wraps a client with exponential-backoff retries. Both keep the same
`call(method, *args)` surface.

## Composing with @task

`@task` composes local execution (an `Executor`), an optional `MessageQueue`,
and `Observers` into a single callable that you can invoke directly *or*
trigger by publishing to its topic. The `executor=` parameter (an `Executor`)
picks *how* the body runs in-process -- inline, thread pool, or process pool.
Both invocation paths run the identical lifecycle.

```python
from eventforge import (
    task, MessageQueue, Executor, ExecutionMode, TimingMeter
)

queue = MessageQueue()
executor = Executor(mode=ExecutionMode.THREAD)
timing = TimingMeter()

@task(
    queue=queue,             # pub-sub wiring (subscribe topic + publish result)
    topic="process.data",
    executor=executor,       # the Executor: local thread mode here
    on_execute=[timing],     # observers (cross-cutting)
    on_success=lambda ctx: print(f"Done: {ctx.result}"),
)
def process_data(data):
    return data.upper()

# Direct call -- runs locally through the Executor, returns the result.
result = process_data("hello")   # "HELLO"

# Queue trigger -- same execution path, same observers.
queue.publish("process.data", "world")

print(timing.stats)              # {'value': ..., 'count': 2.0}
```

To run logic remotely, define the function **on the server** (where it runs)
and call it **by name** from a client with RPC. `@task` on the server gives it
observability; the client is a plain `RPCClient.call("name", ...)` with no
`@task` and no stub:

```python
from eventforge import task, MessageQueue, RPCServer, RPCClient, TimingMeter

# SERVER: define once, where it runs; @task adds observers around each call.
@task(on_execute=[TimingMeter()])
def predict(x):
    return x * 2

queue = MessageQueue()
server = RPCServer(queue, service_name="ml")
server.add_method("predict", predict)      # or @server.register("predict")
server.serve(blocking=False)

# CLIENT: plain, no @task, no stub.
client = RPCClient(queue, service_name="ml")
result = client.call("predict", 2)         # 4 -- runs predict ON the server, observers and all
```

So `@task` always runs the body in-process and `executor=` only picks the
in-process mode (inline / thread / process). For remote work, register the
function on an `RPCServer` (or `python -m eventforge.worker`, see
[Deployment](#deployment)) and call it by name. Registering a `@task`
handler keeps its observers running around the on-server execution.

## Observers

Observers are cross-cutting: they measure or log a task without being part
of its logic. Meters attach to a task via `@task(on_execute=[...])`; a
`Reporter` subscribes to the meters' emissions with `@on(MeterCls, "event")`
(`observe` is an alias of `on`; it marks a Reporter method and does not wrap
a plain function).

```python
from eventforge import task, Meter, Reporter, TimingMeter, MetricsMeter, on

timing = TimingMeter(threshold=1.0)                      # alert if > 1s
metrics = MetricsMeter("result", extract=lambda ctx: ctx.result)

@task(on_execute=[timing, metrics])
def my_task(x):
    return x * 2

my_task(21)
my_task(42)

print(timing.stats)   # {'value': ..., 'count': 2.0}   (value = mean elapsed)
print(metrics.stats)  # {'value': 63.0, 'count': 2.0}  (value = mean of 42, 84)

class Totals(Reporter):
    """Sum every measurement any Meter emits."""

    def __init__(self):
        self.total = 0.0
        super().__init__()          # wires the @on methods

    @on(Meter, "measurement")
    def add(self, meter, value, ctx):
        if value is not None:
            self.total += value

totals = Totals()
my_task(1)
print(totals.total)   # elapsed time of the call + its result (2)
```

Built-in observers:

- `Meter` -- base aggregator; `reduction=` picks how observations collapse to
  one `value` (`"mean"` / `"max"` / `"min"` / `"sum"` / `"last"` / `"count"`).
  `stats == {value, count}`. Subclasses pass a default reduction you can override.
- `TimingMeter` -- per-call elapsed time (reduction `"mean"`), threshold alerts
- `MemoryMeter` -- per-call memory delta (reduction `"max"`, i.e. peak)
- `CPUMeter` -- per-call CPU time (reduction `"mean"`)
- `MetricsMeter` -- a number pulled from each result via an extractor fn
- `LoggingReporter` -- structured logging of meter emissions

The core primitive underneath is `Observable` / `Eventful` / `Dispatcher`
(`BroadcastDispatcher`, `RoundRobinDispatcher`, `ConcurrentDispatcher`,
`LeastLoadedDispatcher`) plus `Node` -- see [docs/observers.md](docs/observers.md).
An `Eventful` channel also takes a pydantic `schema` checked on `fire()`,
`DispatchInterceptor`s called before and after each subscriber, and an
`EventfulQoS` (reliable or best-effort delivery, replay of the last N fires
to new subscribers, a deadline between fires). In `eventforge.annotations`,
`Topic` binds an `Annotated` parameter to a topic for `Observable.hook`;
`Shape`, `Dtype`, `Device`, `SameDeviceAs` and `Serialization` are metadata
markers that no eventforge code reads yet.

## Deployment

A *server* node runs the generic worker entrypoint against a handler
module; a *demander* (client) connects with `RPCClient` /
`RoundRobinRPCClient` over the same `service_name` and round-robins across
the server pool.

```bash
python -m eventforge.worker --import handlers --service math --port 9090
# handlers.py exposes:  HANDLERS = {"compute": compute};  SERVICE_NAME = "math"
```

The module must define a non-empty `HANDLERS` dict of `{name: callable}`
(and optionally `SERVICE_NAME`); the entrypoint binds a TCP server, builds
the `MessageQueue` + `RPCServer`, and registers every handler -- no
transport boilerplate.

Run a whole topology on one machine (servers + a demander):

```bash
docker compose -f deploy/docker-compose.yml up --build
```

```
demander  --RPC (JSON/TCP)-->  server1
                          \-->  server2   (round-robin, client-side)
                          \-->  server3
```

**Scope, honestly:** this is a push-only RPC compute-worker pool for a
*trusted* network -- request/response, client-side load balancing (the
demander needs every server address; no broker, no discovery), and the TCP
transport has no auth/TLS. It is **not** a durable job queue: `WorkQueue`'s
competing-consumer / ack-nack / DLQ machinery is in-process only and does
not cross containers. For brokered, durable cross-machine queues use Celery
/ RQ / Dramatiq. eventforge's niche is scaling code *already* on the
eventforge + registry-pattern stack without a second framework. Full guide
and the `eventforge.worker` contract: [`deploy/README.md`](deploy/README.md).
`deploy/` also ships a Dockerfile and an Apptainer definition.

## API Reference

Compact per-type signatures. See `docs/` for full detail.

### Transport

```python
MemoryTransport(max_queue_size=1000)              # in-process (default)
TCPServerTransport(host="127.0.0.1", port=9090)   # call .start()
TCPClientTransport(host="localhost", port=9090)   # call .connect()
# ABC: send / receive / receive_async / subscribe / unsubscribe / close
```

### MessageQueue

```python
queue = MessageQueue(transport=None)              # default MemoryTransport

queue.publish(topic, payload, **headers)          # -> message_id
queue.subscribe(topic, handler)                   # -> handler_id
queue.on(topic)                                   # decorator or on(topic, fn)
queue.unsubscribe(handler_id)                     # -> bool
queue.receive(topic, timeout=None)                # -> Message | None
queue.request(topic, payload, timeout=30.0, **h)  # -> Message | None
queue.reply(original, payload, **headers)         # -> message_id
queue.close()
```

### RemoteQueue

```python
remote = RemoteQueue(node_id, *, local=None)      # local = MessageQueue you receive on

remote.connect(node_id, host, port)               # open + own a TCP link to a peer
remote.disconnect(node_id)                        # -> bool
remote.send(node_id, topic, payload, **headers)   # push to ONE peer -> msg_id
remote.broadcast(topic, payload, **headers)       # push to ALL peers -> {node: msg_id}
remote.subscribe(topic, handler)                  # receive locally -> sub_id
remote.on(topic)                                  # decorator form of subscribe
remote.peers                                      # connected peer node ids
remote.close()
```

### Executor

```python
executor = Executor(mode=ExecutionMode.SEQUENTIAL, max_workers=4)

task_id = executor.submit(func, *args, **kwargs)    # -> task_id
result = executor.result(task_id, timeout=None)     # -> TaskResult
results = executor.map(func, items, timeout=None)   # -> list[TaskResult]
executor.start(); executor.stop(wait=True)          # also a context manager
# ExecutionMode: SEQUENTIAL / THREAD / PROCESS
```

### RPC

```python
# Server
server = RPCServer(queue, executor=None, service_name="rpc")
server.register(name=None)(func)                  # decorator
server.add_method(name, func)
server.serve(blocking=True)                       # blocking=False returns immediately
server.stop()

# Client (call takes a method-name string)
client = RPCClient(queue, service_name="rpc", timeout=30.0)
client.call(method, *args, timeout=None, **kwargs)   # method: name str -> result
client.method_name(*args)                            # dynamic access
RoundRobinRPCClient([client1, client2, ...])         # client-side load balance
with_retry(client, max_retries=3, ...)               # backoff wrapper
```

### Task

```python
@task(
    queue=None,           # MessageQueue for pub-sub integration
    topic=None,           # topic name (defaults to function name)
    executor=None,        # Executor (default) -- how the body runs
                          #   in-process (inline / thread / process)
    on_execute=None,      # list of observers
    on_success=None,      # Callable[[TaskContext], None]
    on_failure=None,      # Callable[[TaskContext], None]
    on_complete=None,     # Callable[[TaskContext], None]
    publish_result=True,  # auto-publish to {topic}.success / {topic}.failure
    max_instances=None,   # concurrency cap (None = unlimited)
    instance_timeout=None,
)
def my_task(x): ...

my_task(21)               # direct call -> result
my_task.state            # SharedState across invocations
my_task.pool.stats       # TaskPool stats when max_instances is set
```

## Examples

`examples/` holds runnable scripts: `01_executor_basics.py`,
`02_message_queue.py`, `03_observers.py`, `06_registry_integration.py`
(needs registry-pattern), `07_distributed_workers.py` (local worker
processes over TCP), `08_jvp_forward_mode_ad.py`, `09_dp_top_down.py`.
`04_task_decorator.py` and `05_full_example.py` call `MetricsMeter()`
without its required `name` and `extract` arguments and stop with a
`TypeError`.

## Tests

```bash
pip install -e '.[dev]'
pytest
```

The Redis tests use `fakeredis`; the NATS tests skip unless a server
listens on `nats://localhost:4222`. `make lint` and `make type-check` run
ruff and mypy.

## License

MIT
