# observer-pattern

[![Docker](https://img.shields.io/badge/Docker-deploy%2FDockerfile-2496ED?logo=docker&logoColor=white)](deploy/Dockerfile)
[![Apptainer](https://img.shields.io/badge/Apptainer-deploy%2Fapptainer-1D4ED8?logo=linuxcontainers&logoColor=white)](deploy/apptainer/eventforge.def)

Message-driven task execution with pub-sub, executors, work queues and RPC, in the Python package `eventforge`.

`eventforge` is the execution and dispatch layer. Pair it with
[`registry-pattern`](https://github.com/adnanhd/registry-pattern) for the validation and serialization layer:
`registry-pattern` builds JSON-safe envelopes from your domain objects, and `eventforge` ships them across threads,
processes or the network and runs the work on the other end. It also works as a standalone in-process task runner,
which bypasses all transport overhead. `docs/observer-pattern.rst` is the man page, `observer-pattern(7)`; `docs/` holds
the long form.

## Install

The package is not on PyPI; install it from git or from a checkout (Python 3.8 or later):

```bash
pip install git+https://github.com/adnanhd/observer-pattern.git
pip install -e '.[redis]'      # from a checkout, with an extra
make install                   # the man page observer-pattern(7), into ~/.local/share/man/man7 or MAN7DIR
```

The core install pulls only `pydantic` (and `typing-extensions` before Python 3.10). The Memory and TCP transports are
stdlib. The extras `redis`, `nats` and `zenoh` add the broker-backed transports, `logfire` adds Pydantic Logfire
emission, and `dev` and `docs` add the test and docs tooling.

## Usage

Two axes: pub-sub or request-reply, and local or remote.

|                  | local          | remote                          |
|------------------|----------------|---------------------------------|
| **pub-sub**      | `MessageQueue` | `RemoteQueue`                   |
| **request-reply**| `Executor`     | RPC (`RPCServer` / `RPCClient`) |

Publish and subscribe on a topic, and ask a question over the same queue:

```python
from eventforge import MessageQueue

queue = MessageQueue()

@queue.on("events.user")
def handle_event(message):
    print(f"Received: {message.topic} -> {message.payload}")

queue.publish("events.user", {"action": "login", "user": "alice"})
# Received: events.user -> {'action': 'login', 'user': 'alice'}

@queue.on("math.add")
def add_handler(message):
    a, b = message.payload["a"], message.payload["b"]
    queue.reply(message, a + b)

response = queue.request("math.add", {"a": 10, "b": 20}, timeout=5.0)
print(response.payload)  # 30
```

On `MemoryTransport` a subscribed topic may contain `**`, which matches any number of segments (`events.**` gets
`events.user` and `events.user.login`); a single `*` currently matches nothing there.

Run a callable in-process, in `SEQUENTIAL` (inline, the default), `THREAD` or `PROCESS` mode:

```python
from eventforge import Executor, ExecutionMode

def heavy_task(n):
    return sum(range(n))

with Executor(mode=ExecutionMode.THREAD, max_workers=4) as executor:
    task_id = executor.submit(heavy_task, 1_000_000)
    print(executor.result(task_id).value)     # 499999500000
```

Call a method by name, on a server that registered it:

```python
from eventforge import RPCServer, RPCClient

server = RPCServer(queue, service_name="calculator")

@server.register()
def add(a: int, b: int) -> int:
    return a + b

server.serve(blocking=False)
client = RPCClient(queue, service_name="calculator")
print(client.call("add", 10, 20))             # 30
server.stop()
```

Over a TCP transport the same calls reach another process or machine: swapping the transport is a constructor change,
and nothing above it moves.

```python
from eventforge.transports.tcp import TCPServerTransport

transport = TCPServerTransport(host="127.0.0.1", port=9090)
transport.start()
networked = MessageQueue(transport=transport)
```

## API

eventforge is a library with no command, so it has no commands or exit status. The one command line is the worker
entrypoint, `python -m eventforge.worker`, see Deployment.

- Transports: `MemoryTransport(max_queue_size=1000)`, `TCPServerTransport(host, port)` (call `.start()`),
  `TCPClientTransport(host, port)` (call `.connect()`); the extras add `RedisTransport`, `NatsTransport` and
  `ZenohTransport` in `eventforge.transports.redis`, `.nats` and `.zenoh`. All implement the ABC `Transport`: `send`,
  `receive`, `receive_async`, `subscribe`, `unsubscribe`, `close`.
- `MessageQueue(transport=None)`: `publish(topic, payload, **headers)`, `subscribe(topic, handler)`, `on(topic)`,
  `unsubscribe(handler_id)`, `receive(topic, timeout=None)`, `request(topic, payload, timeout=30.0)`,
  `reply(original, payload)`, `close()`.
- `RemoteQueue(node_id, *, local=None)`: `connect(node_id, host, port)`, `disconnect(node_id)`,
  `send(node_id, topic, payload)`, `broadcast(topic, payload)`, `subscribe`, `on`, `peers`, `close()`. It only sends
  to peers it connected to, and receives on its local queue.
- `WorkQueue`: competing consumers with ack, nack and a dead-letter queue, in-process only.
- `Executor(mode=ExecutionMode.SEQUENTIAL, max_workers=4)`: `submit(func, *args)`, `result(task_id, timeout=None)`,
  `map(func, items)`, `start()`, `stop(wait=True)`, and the async variants `submit_async`, `result_async`,
  `map_async`. A `TaskResult` has `.value`, `.error`, `.status` and `.execution_time`.
- `RPCServer(queue, executor=None, service_name="rpc")`: `register(name=None)`, `add_method(name, func)`,
  `serve(blocking=True)`, `stop()`. `RPCClient(queue, service_name="rpc", timeout=30.0)`: `call(method, *args)`.
  `RoundRobinRPCClient([...])` spreads calls over clients, and `with_retry(client, max_retries=3)` retries with backoff.
- `@task(queue=None, topic=None, executor=None, on_execute=None, on_success=None, on_failure=None, on_complete=None,
  publish_result=True, max_instances=None, instance_timeout=None)` composes an `Executor`, an optional `MessageQueue`
  and observers into one callable; `.state` is the `SharedState` across calls and `.pool.stats` the `TaskPool` stats.
- Observers and metering: `Observable`, `Eventful`, `Dispatcher` (`BroadcastDispatcher`, `RoundRobinDispatcher`,
  `ConcurrentDispatcher`, `LeastLoadedDispatcher`), `Meter` (`TimingMeter`, `MemoryMeter`, `CPUMeter`,
  `MetricsMeter`) and `Reporter` (`LoggingReporter`).

## Deployment

A server node runs the generic worker entrypoint against a handler module, and a demander connects with `RPCClient` or
`RoundRobinRPCClient` over the same `service_name`:

```bash
python -m eventforge.worker --import handlers --service math --port 9090
# handlers.py exposes:  HANDLERS = {"compute": compute};  SERVICE_NAME = "math"
docker compose -f deploy/docker-compose.yml up --build      # a whole topology on one machine
```

The module must define a non-empty `HANDLERS` dict of `{name: callable}` and may define `SERVICE_NAME`. This is a
push-only RPC worker pool for a trusted network: client-side load balancing, the demander needs every server address,
and the TCP transport has no auth or TLS. It is not a durable job queue, and the competing-consumer machinery of
`WorkQueue` does not cross containers. The full guide and the `eventforge.worker` contract are in
[`deploy/README.md`](deploy/README.md); `deploy/` also ships a Dockerfile and an Apptainer definition.

## Examples

`examples/` holds runnable scripts: `01_executor_basics.py`, `02_message_queue.py`, `03_observers.py`,
`06_registry_integration.py` (needs registry-pattern), `07_distributed_workers.py` (local worker processes over TCP),
`08_jvp_forward_mode_ad.py`, `09_dp_top_down.py`. `04_task_decorator.py` and `05_full_example.py` call `MetricsMeter()`
without its required `name` and `extract` arguments and stop with a `TypeError`.

## Development

```bash
pip install -e '.[dev]'
pytest
make docs         # write man/observer-pattern.7 and site/observer-pattern/index.html
```

The Redis tests use `fakeredis`; the NATS tests skip unless a server listens on `nats://localhost:4222`. `make lint`
and `make type-check` run ruff and mypy.

## License

MIT
