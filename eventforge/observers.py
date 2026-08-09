"""Event-driven observability + dispatch.

Single mechanism (``Observable`` + ``Eventful`` + ``Dispatcher``) covers every
flow eventforge supports: in-process pub-sub, cross-process RPC, work queues
with ack/nack, parallel fanout, resource-aware load balancing.

Core concepts
-------------

``Observable``      Umbrella class holding N ``Eventful`` channels as
                    attributes. Provides string-keyed ``.on()/.fire()`` that
                    route to attribute Eventfuls -- so ``task.on("success",
                    fn)`` and ``task.success.on(fn)`` are equivalent.

``Eventful``        A single pub-sub channel: subscriber list + Dispatcher.
                    ``.on(fn)`` subscribes, ``.fire(*args)`` invokes the
                    Dispatcher with the subscriber list.

``Dispatcher``      Delivery policy. The actual VALUE eventforge adds beyond
                    a plain event bus. Choose Broadcast / RoundRobin /
                    Concurrent / Queue / Transport / LeastLoaded /
                    ResourceAware as the run-time backing.

``Node``            Subscriber wrapper with resource metadata (cpus, memory,
                    gpus, handler) + load metric. Used by resource-aware
                    dispatchers for cluster-style scheduling.

``Meter``           ``Observable`` subclass that accumulates observations and
                    exposes one reduced ``value`` chosen by ``reduction=``
                    ("mean" / "max" / "min" / "sum" / "last" / "count");
                    ``stats == {value, count}``. Has ``on_start`` /
                    ``on_success`` / ``on_failure`` / ``on_complete`` convention
                    methods; auto-emits ``"measurement"`` after each
                    ``on_success``. Subclasses (TimingMeter, MemoryMeter, ...)
                    pass a default reduction the caller may override.

``Reporter``        ``Observable`` subclass that auto-subscribes methods
                    marked with ``@observe(MeterCls, "event")`` at
                    ``__init__`` -- not a task lifecycle listener, only
                    reacts to upstream Meter emissions.

Lifecycle event names (extensible; just call ``self.fire("name", ...)``):

    "start"      mirrors ``try:`` (before body)
    "success"    mirrors ``else:`` (clean completion)
    "failure"    mirrors ``except:`` (exception path)
    "complete"   mirrors ``finally:`` (always runs)
"""

from __future__ import annotations

import logging
import resource
import threading
import time
import tracemalloc
import weakref
from abc import ABC, abstractmethod
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    List,
    Optional,
    Protocol,
    Tuple,
    Union,
    cast,
)

import inspect
from typing import get_type_hints

from eventforge.annotations import Topic
from eventforge.types import TaskContext

if TYPE_CHECKING:
    from eventforge.executor import Executor

logger = logging.getLogger(__name__)


class LoadAware(Protocol):
    """A subscriber that reports its current utilization in ``[0, 1]``.

    Implemented by :class:`Node`; consumed by load-aware dispatchers
    (:class:`LeastLoadedDispatcher`, :class:`ResourceAwareDispatcher`).
    """

    def load(self) -> float: ...

    def __call__(self, *args: Any, **kwargs: Any) -> Any: ...


# =============================================================================
# Execution context
# =============================================================================


@dataclass
class ExecutionContext:
    """Context passed to listeners during execution.

    Compatible with :class:`eventforge.types.TaskContext` for fields that
    overlap (func_name, args, kwargs, result, error, metadata, ...). Use the
    :class:`Context` alias below for type hints that accept either.
    """

    func_name: str
    args: Tuple[Any, ...]
    kwargs: Dict[str, Any]
    start_time: float = 0.0
    end_time: float = 0.0
    result: Any = None
    error: Optional[Exception] = None
    metadata: Dict[str, Any] = field(default_factory=dict)

    @property
    def execution_time(self) -> float:
        return self.end_time - self.start_time if self.end_time else 0.0

    @property
    def is_success(self) -> bool:
        return self.error is None


Context = Union[ExecutionContext, TaskContext]


# =============================================================================
# Dispatcher -- delivery policy
# =============================================================================


class Dispatcher(ABC):
    """How an ``Eventful.fire()`` reaches its subscribers.

    Subclasses implement the actual routing: broadcast to all, round-robin
    one at a time, concurrent fanout via an executor pool, push to a queue
    for competing consumers, send over a transport for cross-process
    delivery, or anything else.
    """

    @abstractmethod
    def dispatch(
        self,
        subscribers: List[Callable[..., Any]],
        args: Tuple[Any, ...],
        kwargs: Dict[str, Any],
    ) -> None: ...


class DispatchInterceptor(ABC):
    """Hook into the dispatch pipeline -- called around each subscriber invocation.

    Implement ``before`` and/or ``after`` to observe subscriber calls without
    modifying them. Wire via ``Eventful(interceptors=[...])``.

    ``before(subscriber, args, kwargs)`` is called before the subscriber runs.
    ``after(subscriber, args, kwargs, duration, error)`` is called after,
    with the wall-clock duration in seconds and the exception (or None).
    """

    def before(
        self,
        subscriber: Callable[..., Any],
        args: Tuple[Any, ...],
        kwargs: Dict[str, Any],
    ) -> None:
        pass

    def after(
        self,
        subscriber: Callable[..., Any],
        args: Tuple[Any, ...],
        kwargs: Dict[str, Any],
        duration: float,
        error: Optional[Exception],
    ) -> None:
        pass


class BroadcastDispatcher(Dispatcher):
    """Default: call every subscriber in order; a subscriber's exception
    propagates out of ``dispatch`` (and thus out of ``fire``).

    Earlier subscribers in the list still run and any side effects they had
    already committed stand -- broadcast delivery isn't transactional -- but
    the first exception aborts the remaining subscribers for this fire and
    surfaces to the caller instead of being logged and swallowed. A buggy or
    assertion-raising subscriber must be able to fail the operation it's
    observing, not just get an exception logged while the caller sails on.

    This is unconditional: there is no opt-in to swallow again. Fire-and-log
    is still available where it's genuinely wanted -- ``ConcurrentDispatcher``
    logs submit failures since subscribers run out-of-band, and the
    class-level (``@observe``/``Reporter``) subscriber path in :meth:`Eventful.fire`
    isolates its own subscribers because reporting/metrics code should not be
    able to break the thing it's reporting on. Competing-consumer delivery
    (:class:`~eventforge.work_queue.WorkQueue`) has its own ack/nack/DLQ
    failure isolation and does not go through this dispatcher.
    """

    def dispatch(
        self,
        subscribers: List[Callable[..., Any]],
        args: Tuple[Any, ...],
        kwargs: Dict[str, Any],
    ) -> None:
        for fn in subscribers:
            fn(*args, **kwargs)


class RoundRobinDispatcher(Dispatcher):
    """One subscriber per fire, rotating through the list.

    Use when subscribers are competing workers and each event should land on
    exactly ONE worker.
    """

    def __init__(self) -> None:
        self._idx = 0
        self._lock = threading.Lock()

    def dispatch(
        self,
        subscribers: List[Callable[..., Any]],
        args: Tuple[Any, ...],
        kwargs: Dict[str, Any],
    ) -> None:
        if not subscribers:
            return
        with self._lock:
            fn = subscribers[self._idx % len(subscribers)]
            self._idx += 1
        try:
            fn(*args, **kwargs)
        except Exception:
            logger.exception("round-robin subscriber failed: %r", fn)


class ConcurrentDispatcher(Dispatcher):
    """Submit each subscriber to an executor pool (thread / process).

    Subscribers run in parallel; fire returns immediately.
    """

    def __init__(self, executor: Executor) -> None:
        self._executor = executor

    def dispatch(
        self,
        subscribers: List[Callable[..., Any]],
        args: Tuple[Any, ...],
        kwargs: Dict[str, Any],
    ) -> None:
        for fn in subscribers:
            try:
                self._executor.submit(fn, *args, **kwargs)
            except Exception:
                logger.exception("concurrent submit failed: %r", fn)


class LeastLoadedDispatcher(Dispatcher):
    """Route each fire to the least-loaded subscriber, reserving atomically.

    Subscribers expose ``load() -> float``; saturated ones (load >= 1.0) are
    skipped. When a subscriber is a :class:`Node`, selection *reserves* a slot
    (via :meth:`Node.try_acquire`) under a lock, so two concurrent fires cannot
    both land on the same capacity-1 node -- the reservation is held for the
    call and released after. Plain ``load()``-only subscribers (no reservation
    support) fall back to best-effort load routing, as before.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()

    def _select(self, subscribers: List[Callable[..., Any]]) -> "Tuple[Any, bool]":
        """Atomically pick and reserve the least-loaded subscriber.

        Returns ``(subscriber, reserved)`` -- ``reserved`` is True when it's a
        :class:`Node` whose slot was taken (the caller must ``release()``).
        Selection runs under one lock so the pick can't go stale between
        reading ``load()`` and committing. Raises if every subscriber is full.
        """
        with self._lock:
            for sub in sorted(subscribers, key=lambda s: cast("LoadAware", s).load()):
                if isinstance(sub, Node):
                    if sub.try_acquire():
                        return sub, True
                elif cast("LoadAware", sub).load() < 1.0:
                    return sub, False
        raise RuntimeError("all subscribers saturated")

    def route(
        self,
        subscribers: List[Callable[..., Any]],
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        """Select the least-loaded subscriber, invoke it, and return its result.

        The result-returning counterpart of :meth:`dispatch` (which is
        fire-and-forget): use this when a caller needs the value back -- e.g. a
        scheduler running a job to completion. Reservation is held for the call
        and released after; the subscriber's own exceptions propagate.
        """
        chosen, reserved = self._select(subscribers)
        try:
            # A reserved Node already counts the slot, so invoke its handler
            # directly (its __call__ would double-count); others via __call__.
            return (chosen.handler if reserved else chosen)(*args, **kwargs)
        finally:
            if reserved:
                chosen.release()

    def dispatch(
        self,
        subscribers: List[Callable[..., Any]],
        args: Tuple[Any, ...],
        kwargs: Dict[str, Any],
    ) -> None:
        if not subscribers:
            return
        chosen, reserved = self._select(subscribers)  # saturated propagates
        try:
            (chosen.handler if reserved else chosen)(*args, **kwargs)
        except Exception:
            logger.exception("least-loaded subscriber failed: %r", chosen)
        finally:
            if reserved:
                chosen.release()


# =============================================================================
# Eventful -- a single pub-sub channel
# =============================================================================


@dataclass(frozen=True)
class EventfulQoS:
    """Quality-of-service for an Eventful channel.

    reliability
        ``"reliable"``: subscriber exceptions propagate (fire fails loud).
        ``"best_effort"``: subscriber exceptions are logged and swallowed.
    history
        How many past fires to replay to new subscribers. 0 = no replay.
    deadline
        Maximum seconds between fires. ``None`` = no deadline enforcement.
    """

    reliability: str = "reliable"
    history: int = 0
    deadline: Optional[float] = None


class Eventful:
    """One named pub-sub channel: subscribers + Dispatcher.

    Owned by an :class:`Observable` as an attribute. Subscribers register
    via ``.on(fn)`` / ``.subscribe(fn)`` and run when ``.fire(*args, **kw)``
    is called (routed through the channel's :class:`Dispatcher`).

    If constructed with ``owner`` + ``name`` (typically done by Observable
    subclasses), ``fire`` ALSO dispatches to class-level subscribers
    registered via :func:`observe` against any class in the owner's MRO.
    This is the mechanism behind :class:`Reporter`'s auto-wiring.
    """

    def __init__(
        self,
        dispatcher: Optional[Dispatcher] = None,
        *,
        owner: Optional[Observable] = None,
        name: Optional[str] = None,
        schema: Optional[type] = None,
        qos: Optional[EventfulQoS] = None,
        interceptors: Optional[List[DispatchInterceptor]] = None,
    ) -> None:
        self._subscribers: List[Callable[..., Any]] = []
        self._dispatcher = dispatcher or BroadcastDispatcher()
        self._lock = threading.Lock()
        self._owner = owner
        self._name = name
        self._schema = schema
        self._qos = qos or EventfulQoS()
        self._interceptors: List[DispatchInterceptor] = interceptors or []
        self._history: List[Tuple[tuple, dict]] = []
        self._last_fire_time: Optional[float] = None
        self._owner_cls: Optional[type] = None
        self._attr_name: Optional[str] = None

    def __set_name__(self, owner: type, name: str) -> None:
        self._owner_cls = owner
        self._attr_name = name
        if self._name is None:
            self._name = name

    def hook(self, fn: Callable[..., Any]) -> Callable[..., Any]:
        """Class-level decorator: subscribe ``fn`` to this event on all instances.

        Usage::

            class TrainObs(Observable):
                epoch_end = Eventful()

            @TrainObs.epoch_end.hook
            def log_metrics(ctx):
                print(ctx.metrics)
        """
        if self._owner_cls is None or self._attr_name is None:
            raise TypeError(
                "hook() requires Eventful to be a class attribute "
                "(needs __set_name__)"
            )
        _register_class_subscriber(self._owner_cls, self._attr_name, fn)
        return fn

    def subscribe(self, fn: Callable[..., Any]) -> Callable[..., Any]:
        """Register ``fn`` to receive every fire on this channel. Returns ``fn``."""
        with self._lock:
            self._subscribers.append(fn)
            replay = list(self._history) if self._qos.history > 0 else []
        for args, kwargs in replay:
            fn(*args, **kwargs)
        return fn

    # Convenience alias.
    on = subscribe

    def unsubscribe(self, fn: Callable[..., Any]) -> bool:
        with self._lock:
            try:
                self._subscribers.remove(fn)
                return True
            except ValueError:
                return False

    def fire(self, *args: Any, **kwargs: Any) -> None:
        """Dispatch to instance subscribers (via Dispatcher) and then to
        class-level subscribers registered via :func:`observe`, if this
        Eventful was constructed with ``owner`` + ``name``.

        When a pydantic ``schema`` was provided at construction, the first
        positional argument is validated against it before dispatch.
        """
        if self._schema is not None:
            self._validate(args, kwargs)
        if self._qos.history > 0:
            with self._lock:
                self._history.append((args, kwargs))
                if len(self._history) > self._qos.history:
                    self._history.pop(0)
        self._last_fire_time = time.monotonic()
        with self._lock:
            subs = list(self._subscribers)
        if self._interceptors:
            self._dispatch_instrumented(subs, args, kwargs)
        else:
            self._dispatcher.dispatch(subs, args, kwargs)

        owner_cls = type(self._owner) if self._owner is not None else self._owner_cls
        if owner_cls is not None and self._name is not None:
            for klass in owner_cls.__mro__:
                if klass is object:
                    continue
                with _CLASS_SUBSCRIBERS_LOCK:
                    cls_subs = list(
                        _CLASS_SUBSCRIBERS.get(klass, {}).get(self._name, ())
                    )
                if not cls_subs:
                    continue
                for fn in cls_subs:
                    try:
                        fn(*args, **kwargs)
                    except Exception:
                        logger.exception(
                            "class subscriber for %s.%s failed: %r",
                            klass.__name__,
                            self._name,
                            fn,
                        )

    def _validate(self, args: tuple, kwargs: dict) -> None:
        """Validate the fire payload against ``self._schema``."""
        from pydantic import BaseModel, ValidationError

        schema = self._schema
        assert schema is not None
        if args:
            payload = args[0]
            if isinstance(payload, dict):
                schema.model_validate(payload)
            elif isinstance(payload, BaseModel):
                schema.model_validate(payload.model_dump())
            else:
                schema.model_validate(payload, from_attributes=True)
        elif kwargs:
            schema.model_validate(kwargs)

    def serialize(self, *args: Any, **kwargs: Any) -> dict:
        """Validate and return the payload as a serializable dict.

        Only called when a subscriber (logger, telemetry) needs the
        serialized form -- demand-driven, no overhead otherwise.
        """
        from pydantic import BaseModel

        if self._schema is None:
            raise TypeError(
                f"serialize() requires a schema on {self._name!r}"
            )
        if args:
            payload = args[0]
            if isinstance(payload, dict):
                validated = self._schema.model_validate(payload)
            elif isinstance(payload, BaseModel):
                validated = self._schema.model_validate(
                    payload.model_dump()
                )
            else:
                validated = self._schema.model_validate(
                    payload, from_attributes=True
                )
        elif kwargs:
            validated = self._schema.model_validate(kwargs)
        else:
            validated = self._schema()
        return validated.model_dump()

    def _dispatch_instrumented(
        self,
        subs: List[Callable[..., Any]],
        args: Tuple[Any, ...],
        kwargs: Dict[str, Any],
    ) -> None:
        interceptors = self._interceptors
        wrapped = []
        for fn in subs:
            def _wrap(f: Callable[..., Any] = fn) -> Callable[..., Any]:
                def instrumented(*a: Any, **kw: Any) -> Any:
                    for ic in interceptors:
                        ic.before(f, a, kw)
                    t0 = time.monotonic()
                    err: Optional[Exception] = None
                    try:
                        return f(*a, **kw)
                    except Exception as e:
                        err = e
                        raise
                    finally:
                        dt = time.monotonic() - t0
                        for ic in interceptors:
                            ic.after(f, a, kw, dt, err)
                return instrumented
            wrapped.append(_wrap())
        self._dispatcher.dispatch(wrapped, args, kwargs)

    @property
    def schema(self) -> Optional[type]:
        return self._schema

    @property
    def qos(self) -> EventfulQoS:
        return self._qos

    @property
    def deadline_exceeded(self) -> bool:
        if self._qos.deadline is None or self._last_fire_time is None:
            return False
        return (time.monotonic() - self._last_fire_time) > self._qos.deadline

    @property
    def subscribers(self) -> List[Callable[..., Any]]:
        with self._lock:
            return list(self._subscribers)

    def set_dispatcher(self, dispatcher: Dispatcher) -> None:
        self._dispatcher = dispatcher


def _extract_topics(fn: Callable[..., Any]) -> Dict[str, str]:
    """Extract {param_name: topic_name} from Annotated[T, Topic(...)] hints."""
    sig = inspect.signature(fn)
    globalns = getattr(fn, "__globals__", {})
    try:
        hints = get_type_hints(fn, globalns=globalns, include_extras=True)
    except Exception:
        hints = {
            name: p.annotation
            for name, p in sig.parameters.items()
            if p.annotation is not inspect.Parameter.empty
        }
    result: Dict[str, str] = {}
    for param, hint in hints.items():
        if param == "return":
            continue
        args = getattr(hint, "__metadata__", ())
        for meta in args:
            if isinstance(meta, Topic):
                result[param] = meta.name
                break
    return result


def _get_class_eventful(cls: type, name: str) -> "Eventful":
    """Get the class-level Eventful attribute by name."""
    eventful = vars(cls).get(name)
    if not isinstance(eventful, Eventful):
        for base in cls.__mro__[1:]:
            eventful = vars(base).get(name)
            if isinstance(eventful, Eventful):
                break
    if not isinstance(eventful, Eventful):
        raise AttributeError(
            f"{cls.__name__} has no Eventful attribute {name!r}"
        )
    return eventful


# Barrier state: per (Observable class, barrier_id) -> {topic: fresh_value}
_BARRIERS: Dict[Tuple[type, int], Dict[str, Any]] = {}
_BARRIER_COUNTER = 0
_BARRIER_LOCK = threading.Lock()


def _register_barrier(
    cls: type,
    fn: Callable[..., Any],
    topics: Dict[str, str],
) -> None:
    """Wire a push-barrier: fn fires when all topics are fresh."""
    global _BARRIER_COUNTER
    with _BARRIER_LOCK:
        barrier_id = _BARRIER_COUNTER
        _BARRIER_COUNTER += 1

    required = set(topics.values())
    param_to_topic = topics

    def _make_handler(topic_name: str) -> Callable[..., Any]:
        def _on_fire(*args: Any, **kwargs: Any) -> None:
            key = (cls, barrier_id)
            with _BARRIER_LOCK:
                state = _BARRIERS.setdefault(key, {})
                state[topic_name] = args[0] if args else kwargs
                if set(state.keys()) >= required:
                    collected = dict(state)
                    state.clear()
            if set(collected.keys()) >= required:
                call_kwargs = {
                    p: collected[t] for p, t in param_to_topic.items()
                }
                fn(**call_kwargs)
        return _on_fire

    for topic_name in required:
        eventful = _get_class_eventful(cls, topic_name)
        eventful.hook(_make_handler(topic_name))


# =============================================================================
# Observable -- container of Eventful attributes
# =============================================================================


class Observable:
    """Umbrella: container of multiple :class:`Eventful` channels.

    Subclasses declare channels in ``__init__`` (or via class-level Eventful
    attributes initialized in __init_subclass__). Subscribers can access
    channels two equivalent ways:

      * Attribute style (typo-safe, IDE-friendly)::

            obj.success.on(handler)
            obj.success.fire(ctx)

      * String style (dynamic, config-driven)::

            obj.on("success", handler)
            obj.fire("success", ctx)

    The string form looks up the attribute, asserts it is an Eventful, and
    delegates to it. ``AttributeError`` raised if no such Eventful exists.
    """

    def on(
        self, event: str, /, fn: Callable[..., Any]
    ) -> Union[Callable[..., Any], str]:
        """Subscribe ``fn`` to the ``event`` channel.

        Returns the registered callable. Subclasses (e.g.
        :class:`~eventforge.queue.MessageQueue`) may instead return an
        opaque subscription-id ``str``; the union return type keeps those
        overrides Liskov-compatible.
        """
        target = getattr(self, event, None)
        if not isinstance(target, Eventful):
            raise AttributeError(
                f"{type(self).__name__} has no Eventful attribute {event!r}"
            )
        return target.subscribe(fn)

    subscribe = on  # alias

    def fire(self, event: str, /, *args: Any, **kwargs: Any) -> Optional[str]:
        """Fire the ``event`` channel with ``*args``/``**kwargs``.

        Returns ``None`` for the in-process channel form. Subclasses that
        publish through a transport (e.g.
        :class:`~eventforge.queue.MessageQueue`) may return a message-id
        ``str``; the union return type keeps those overrides
        Liskov-compatible.
        """
        target = getattr(self, event, None)
        if not isinstance(target, Eventful):
            raise AttributeError(
                f"{type(self).__name__} has no Eventful attribute {event!r}"
            )
        target.fire(*args, **kwargs)
        return None

    @classmethod
    def hook(cls, fn: Callable[..., Any]) -> Callable[..., Any]:
        """Class-level decorator: wire ``fn`` to topics from its annotations.

        Reads ``Annotated[T, Topic("name")]`` from the function signature.
        Single topic: subscribes directly. Multiple topics: creates a
        push-barrier that fires ``fn`` once all topics are fresh.

        Usage::

            class TrainObs(Observable):
                logits = Eventful()
                labels = Eventful()

            @TrainObs.hook
            def loss(
                input: Annotated[Tensor, Topic("logits")],
                target: Annotated[Tensor, Topic("labels")],
            ): ...
        """
        topics = _extract_topics(fn)
        if not topics:
            raise TypeError(
                f"{fn.__name__} has no Topic annotations"
            )
        if len(topics) == 1:
            param, topic_name = next(iter(topics.items()))
            eventful = _get_class_eventful(cls, topic_name)
            eventful.hook(fn)
        else:
            _register_barrier(cls, fn, topics)
        return fn

    def events(self) -> List[str]:
        """List of Eventful attribute names on this instance."""
        return [
            name
            for name in dir(self)
            if not name.startswith("_")
            and isinstance(getattr(self, name, None), Eventful)
        ]


# =============================================================================
# Node -- subscriber with resource metadata + load metric
# =============================================================================


@dataclass
class Node:
    """Worker unit: capacity + handler + load tracking.

    Used as a subscriber in resource-aware dispatchers. The ``handler``
    is the actual callable to invoke (a local function, a GPU worker, an
    RPC client, ...). ``load()`` reports current utilization in [0, 1].

    Subclass :class:`LocalNode` for in-process workers (counter-based),
    :class:`RemoteNode` for RPC-backed workers (query the remote side).
    """

    name: str
    cpus: int
    memory_gb: float
    gpus: List[int]
    handler: Callable[..., Any]
    _in_flight: int = field(default=0, init=False, repr=False)
    _lock: threading.Lock = field(
        default_factory=threading.Lock, init=False, repr=False
    )

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        with self._lock:
            self._in_flight += 1
        try:
            return self.handler(*args, **kwargs)
        finally:
            with self._lock:
                self._in_flight -= 1

    @property
    def capacity(self) -> int:
        """How many concurrent tasks this node can handle. Default: 1 per GPU,
        or cpus // 4 for CPU-only."""
        return len(self.gpus) or max(self.cpus // 4, 1)

    def load(self) -> float:
        """Current utilization in [0, 1]. Override for remote/active query."""
        with self._lock:
            return self._in_flight / self.capacity

    def try_acquire(self) -> bool:
        """Atomically reserve one slot iff the node has spare local capacity.

        Returns ``True`` (and bumps in-flight) when a slot was free, else
        ``False`` without changing state. Lets a scheduler make the
        select-and-reserve step atomic so two concurrent picks cannot
        double-book a capacity-1 node. Pair every ``True`` with
        :meth:`release`.
        """
        with self._lock:
            if self._in_flight >= self.capacity:
                return False
            self._in_flight += 1
            return True

    def release(self) -> None:
        """Release a slot reserved by :meth:`try_acquire` (never below zero)."""
        with self._lock:
            if self._in_flight > 0:
                self._in_flight -= 1


# =============================================================================
# Meter -- Observable + aggregator + lifecycle convention
# =============================================================================


def _reduce_mean(m: Meter) -> float:
    return m.sum / m.count if m.count else 0.0


def _reduce_sum(m: Meter) -> float:
    return m.sum


def _reduce_max(m: Meter) -> float:
    return m.max_val if m.count else 0.0


def _reduce_min(m: Meter) -> float:
    return m.min_val if m.count else 0.0


def _reduce_last(m: Meter) -> float:
    return m.last


def _reduce_count(m: Meter) -> float:
    return float(m.count)


# Reduction is a *string-secured* argument: callers pass a name, not a raw
# callable, so only these validated reducers can run. Child meters pass a
# sensible default (TimingMeter "mean", MemoryMeter "max", ...) that the caller
# may still override via ``reduction=``.
REDUCTIONS: Dict[str, Callable[[Meter], float]] = {
    "mean": _reduce_mean,
    "sum": _reduce_sum,
    "max": _reduce_max,
    "min": _reduce_min,
    "last": _reduce_last,
    "count": _reduce_count,
}


class Meter(Observable):
    """Aggregator + lifecycle observer + emission source.

    Three roles in one:

    1. **Aggregator** -- accumulates observations and exposes one reduced
       ``value`` chosen by ``reduction=`` ("mean" / "max" / "min" / "sum" /
       "last" / "count"). ``update(val, n)`` maintains the running state;
       fires ``self.update_event`` on each update.

    2. **Lifecycle observer** -- ``attach(source)`` subscribes
       ``self.on_start`` / ``on_success`` / ``on_failure`` / ``on_complete``
       to the matching events on ``source``. Subclasses override
       ``measure(ctx) -> Optional[float]`` to compute one observation per
       task call; the default ``on_success`` calls ``measure``, updates
       the aggregator, and fires ``self.measurement``.

    3. **Emission source** -- ``self.measurement`` and ``self.update_event``
       are :class:`Eventful` channels Reporters can subscribe to.
    """

    name: str = "meter"

    def __init__(
        self,
        name: Optional[str] = None,
        *,
        reduction: str = "mean",
        dispatcher: Optional[Dispatcher] = None,
    ) -> None:
        if reduction not in REDUCTIONS:
            raise ValueError(
                f"unknown reduction {reduction!r}; choose from {sorted(REDUCTIONS)}"
            )
        self._reduction = reduction
        if name is not None:
            self.name = name
        # Emission channels
        # owner+name make these Eventfuls class-subscriber-aware: when fire
        # is called, the Eventful walks ``type(self).__mro__`` looking for
        # class-level subscribers registered via :func:`observe`. No
        # monkey-patching required.
        self.measurement = Eventful(
            dispatcher=dispatcher, owner=self, name="measurement"
        )
        self.update_event = Eventful(
            dispatcher=dispatcher, owner=self, name="update_event"
        )
        self.reset_event = Eventful(
            dispatcher=dispatcher, owner=self, name="reset_event"
        )
        # Aggregator state, guarded by ``_state_lock`` so concurrent
        # ``update()`` calls (e.g. a Meter attached to a task run under a
        # THREAD executor or fanned out via ConcurrentDispatcher) can't lose
        # updates to a read-modify-write race on sum/count/max/min.
        self._state_lock = threading.Lock()
        self.reset()

    # ---- aggregator ----------------------------------------------------

    def reset(self) -> None:
        with self._state_lock:
            self.last: float = 0.0
            self.sum: float = 0.0
            self.count: int = 0
            self.max_val: float = 0.0
            self.min_val: float = 0.0
        self.reset_event.fire(self)

    def update(self, val: float, n: int = 1) -> None:
        with self._state_lock:
            if self.count == 0:
                self.max_val = self.min_val = val
            else:
                self.max_val = max(self.max_val, val)
                self.min_val = min(self.min_val, val)
            self.last = val
            self.sum += val * n
            self.count += n
        self.update_event.fire(self, val, n)

    @property
    def reduction(self) -> str:
        """The reduction name applied to produce ``value`` / ``stats``."""
        return self._reduction

    @property
    def value(self) -> float:
        """The single reduced metric, per the ``reduction`` (e.g. mean / max)."""
        with self._state_lock:
            return REDUCTIONS[self._reduction](self)

    @property
    def stats(self) -> Dict[str, float]:
        with self._state_lock:
            return {
                "value": REDUCTIONS[self._reduction](self),
                "count": float(self.count),
            }

    def __repr__(self) -> str:
        return (
            f"{type(self).__name__}({self.name}: "
            f"{self._reduction}={self.value:.4f}, count={self.count})"
        )

    # ---- lifecycle convention ------------------------------------------

    def measure(self, ctx: Context) -> Optional[float]:
        """Compute one observation per task call. Default no-op."""
        return None

    def on_start(self, ctx: Context) -> None:
        """try: -- before body."""

    def on_success(self, ctx: Context) -> None:
        """else: -- clean completion. Measures + updates + emits."""
        val = self.measure(ctx)
        if val is not None:
            self.update(val)
        ctx.metadata[self.name] = val
        self.measurement.fire(self, val, ctx)

    def on_failure(self, ctx: Context) -> None:
        """except: -- exception path. Default no-op (no measurement on failure)."""

    def on_complete(self, ctx: Context) -> None:
        """finally: -- always. Default no-op."""

    def attach(self, source: Observable) -> Meter:
        """Wire each ``on_<event>`` method as a subscriber to ``source.<event>``.

        Convention: method ``on_X`` -> subscribed to event ``"X"``. Returns
        ``self`` for chaining (``Meter().attach(task)``).

        The ``on_X`` method scan is cached per Meter subclass via
        ``_meter_event_names`` so attach() runs in O(channels) rather than
        re-walking ``dir(type(self))`` on every call.
        """
        for attr in _meter_event_names(type(self)):
            method = getattr(self, attr)
            event = attr[3:]
            channel = getattr(source, event, None)
            if isinstance(channel, Eventful):
                channel.subscribe(method)
        return self


_METER_EVENT_NAMES: weakref.WeakKeyDictionary[type, Tuple[str, ...]] = (
    weakref.WeakKeyDictionary()
)
_METER_EVENT_NAMES_LOCK = threading.Lock()


def _meter_event_names(meter_cls: type) -> Tuple[str, ...]:
    """Cached scan of ``on_X`` callables on a Meter subclass.

    ``dir()`` + ``startswith`` cost ~43 string ops per attach for a typical
    Meter; that scan is identical across all instances of the same class
    and across repeated attaches of the same instance, so we memoize it.

    Backed by a ``WeakKeyDictionary`` so dynamically defined Meter
    subclasses (e.g. one declared inside a test or factory function) can
    be garbage-collected normally -- the cache entry vanishes with them.
    """
    cached = _METER_EVENT_NAMES.get(meter_cls)
    if cached is not None:
        return cached
    with _METER_EVENT_NAMES_LOCK:
        cached = _METER_EVENT_NAMES.get(meter_cls)
        if cached is not None:
            return cached
        names = []
        for attr in dir(meter_cls):
            if not attr.startswith("on_"):
                continue
            method = getattr(meter_cls, attr, None)
            if callable(method):
                names.append(attr)
        result = tuple(names)
        try:
            _METER_EVENT_NAMES[meter_cls] = result
        except TypeError:
            pass
        return result


# =============================================================================
# Reporter -- auto-wired subscribers via @observe markers
# =============================================================================


class Reporter(Observable):
    """Observable that auto-subscribes its decorated methods at ``__init__``.

    Methods marked with ``@observe(TargetCls, "event_name")`` are bound to
    ``self`` and subscribed to ``TargetCls.<event_name>`` for every instance
    of ``TargetCls``. Implementation: walks ``type(self)`` looking for
    ``_observe_targets`` markers placed by the decorator.

    Reporters react to upstream Meters (or any Observable). They are NOT
    task-lifecycle observers themselves.

    Example::

        class LoggingReporter(Reporter):
            @observe(Meter, "measurement")
            def log_measurement(self, meter, value, ctx):
                logger.info("%s = %s", meter.name, value)
    """

    def __init__(self) -> None:
        # No lifecycle channels by default; subclasses may add their own.
        # The walker runs unconditionally so subclasses' decorated methods
        # auto-wire without needing to call any specific super().
        #
        # The (attr_name, targets) list is cached per Reporter subclass via
        # ``_reporter_observe_methods`` so __init__ runs in O(n_observers)
        # rather than re-walking ``dir(type(self))`` and probing every
        # attribute for ``_observe_targets`` on each instantiation.
        for attr, targets in _reporter_observe_methods(type(self)):
            bound = getattr(self, attr)
            for target_cls, event in targets:
                _register_class_subscriber(target_cls, event, bound)


# Class-level subscriber registry: per (Observable subclass, event name)
# we keep a list of bound methods that should be invoked when any instance
# of that class fires the corresponding event. Consulted directly by
# :meth:`Eventful.fire` when the eventful was constructed with
# ``owner`` + ``name``.
_CLASS_SUBSCRIBERS: Dict[type, Dict[str, List[Callable[..., Any]]]] = {}
_CLASS_SUBSCRIBERS_LOCK = threading.Lock()


def _register_class_subscriber(
    target_cls: type, event: str, fn: Callable[..., Any]
) -> None:
    with _CLASS_SUBSCRIBERS_LOCK:
        _CLASS_SUBSCRIBERS.setdefault(target_cls, {}).setdefault(event, []).append(fn)


# Each entry: (attr_name, ((target_cls, event), ...)) -- the @observe targets
# placed on the Reporter method.
ObserveTargets = Tuple[Tuple[type, str], ...]
ReporterMethods = Tuple[Tuple[str, ObserveTargets], ...]

_REPORTER_OBSERVE_METHODS: weakref.WeakKeyDictionary[type, ReporterMethods] = (
    weakref.WeakKeyDictionary()
)
_REPORTER_OBSERVE_LOCK = threading.Lock()


def _reporter_observe_methods(reporter_cls: type) -> ReporterMethods:
    """Cached scan of ``@observe``-decorated methods on a Reporter subclass.

    Returns a tuple of ``(attr_name, targets)`` pairs where ``targets`` is
    the list of ``(target_cls, event)`` tuples placed on the method by
    ``@observe``. Memoizing here turns ``Reporter.__init__`` from an
    O(n_attrs_on_class) ``dir()`` + ``getattr`` walk into an
    O(n_observers) iteration over the precomputed list.

    Backed by a ``WeakKeyDictionary`` so dynamically defined Reporter
    subclasses can be garbage-collected normally; the cache entry
    disappears when the class dies.
    """
    cached = _REPORTER_OBSERVE_METHODS.get(reporter_cls)
    if cached is not None:
        return cached
    with _REPORTER_OBSERVE_LOCK:
        cached = _REPORTER_OBSERVE_METHODS.get(reporter_cls)
        if cached is not None:
            return cached
        pairs = []
        for attr in dir(reporter_cls):
            method = getattr(reporter_cls, attr, None)
            targets = getattr(method, "_observe_targets", None)
            if targets:
                pairs.append((attr, tuple(targets)))
        result = tuple(pairs)
        try:
            _REPORTER_OBSERVE_METHODS[reporter_cls] = result
        except TypeError:
            pass
        return result


def on(
    target_cls: type, event: str
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Mark a Reporter method as a class-level subscriber to
    ``target_cls.<event>``.

    The actual subscription happens at the Reporter instance's
    ``__init__``, which binds the method to ``self`` and registers it
    via :func:`_register_class_subscriber`. When any instance of
    ``target_cls`` (or a subclass) fires the matching event, the bound
    method is invoked.
    """

    def deco(fn: Callable[..., Any]) -> Callable[..., Any]:
        existing = list(getattr(fn, "_observe_targets", []))
        existing.append((target_cls, event))
        fn._observe_targets = existing  # type: ignore[attr-defined]
        return fn

    return deco


observe = on


# =============================================================================
# Concrete meters
# =============================================================================


class TimingMeter(Meter):
    """Tracks per-call elapsed wall time."""

    name = "timing"

    def __init__(
        self,
        threshold: Optional[float] = None,
        name: str = "timing",
        *,
        reduction: str = "mean",
    ) -> None:
        super().__init__(name=name, reduction=reduction)
        self.threshold = threshold

    def on_start(self, ctx: Context) -> None:
        ctx.metadata[f"{self.name}_start"] = time.perf_counter()

    def measure(self, ctx: Context) -> float:
        start: float = ctx.metadata.get(f"{self.name}_start", ctx.start_time)
        elapsed = time.perf_counter() - start
        if self.threshold and elapsed > self.threshold:
            ctx.metadata[f"{self.name}_exceeded"] = True
        return elapsed


class MemoryMeter(Meter):
    """Tracks per-call memory delta via :mod:`tracemalloc`."""

    name = "memory"

    def __init__(self, name: str = "memory", *, reduction: str = "max") -> None:
        super().__init__(name=name, reduction=reduction)

    def on_start(self, ctx: Context) -> None:
        if not tracemalloc.is_tracing():
            tracemalloc.start()
        current, _peak = tracemalloc.get_traced_memory()
        ctx.metadata[f"{self.name}_start"] = current

    def measure(self, ctx: Context) -> float:
        current, peak = tracemalloc.get_traced_memory()
        start = ctx.metadata.get(f"{self.name}_start", 0)
        ctx.metadata[f"{self.name}_peak"] = peak
        return float(current - start)


class CPUMeter(Meter):
    """Tracks per-call user+system CPU time via :func:`resource.getrusage`."""

    name = "cpu"

    def __init__(self, name: str = "cpu", *, reduction: str = "mean") -> None:
        super().__init__(name=name, reduction=reduction)

    def on_start(self, ctx: Context) -> None:
        ru = resource.getrusage(resource.RUSAGE_SELF)
        ctx.metadata[f"{self.name}_start"] = ru.ru_utime + ru.ru_stime

    def measure(self, ctx: Context) -> float:
        ru = resource.getrusage(resource.RUSAGE_SELF)
        start = ctx.metadata.get(f"{self.name}_start", 0.0)
        return float((ru.ru_utime + ru.ru_stime) - start)


class MetricsMeter(Meter):
    """Pulls a single numeric metric from ``ctx.result`` via an extractor fn."""

    def __init__(
        self,
        name: str,
        extract: Callable[[Context], Optional[float]],
        *,
        reduction: str = "mean",
    ) -> None:
        super().__init__(name=name, reduction=reduction)
        self._extract = extract

    def measure(self, ctx: Context) -> Optional[float]:
        try:
            return self._extract(ctx)
        except Exception:
            return None


# =============================================================================
# Concrete reporters
# =============================================================================


class LoggingReporter(Reporter):
    """Logs every Meter's ``measurement`` event via stdlib logging.

    Subscribes to :class:`Meter` (MRO walk catches all subclasses), so a
    single ``LoggingReporter()`` reports for every Meter instance in the
    process.
    """

    def __init__(
        self,
        level: int = logging.INFO,
        log_args: bool = False,
        log_result: bool = False,
        logger_name: str = "eventforge",
    ) -> None:
        self._level = level
        self._log_args = log_args
        self._log_result = log_result
        self._log = logging.getLogger(logger_name)
        super().__init__()

    @observe(Meter, "measurement")
    def _on_measurement(self, meter: Meter, value: Any, ctx: Context) -> None:
        msg = f"{meter.name} = {value}"
        if self._log_args:
            msg += f" args={ctx.args!r} kwargs={ctx.kwargs!r}"
        if self._log_result:
            msg += f" result={ctx.result!r}"
        self._log.log(self._level, msg)
