"""Tests for Observable / Eventful / Meter / Reporter and dispatchers."""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from typing import Annotated

from eventforge import (
    BroadcastDispatcher,
    ConcurrentDispatcher,
    Eventful,
    ExecutionContext,
    LeastLoadedDispatcher,
    Meter,
    MetricsMeter,
    Node,
    Observable,
    Reporter,
    RoundRobinDispatcher,
    TimingMeter,
    Topic,
    observe,
)

# =============================================================================
# Eventful primitive
# =============================================================================


class TestEventful:
    def test_subscribe_and_fire(self):
        e = Eventful()
        results = []
        e.on(lambda x: results.append(x))
        e.fire(42)
        assert results == [42]

    def test_broadcast_to_multiple_subscribers(self):
        e = Eventful()
        a, b = [], []
        e.on(lambda x: a.append(x))
        e.on(lambda x: b.append(x))
        e.fire("hello")
        assert a == ["hello"]
        assert b == ["hello"]

    def test_unsubscribe(self):
        e = Eventful()
        results = []
        fn = e.on(lambda x: results.append(x))
        e.fire(1)
        assert e.unsubscribe(fn) is True
        e.fire(2)
        assert results == [1]

    def test_failing_subscriber_propagates(self):
        e = Eventful()
        ok = []

        def bad(x):
            raise RuntimeError("boom")

        e.on(bad)
        e.on(lambda x: ok.append(x))
        with pytest.raises(RuntimeError, match="boom"):
            e.fire("ping")
        # bad() ran before raising; the subscriber after it never got a turn.
        assert ok == []

    def test_earlier_subscribers_run_before_later_one_raises(self):
        e = Eventful()
        ok = []

        def bad(x):
            raise RuntimeError("boom")

        e.on(lambda x: ok.append(x))
        e.on(bad)
        with pytest.raises(RuntimeError, match="boom"):
            e.fire("ping")
        assert ok == ["ping"]

    def test_round_robin_dispatch(self):
        e = Eventful(dispatcher=RoundRobinDispatcher())
        seen = []
        for i in range(3):
            e.on(lambda v, _i=i: seen.append((_i, v)))
        for v in [10, 20, 30, 40]:
            e.fire(v)
        assert seen == [(0, 10), (1, 20), (2, 30), (0, 40)]


# =============================================================================
# Observable string-keyed routing
# =============================================================================


class _DemoObservable(Observable):
    def __init__(self):
        self.alpha = Eventful()
        self.beta = Eventful()


class TestObservable:
    def test_string_subscribe_routes_to_attribute(self):
        obj = _DemoObservable()
        seen = []
        obj.on("alpha", lambda v: seen.append(v))
        obj.alpha.fire(7)
        assert seen == [7]

    def test_string_fire_routes_to_attribute(self):
        obj = _DemoObservable()
        seen = []
        obj.beta.on(lambda v: seen.append(v))
        obj.fire("beta", 99)
        assert seen == [99]

    def test_unknown_event_raises(self):
        obj = _DemoObservable()
        with pytest.raises(AttributeError):
            obj.on("gamma", lambda v: None)
        with pytest.raises(AttributeError):
            obj.fire("gamma", 1)

    def test_events_lists_eventful_attributes(self):
        obj = _DemoObservable()
        assert set(obj.events()) == {"alpha", "beta"}


# =============================================================================
# Dispatchers
# =============================================================================


class TestDispatchers:
    def test_broadcast_calls_all(self):
        seen = []
        BroadcastDispatcher().dispatch(
            [lambda x: seen.append(("a", x)), lambda x: seen.append(("b", x))],
            (5,),
            {},
        )
        assert seen == [("a", 5), ("b", 5)]

    def test_concurrent_uses_executor(self):
        with ThreadPoolExecutor(2) as pool:
            seen = []
            lock = threading.Lock()

            def slow(x):
                time.sleep(0.01)
                with lock:
                    seen.append(x)

            ConcurrentDispatcher(pool).dispatch([slow, slow], (1,), {})
            pool.shutdown(wait=True)
            assert seen == [1, 1]

    def test_least_loaded_picks_least_busy(self):
        class FakeNode:
            def __init__(self, load_val):
                self.load_val = load_val
                self.calls = 0

            def load(self):
                return self.load_val

            def __call__(self, *a, **kw):
                self.calls += 1

        n1, n2, n3 = FakeNode(0.8), FakeNode(0.3), FakeNode(0.5)
        LeastLoadedDispatcher().dispatch([n1, n2, n3], (), {})
        assert n2.calls == 1
        assert n1.calls == n3.calls == 0

    def test_least_loaded_raises_when_all_saturated(self):
        class Sat:
            def load(self):
                return 1.0

            def __call__(self, *a, **kw):
                pass

        with pytest.raises(RuntimeError, match="saturated"):
            LeastLoadedDispatcher().dispatch([Sat(), Sat()], (), {})

    def test_least_loaded_route_returns_result(self):
        node = Node(
            "w", cpus=4, memory_gb=8, gpus=[0], handler=lambda x: ("ran", x * 2)
        )
        disp = LeastLoadedDispatcher()
        assert disp.route([node], 21) == ("ran", 42)
        assert node.load() == 0.0  # released after the call

    def test_least_loaded_route_propagates_and_releases_on_error(self):
        def boom(_):
            raise ValueError("nope")

        node = Node("w", cpus=4, memory_gb=8, gpus=[0], handler=boom)
        disp = LeastLoadedDispatcher()
        with pytest.raises(ValueError, match="nope"):
            disp.route([node], 1)
        assert node.load() == 0.0  # released even though the call raised

    def test_least_loaded_reserves_node_atomically(self):
        # A capacity-1 Node under concurrent dispatch is reserved for the call's
        # duration: a second dispatch sees it saturated, and it never runs the
        # handler twice at once (nor double-counts its load).
        import concurrent.futures as cf
        import time as _t

        gate = threading.Event()
        peak = {"now": 0, "max": 0}
        plock = threading.Lock()

        def handler(*a, **kw):
            with plock:
                peak["now"] += 1
                peak["max"] = max(peak["max"], peak["now"])
            gate.wait(timeout=2.0)
            with plock:
                peak["now"] -= 1

        node = Node("w", cpus=4, memory_gb=8, gpus=[0], handler=handler)
        disp = LeastLoadedDispatcher()
        with cf.ThreadPoolExecutor(max_workers=2) as ex:
            running = ex.submit(disp.dispatch, [node], (), {})
            _t.sleep(0.2)
            assert node.load() == 1.0  # reserved (not 2.0 -> no double count)
            with pytest.raises(RuntimeError, match="saturated"):
                disp.dispatch([node], (), {})  # already reserved
            gate.set()
            running.result(timeout=3.0)
        assert peak["max"] == 1  # never two handler runs at once
        assert node.load() == 0.0  # released after the call


# =============================================================================
# Node
# =============================================================================


class TestNode:
    def test_capacity_from_gpus(self):
        n = Node("w", cpus=16, memory_gb=64, gpus=[0, 1], handler=lambda: None)
        assert n.capacity == 2

    def test_capacity_from_cpus_when_no_gpu(self):
        n = Node("w", cpus=8, memory_gb=16, gpus=[], handler=lambda: None)
        assert n.capacity == 2

    def test_load_tracks_inflight(self):
        started = threading.Event()
        released = threading.Event()

        def slow():
            started.set()
            released.wait(timeout=2.0)

        n = Node("w", cpus=4, memory_gb=8, gpus=[0], handler=slow)
        t = threading.Thread(target=n)
        t.start()
        started.wait(timeout=1.0)
        assert n.load() == 1.0
        released.set()
        t.join(timeout=2.0)
        assert n.load() == 0.0

    def test_try_acquire_respects_capacity(self):
        n = Node("w", cpus=4, memory_gb=8, gpus=[0, 1], handler=lambda: None)
        assert n.capacity == 2
        assert n.try_acquire() is True  # 1/2
        assert n.load() == 0.5
        assert n.try_acquire() is True  # 2/2
        assert n.load() == 1.0
        assert n.try_acquire() is False  # saturated, state unchanged
        assert n.load() == 1.0
        n.release()
        assert n.load() == 0.5
        assert n.try_acquire() is True

    def test_release_never_goes_negative(self):
        n = Node("w", cpus=4, memory_gb=8, gpus=[0], handler=lambda: None)
        n.release()
        n.release()
        assert n.load() == 0.0
        assert n.try_acquire() is True

    def test_try_acquire_is_atomic_under_contention(self):
        # Capacity-1 node hammered by many threads: exactly one wins per slot.
        n = Node("w", cpus=4, memory_gb=8, gpus=[0], handler=lambda: None)
        wins = []
        barrier = threading.Barrier(20)

        def race():
            barrier.wait()
            if n.try_acquire():
                wins.append(1)

        threads = [threading.Thread(target=race) for _ in range(20)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=2.0)
        assert sum(wins) == 1  # never double-booked


# =============================================================================
# Meter
# =============================================================================


class TestMeter:
    def test_aggregator_default_mean(self):
        m = Meter("loss")  # default reduction="mean"
        m.update(2.0)
        m.update(4.0)
        m.update(6.0)
        assert m.stats == {"value": 4.0, "count": 3.0}
        assert m.reduction == "mean"

    def test_reduction_max(self):
        m = Meter("peak", reduction="max")
        m.update(2.0)
        m.update(6.0)
        m.update(4.0)
        assert m.value == 6.0
        assert m.stats == {"value": 6.0, "count": 3.0}

    def test_unknown_reduction_raises(self):
        with pytest.raises(ValueError):
            Meter("x", reduction="bogus")

    def test_reset_clears_state(self):
        m = Meter("x")
        m.update(5.0)
        m.reset()
        assert m.stats == {"value": 0.0, "count": 0.0}

    def test_update_event_fires(self):
        m = Meter("y")
        seen = []
        m.update_event.on(lambda meter, val, n: seen.append((meter.name, val, n)))
        m.update(7.0, n=2)
        assert seen == [("y", 7.0, 2)]

    def test_measurement_fires_on_success(self):
        class _MyMeter(Meter):
            def measure(self, ctx):
                return 0.99

        m = _MyMeter("acc")
        seen = []
        m.measurement.on(lambda meter, val, ctx: seen.append((meter.name, val)))

        ctx = ExecutionContext(func_name="t", args=(), kwargs={})
        m.on_success(ctx)
        assert seen == [("acc", 0.99)]
        assert m.stats["count"] == 1
        assert ctx.metadata["acc"] == 0.99


class TestMeterAttach:
    def test_attach_wires_on_success(self):
        m = Meter("x")
        seen = []
        m.measurement.on(lambda meter, val, ctx: seen.append("fired"))

        class Source(Observable):
            def __init__(self):
                self.start = Eventful()
                self.success = Eventful()
                self.failure = Eventful()
                self.complete = Eventful()

        src = Source()
        m.attach(src)

        ctx = ExecutionContext(func_name="t", args=(), kwargs={})
        src.success.fire(ctx)
        assert seen == ["fired"]


# =============================================================================
# Reporter @observe wiring
# =============================================================================


class TestReporter:
    def test_observe_binds_method_to_class_events(self):
        seen = []

        class _MyReporter(Reporter):
            @observe(TimingMeter, "measurement")
            def on_timing(self, meter, val, ctx):
                seen.append((meter.name, val))

        _MyReporter()  # auto-wires bound method

        t = TimingMeter()
        ctx = ExecutionContext(
            func_name="t",
            args=(),
            kwargs={},
            start_time=time.perf_counter() - 0.001,
        )
        t.on_start(ctx)
        t.on_success(ctx)
        assert seen and seen[0][0] == "timing"


# =============================================================================
# Concrete meters
# =============================================================================


class TestConcreteMeters:
    def test_timing_meter_measures_elapsed(self):
        m = TimingMeter()
        ctx = ExecutionContext(func_name="t", args=(), kwargs={})
        m.on_start(ctx)
        time.sleep(0.005)
        m.on_success(ctx)
        assert m.stats["count"] == 1
        assert m.stats["value"] >= 0.004

    def test_metrics_meter_extracts(self):
        m = MetricsMeter("loss", extract=lambda ctx: ctx.result["loss"])
        ctx = ExecutionContext(
            func_name="t",
            args=(),
            kwargs={},
            result={"loss": 0.42},
        )
        m.on_success(ctx)
        assert m.stats["value"] == 0.42


class TestEventfulSchema:
    def test_fire_validates_dict_payload(self):
        from pydantic import BaseModel

        class Msg(BaseModel):
            x: int
            y: str

        ch = Eventful(schema=Msg)
        received = []
        ch.on(lambda payload: received.append(payload))
        ch.fire({"x": 1, "y": "hello"})
        assert received == [{"x": 1, "y": "hello"}]

    def test_fire_rejects_invalid_payload(self):
        from pydantic import BaseModel, ValidationError

        class Msg(BaseModel):
            x: int

        ch = Eventful(schema=Msg)
        with pytest.raises(ValidationError):
            ch.fire({"x": "not_an_int"})

    def test_fire_validates_from_attributes(self):
        from pydantic import BaseModel

        class Msg(BaseModel):
            x: int

        class Obj:
            def __init__(self):
                self.x = 42

        ch = Eventful(schema=Msg)
        received = []
        ch.on(lambda o: received.append(o))
        ch.fire(Obj())
        assert len(received) == 1

    def test_serialize_returns_dict(self):
        from pydantic import BaseModel

        class Msg(BaseModel):
            x: int
            y: str = "default"

        ch = Eventful(schema=Msg)
        result = ch.serialize({"x": 5})
        assert result == {"x": 5, "y": "default"}

    def test_serialize_without_schema_raises(self):
        ch = Eventful()
        with pytest.raises(TypeError):
            ch.serialize({"x": 1})

    def test_no_schema_skips_validation(self):
        ch = Eventful()
        received = []
        ch.on(lambda x: received.append(x))
        ch.fire("anything")
        assert received == ["anything"]

    def test_schema_property(self):
        from pydantic import BaseModel

        class Msg(BaseModel):
            x: int

        ch = Eventful(schema=Msg)
        assert ch.schema is Msg
        assert Eventful().schema is None


class TestEventfulHook:
    def test_hook_decorator_subscribes_to_all_instances(self):
        class MyObs(Observable):
            started = Eventful()

        received = []

        @MyObs.started.hook
        def on_start(*args):
            received.append(args)

        obs = MyObs()
        obs.started.fire("hello")
        assert len(received) == 1
        assert received[0] == ("hello",)

    def test_hook_without_class_attribute_raises(self):
        ch = Eventful()
        with pytest.raises(TypeError, match="class attribute"):
            @ch.hook
            def noop():
                pass

    def test_hook_fires_on_multiple_instances(self):
        class MyObs(Observable):
            done = Eventful()

        count = []

        @MyObs.done.hook
        def on_done(*_):
            count.append(1)

        a = MyObs()
        b = MyObs()
        a.done.fire()
        b.done.fire()
        assert len(count) == 2


class TestObservableHookDecorator:
    def test_single_topic_from_annotation(self):
        class Obs(Observable):
            started = Eventful()

        received = []

        @Obs.hook
        def on_start(ctx: Annotated[str, Topic("started")]):
            received.append(ctx)

        obs = Obs()
        obs.started.fire("hello")
        assert received == ["hello"]

    def test_multi_topic_barrier(self):
        class Obs(Observable):
            logits = Eventful()
            labels = Eventful()

        received = []

        @Obs.hook
        def loss(
            input: Annotated[str, Topic("logits")],
            target: Annotated[str, Topic("labels")],
        ):
            received.append((input, target))

        obs = Obs()
        obs.logits.fire("pred")
        assert received == []  # barrier not met yet
        obs.labels.fire("true")
        assert received == [("pred", "true")]

    def test_barrier_resets_after_fire(self):
        class Obs(Observable):
            a = Eventful()
            b = Eventful()

        count = []

        @Obs.hook
        def fn(
            x: Annotated[int, Topic("a")],
            y: Annotated[int, Topic("b")],
        ):
            count.append((x, y))

        obs = Obs()
        obs.a.fire(1)
        obs.b.fire(2)
        assert count == [(1, 2)]
        # barrier reset, need both again
        obs.a.fire(3)
        assert len(count) == 1
        obs.b.fire(4)
        assert count == [(1, 2), (3, 4)]

    def test_no_topic_annotation_raises(self):
        class Obs(Observable):
            x = Eventful()

        with pytest.raises(TypeError, match="no Topic"):
            @Obs.hook
            def fn(x: int):
                pass


class TestEventfulQoS:
    def test_history_replay_on_subscribe(self):
        from eventforge.observers import EventfulQoS

        ev = Eventful(qos=EventfulQoS(history=3))
        ev.fire(1)
        ev.fire(2)
        ev.fire(3)
        ev.fire(4)
        received = []
        ev.on(lambda v: received.append(v))
        assert received == [2, 3, 4]

    def test_no_history_no_replay(self):
        ev = Eventful()
        ev.fire(1)
        received = []
        ev.on(lambda v: received.append(v))
        assert received == []

    def test_deadline_exceeded(self):
        from eventforge.observers import EventfulQoS

        ev = Eventful(qos=EventfulQoS(deadline=0.01))
        assert not ev.deadline_exceeded
        ev.fire()
        time.sleep(0.02)
        assert ev.deadline_exceeded

    def test_qos_property(self):
        from eventforge.observers import EventfulQoS

        qos = EventfulQoS(reliability="best_effort", history=5, deadline=1.0)
        ev = Eventful(qos=qos)
        assert ev.qos is qos
        assert ev.qos.reliability == "best_effort"
        assert ev.qos.history == 5


class TestDispatchInterceptor:
    def test_interceptor_before_after(self):
        from eventforge.observers import DispatchInterceptor

        log = []

        class Spy(DispatchInterceptor):
            def before(self, subscriber, args, kwargs):
                log.append(("before", args))

            def after(self, subscriber, args, kwargs, duration, error):
                log.append(("after", duration > 0, error))

        ev = Eventful(interceptors=[Spy()])
        ev.on(lambda x: None)
        ev.fire(42)
        assert log[0] == ("before", (42,))
        assert log[1][0] == "after"
        assert log[1][1] is True
        assert log[1][2] is None

    def test_interceptor_captures_error(self):
        from eventforge.observers import DispatchInterceptor

        errors = []

        class ErrSpy(DispatchInterceptor):
            def after(self, subscriber, args, kwargs, duration, error):
                errors.append(error)

        ev = Eventful(interceptors=[ErrSpy()])
        ev.on(lambda: (_ for _ in ()).throw(ValueError("boom")))

        def bad():
            raise ValueError("boom")

        ev = Eventful(interceptors=[ErrSpy()])
        ev.on(bad)
        try:
            ev.fire()
        except ValueError:
            pass
        assert len(errors) == 1
        assert str(errors[0]) == "boom"

    def test_no_interceptors_no_overhead(self):
        received = []
        ev = Eventful()
        ev.on(lambda x: received.append(x))
        ev.fire(99)
        assert received == [99]

    def test_multiple_interceptors(self):
        from eventforge.observers import DispatchInterceptor

        order = []

        class A(DispatchInterceptor):
            def before(self, subscriber, args, kwargs):
                order.append("A")

        class B(DispatchInterceptor):
            def before(self, subscriber, args, kwargs):
                order.append("B")

        ev = Eventful(interceptors=[A(), B()])
        ev.on(lambda: None)
        ev.fire()
        assert order == ["A", "B"]
