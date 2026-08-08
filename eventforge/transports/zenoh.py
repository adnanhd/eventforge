"""Zenoh transport for eventforge.

Zenoh is sync-native with Rust-backed threads, so no async bridge is
needed (unlike the NATS transport). JSON on the wire
(``Message.model_dump_json`` / ``Message.model_validate_json``).

This module is optional::

    from eventforge.transports.zenoh import ZenohTransport

Install the extra::

    pip install eventforge[zenoh]
"""

from __future__ import annotations

import re
import threading
from collections import defaultdict
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from queue import Empty, Queue
from typing import Any, Dict, List, Optional
from uuid import uuid4

from eventforge.transports.base import Transport
from eventforge.types import Message

try:
    import zenoh
except ImportError:
    zenoh = None  # type: ignore[assignment]


def _matches(topic: str, pattern: str) -> bool:
    """Segment-aware topic matching (``*`` = one segment, ``**`` = any)."""
    if pattern == topic:
        return True
    parts: List[str] = []
    i = 0
    while i < len(pattern):
        if pattern[i : i + 2] == "**":
            parts.append(".*")
            i += 2
        elif pattern[i] == "*":
            parts.append("[^.]*")
            i += 1
        else:
            parts.append(re.escape(pattern[i]))
            i += 1
    return re.match("^" + "".join(parts) + "$", topic) is not None


def _to_zenoh_key(topic: str) -> str:
    """Map eventforge dotted topic to zenoh key-expression (dots → slashes)."""
    return topic.replace(".", "/")


def _from_zenoh_key(key: str) -> str:
    """Map zenoh key-expression back to eventforge dotted topic."""
    return key.replace("/", ".")


class ZenohTransport(Transport):
    """Thread-safe zenoh pub/sub transport.

    Zenoh handles its own I/O threads internally (Rust runtime), so all
    methods are synchronous with no event-loop bridging.
    """

    def __init__(
        self,
        config: Any = None,
        **kwargs: Any,
    ) -> None:
        if zenoh is None:
            raise RuntimeError(
                "ZenohTransport requires the 'zenoh' extra: "
                "pip install eventforge[zenoh]"
            )
        cfg = config or zenoh.Config()
        self._session: zenoh.Session = zenoh.open(cfg)
        self._subscribers: Dict[str, Callable[[Message], None]] = {}
        self._sub_topic: Dict[str, str] = {}
        self._zenoh_subs: Dict[str, zenoh.Subscriber] = {}
        self._queues: Dict[str, Queue[Message]] = defaultdict(Queue)
        self._queue_subs: Dict[str, zenoh.Subscriber] = {}
        self._lock = threading.RLock()
        self._callback_pool = ThreadPoolExecutor(max_workers=4)
        self._running = True

    def _dispatch(self, msg: Message) -> None:
        topic = msg.topic
        with self._lock:
            for sub_id, callback in list(self._subscribers.items()):
                sub_topic = self._sub_topic.get(sub_id)
                if sub_topic is not None and _matches(topic, sub_topic):
                    self._callback_pool.submit(self._safe_call, callback, msg)
            self._queues[topic].put(msg)

    @staticmethod
    def _safe_call(callback: Callable[[Message], None], msg: Message) -> None:
        try:
            callback(msg)
        except Exception:
            pass

    def _on_sample(self, sample: zenoh.Sample) -> None:
        try:
            msg = Message.model_validate_json(bytes(sample.payload).decode())
        except Exception:
            return
        self._dispatch(msg)

    def send(self, message: Message) -> None:
        if not self._running:
            raise RuntimeError("Transport is closed")
        key = _to_zenoh_key(message.topic)
        data = message.model_dump_json().encode()
        self._session.put(key, data)

    def receive(
        self, topic: str, timeout: Optional[float] = None
    ) -> Optional[Message]:
        if not self._running:
            return None
        self._ensure_queue_subscription(topic)
        try:
            return self._queues[topic].get(timeout=timeout)
        except Empty:
            return None

    async def receive_async(
        self, topic: str, timeout: Optional[float] = None
    ) -> Optional[Message]:
        import asyncio

        if not self._running:
            return None
        self._ensure_queue_subscription(topic)
        loop = asyncio.get_event_loop()
        try:
            return await asyncio.wait_for(
                loop.run_in_executor(
                    None, lambda: self._queues[topic].get(timeout=1)
                ),
                timeout=timeout,
            )
        except (asyncio.TimeoutError, Empty):
            return None

    def _ensure_queue_subscription(self, topic: str) -> None:
        with self._lock:
            if topic in self._queue_subs:
                return
            key = _to_zenoh_key(topic)
            sub = self._session.declare_subscriber(key, self._on_sample)
            self._queue_subs[topic] = sub

    def subscribe(
        self, topic: str, callback: Callable[[Message], None]
    ) -> str:
        if not self._running:
            raise RuntimeError("Transport is closed")
        sub_id = uuid4().hex
        key = _to_zenoh_key(topic)
        zsub = self._session.declare_subscriber(key, self._on_sample)
        with self._lock:
            self._subscribers[sub_id] = callback
            self._sub_topic[sub_id] = topic
            self._zenoh_subs[sub_id] = zsub
        return sub_id

    def unsubscribe(self, subscription_id: str) -> bool:
        with self._lock:
            if subscription_id not in self._subscribers:
                return False
            del self._subscribers[subscription_id]
            self._sub_topic.pop(subscription_id, None)
            zsub = self._zenoh_subs.pop(subscription_id, None)
        if zsub is not None:
            try:
                zsub.undeclare()
            except Exception:
                pass
        return True

    def close(self) -> None:
        if not self._running:
            return
        self._running = False
        with self._lock:
            for zsub in self._zenoh_subs.values():
                try:
                    zsub.undeclare()
                except Exception:
                    pass
            for zsub in self._queue_subs.values():
                try:
                    zsub.undeclare()
                except Exception:
                    pass
            self._subscribers.clear()
            self._sub_topic.clear()
            self._zenoh_subs.clear()
            self._queue_subs.clear()
        self._callback_pool.shutdown(wait=False)
        self._session.close()
