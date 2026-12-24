"""In-memory transport for single-process messaging."""

from __future__ import annotations

import asyncio
import threading
from collections import defaultdict
from collections.abc import Callable
from queue import Empty, Full, Queue
from typing import Dict, List, Optional
from uuid import uuid4

from eventforge.transports.base import Transport, TransportFullError, topic_matches
from eventforge.types import Message


class MemoryTransport(Transport):
    """Thread-safe in-memory message transport."""

    def __init__(self, max_queue_size: int = 1000):
        self._queues: Dict[str, Queue[Message]] = defaultdict(
            lambda: Queue(maxsize=max_queue_size)
        )
        self._subscribers: Dict[str, Callable[[Message], None]] = {}
        self._topic_subs: Dict[str, List[str]] = defaultdict(list)
        # Reverse index: sub_id -> topic pattern. Built at subscribe time so
        # send() can route in O(N_subscribers) rather than scanning every
        # (sub, topic) pair (the previous O(N_subs * N_topics) walk was the
        # dominant cost in MessageQueue.publish per the profiler).
        self._sub_topic: Dict[str, str] = {}
        self._lock = threading.RLock()
        self._closed = False

    def send(self, message: Message) -> None:
        """Send message to topic and notify subscribers.

        Live pub-sub subscribers (the primary delivery path, wired via
        :meth:`subscribe`) are notified unconditionally -- capacity limits
        below only bound the *separate* per-topic :class:`~queue.Queue` used
        by :meth:`receive`/:meth:`request`. If that bounded queue is full,
        the message is NOT silently dropped: :class:`TransportFullError` is
        raised to the caller after subscribers have been notified, mirroring
        how :meth:`~eventforge.work_queue.WorkQueue.enqueue` surfaces
        fullness via ``QueueFullError`` instead of swallowing it.
        """
        if self._closed:
            raise RuntimeError("Transport is closed")

        with self._lock:
            topic = message.topic

            # Notify matching subscribers first so pub-sub delivery never
            # depends on whether anything ever drains the receive() queue
            # for this topic. ``self._sub_topic[sub_id]`` gives the
            # subscription's pattern in O(1); we only run the (potentially
            # expensive) ``topic_matches`` check after that lookup.
            for sub_id, callback in list(self._subscribers.items()):
                sub_topic = self._sub_topic.get(sub_id)
                if sub_topic is not None and topic_matches(topic, sub_topic):
                    try:
                        callback(message)
                    except Exception:
                        pass  # Don't let callback errors break send

            # Bounded queue backing receive()/request(). Raise rather than
            # silently drop when full -- see TransportFullError docstring.
            try:
                self._queues[topic].put_nowait(message)
            except Full:
                raise TransportFullError(
                    f"transport queue for topic {topic!r} is full "
                    f"({self._queues[topic].maxsize} messages)"
                ) from None

    def receive(self, topic: str, timeout: Optional[float] = None) -> Optional[Message]:
        """Receive next message from topic (blocking)."""
        if self._closed:
            return None

        try:
            return self._queues[topic].get(timeout=timeout)
        except Empty:
            return None

    async def receive_async(
        self, topic: str, timeout: Optional[float] = None
    ) -> Optional[Message]:
        """Receive next message from topic (async)."""
        if self._closed:
            return None

        loop = asyncio.get_event_loop()
        try:
            return await asyncio.wait_for(
                loop.run_in_executor(None, lambda: self._queues[topic].get(timeout=1)),
                timeout=timeout,
            )
        except (asyncio.TimeoutError, Empty):
            return None

    def subscribe(self, topic: str, callback: Callable[[Message], None]) -> str:
        """Subscribe to topic pattern. Returns subscription_id."""
        if self._closed:
            raise RuntimeError("Transport is closed")

        sub_id = uuid4().hex
        with self._lock:
            self._subscribers[sub_id] = callback
            self._topic_subs[topic].append(sub_id)
            self._sub_topic[sub_id] = topic
        return sub_id

    def unsubscribe(self, subscription_id: str) -> bool:
        """Unsubscribe by ID."""
        with self._lock:
            if subscription_id not in self._subscribers:
                return False

            del self._subscribers[subscription_id]
            topic = self._sub_topic.pop(subscription_id, None)
            if topic is not None:
                subs = self._topic_subs.get(topic)
                if subs and subscription_id in subs:
                    subs.remove(subscription_id)
            return True

    def close(self) -> None:
        """Close transport."""
        self._closed = True
        with self._lock:
            self._subscribers.clear()
            self._topic_subs.clear()
            self._sub_topic.clear()
