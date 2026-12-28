"""Adaptive, fair provider admission shared by all transfers on one store."""

import logging
import math
import os
import re
import time
from collections.abc import Callable, Generator, Iterable, Iterator
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from contextlib import contextmanager, suppress
from contextvars import ContextVar, copy_context
from dataclasses import dataclass, field
from email.utils import parsedate_to_datetime
from pathlib import Path
from threading import Condition, Event
from uuid import uuid4

import opendal

from .model import IntegrityError, StorageError

logger = logging.getLogger(__name__)
MIB = 1024 * 1024
TRANSIENT = (
    opendal.exceptions.RateLimited,
    opendal.exceptions.Unexpected,
    TimeoutError,
    ConnectionError,
)


class Interrupted(StorageError):
    """The host cancelled this transfer or its time budget expired."""


@dataclass(frozen=True)
class TransferEnvironment:
    processors: int = 4
    memory_bytes: int = 128 * MIB
    route: str = "default"
    online: bool = True
    metered: bool = False
    power_limited: bool = False


_CGROUP_MOUNT = Path("/sys/fs/cgroup")
_CGROUP_MEMBERSHIP = Path("/proc/self/cgroup")
_MEMINFO = Path("/proc/meminfo")


def _cgroups() -> Iterator[Path]:
    group = _CGROUP_MOUNT
    with suppress(OSError):
        for line in _CGROUP_MEMBERSHIP.read_text().splitlines():
            if line.startswith("0::/"):
                relative = Path(line[4:])
                if not relative.is_absolute() and ".." not in relative.parts:
                    group = _CGROUP_MOUNT / relative
                break
    while group.is_relative_to(_CGROUP_MOUNT):
        yield group
        group = group.parent


def _available_memory() -> int | None:
    with suppress(OSError, ValueError):
        for line in _MEMINFO.read_text().splitlines():
            if line.startswith("MemAvailable:"):
                return int(line.split()[1]) * 1024
    with suppress(OSError, ValueError, AttributeError):
        available = os.sysconf("SC_AVPHYS_PAGES") * os.sysconf("SC_PAGE_SIZE")
        if available > 0:
            return available
    return None


def environment() -> TransferEnvironment:
    """Bound defaults by affinity, inherited cgroup v2 limits and available RAM."""
    cpus = os.cpu_count() or 1
    budgets = []
    with suppress(OSError, AttributeError):
        cpus = len(os.sched_getaffinity(0))
    for group in _cgroups():
        with suppress(OSError, ValueError):
            quota, period = (group / "cpu.max").read_text().split()
            if quota != "max":
                cpus = min(cpus, math.ceil(int(quota) / max(1, int(period))))
        with suppress(OSError, ValueError):
            limit = (group / "memory.max").read_text().strip()
            if limit != "max":
                used = int((group / "memory.current").read_text())
                budgets.append((int(limit) - used) // 2)
    if (available := _available_memory()) is not None:
        budgets.append(available // 4)
    route = "default"
    with suppress(OSError):
        for row in Path("/proc/net/route").read_text().splitlines():
            fields = row.split()
            if len(fields) >= 3 and fields[1] == "00000000":
                route = fields[0] + fields[2]
                break
    memory = min(budgets, default=TransferEnvironment().memory_bytes)
    return TransferEnvironment(max(1, cpus), max(MIB, memory), route)


@dataclass(frozen=True)
class Diagnostics:
    active: int
    waiting: int
    peak: int
    limit: int
    outstanding_bytes: int
    buffered_bytes: int
    transferred_bytes: int
    reused_bytes: int
    retries: int
    failures: int
    throughput_bps: int
    latency_ms: int
    wait_ms: int
    generation: int
    ceiling: int
    preparing: int
    cooldown_ms: int
    range_bytes: int
    conservative: bool
    first_byte_ms: int
    current_bps: int
    sent_bytes: int
    received_bytes: int
    confirmed_upload_bytes: int
    stalled: int
    range_source_bytes: int
    verified_bytes: int


@dataclass(frozen=True)
class Control:
    cancel: Event | None = None
    deadline: float | None = None
    progress: Callable[[int], None] | None = None
    prepared: Callable[[str], None] | None = None
    operation: str = ""

    def check(self) -> None:
        if self.cancel and self.cancel.is_set():
            raise Interrupted("Transfer cancelled")
        if self.deadline is not None and time.monotonic() >= self.deadline:
            raise Interrupted("Transfer deadline exceeded")


_idle = Control()
control = ContextVar("transfer", default=_idle)


@contextmanager
def controlled(
    cancel: Event | None = None,
    timeout: float | None = None,
    progress: Callable[[int], None] | None = None,
    prepared: Callable[[str], None] | None = None,
) -> Iterator[None]:
    deadline = None if timeout is None else time.monotonic() + timeout
    token = control.set(Control(cancel, deadline, progress, prepared, uuid4().hex))
    try:
        control.get().check()
        yield
    finally:
        control.reset(token)


class InFlight[T]:
    """Only share overlapping calls. No result or failure survives completion."""

    def __init__(self) -> None:
        self._lock = Condition()
        self._calls: dict[object, Future[T]] = {}

    def run(self, key: object, work: Callable[[], T]) -> T:
        control.get().check()
        with self._lock:
            pending = self._calls.get(key)
            if pending is None:
                ticket: Future[T] = Future()
                self._calls[key] = ticket
        if pending is not None:
            while not pending.done():
                control.get().check()
                wait([pending], timeout=0.1)
            control.get().check()
            try:
                return pending.result()
            except Interrupted:
                # The leader's deadline is independent of its followers.
                return self.run(key, work)
        try:
            result = work()
        except BaseException as exc:
            with self._lock:
                del self._calls[key]
                ticket.set_exception(exc)
            raise
        with self._lock:
            del self._calls[key]
            ticket.set_result(result)
        return result


class Deferred(StorageError):
    def __init__(self, delay: float, reason: str = "Provider requested a transfer pause"):
        super().__init__(reason)
        self.retry_after = delay


def retry_after(value: str) -> float | None:
    try:
        seconds = (
            float(int(value))
            if value.isascii() and value.isdecimal()
            else (parsedate_to_datetime(value).timestamp() - time.time())
        )
    except (ValueError, TypeError, OverflowError):
        return None
    return max(0.0, seconds) if math.isfinite(seconds) else None


# OpenDAL stream reads surface the headers in their OSError diagnostic.
_THROTTLED_HEADERS = re.compile(
    r"response: Parts \{ status: (?:408|429|500|502|503|504), version: [^,]+, headers: \{([^}]*)\}"
)
_RETRY_AFTER_HEADER = re.compile(r'"retry-after": "([^"]+)"', re.IGNORECASE)


def range_interruption(error: OSError) -> Deferred | ConnectionError:
    response = _THROTTLED_HEADERS.search(str(error)[:8192])
    if response:
        header = _RETRY_AFTER_HEADER.search(response[1])
        if header and (delay := retry_after(header[1])) is not None:
            return Deferred(delay)
    return ConnectionError("Range interrupted")


@dataclass(eq=False)
class _Request:
    pool: "TransferPool"
    started: float = 0
    last: float = 0
    generation: int = 0
    sent: int = 0
    received: int = 0
    prefix: bytearray = field(default_factory=bytearray)
    span: tuple[str, int, int] | None = None

    def report(self, size: int, *, sending: bool = False, partial: bool = False) -> None:
        if not size:
            return
        pool = self.pool
        with pool._lock:
            now = time.monotonic()
            self.last = now
            if sending:
                self.sent += size
                pool._sent += size
            else:
                if not self.received and self.generation == pool._generation:
                    first = now - self.started
                    pool._first_byte = (
                        (3 * pool._first_byte + first) / 4 if pool._first_byte else first
                    )
                self.received += size
                pool._received += size
            if self.generation == pool._generation:
                pool._sample(now, size, False, partial=partial)


_request: ContextVar[_Request | None] = ContextVar("provider_request", default=None)


def sent(size: int, *, partial: bool = False) -> None:
    request = _request.get()
    if request:
        request.report(size, sending=True, partial=partial)


def read_range(op: opendal.Operator, key: str, start: int, length: int) -> bytes:
    """Keep the received prefix for this request only. Authenticate after assembly."""
    request = _request.get()
    if request is None or not hasattr(op, "open"):
        return op.read(key, offset=start, size=length)
    span = (key, start, length)
    if span != request.span:
        request.prefix.clear()
        request.span = span
    prefix = request.prefix
    if len(prefix) < length:
        with op.open(key, "rb", offset=start + len(prefix), size=length - len(prefix)) as src:
            while len(prefix) < length:
                control.get().check()
                try:
                    chunk = src.read(min(256 * 1024, length - len(prefix)))
                except OSError as exc:
                    raise range_interruption(exc) from None
                if not chunk:
                    raise ConnectionError("Premature end of range")
                prefix.extend(chunk)
                request.report(len(chunk), partial=len(prefix) < length)
    result = bytes(prefix)
    prefix.clear()
    return result


class Window:
    """Observe aggregate throughput only while the producer has ready work."""

    def __init__(self) -> None:
        self.limit = 1
        self.ceiling = 8
        self.latency = 0.0
        self.conservative = False
        self.rate = 0.0
        self._steady = 0.0
        self._probe: tuple[int, float] | None = None
        self._first = 0.0
        self._slow = 0
        self._interval = 3
        self._wait = 0

    def back_off(self) -> None:
        self.limit = 1
        self._steady = self._first = self.rate = 0.0
        self._probe = None
        self._slow = 0
        self._wait = self._interval = 3

    def observe(self, sample: float) -> None:
        if not math.isfinite(sample) or sample <= 0:
            return
        self.rate = (self.rate + sample) / 2 if self.rate else sample
        if self._probe:
            slots, baseline = self._probe
            # Wide or marginal probes need a second window of confirmation.
            if not self._first and (self.limit > 4 or 0.9 <= sample / baseline < 1.1):
                self._first = sample
                return
            if self._first:
                sample = (sample + self._first) / 2
                self._first = 0.0
            self._probe = None
            if sample < baseline * (1.18 if self.conservative else 1.1):
                self.limit = slots
                self._steady = baseline
                self._wait = self._interval
                self._interval = min(12, self._interval * 2)
                return
            self._steady = sample
            self._interval = 3
        elif sample < self._steady * 0.8:
            self._slow += 1
            if self._slow >= 2:
                proportional = math.ceil(self.limit * sample / self._steady)
                self.limit = max(1, min(self.limit - 1, proportional))
                self._steady = sample
                self._slow = 0
                self._wait = 3
            return
        else:
            self._slow = 0
            self._steady = self._steady * 0.8 + sample * 0.2 if self._steady else sample
            if self._wait:
                self._wait -= 1
                return
        if self.limit < self.ceiling:
            self._probe = self.limit, self._steady
            self.limit = min(
                self.ceiling,
                self.limit + (1 if self.conservative or self.limit < 4 else (self.limit + 1) // 2),
            )

    def decay(self, steps: int) -> None:
        if self._probe:
            self.limit = self._probe[0]
            self._probe = None
            self._first = 0
        self.limit = 1 + int((self.limit - 1) * 0.75**steps)
        self.rate *= 0.85**steps
        self._steady *= 0.85**steps

    def range_size(self) -> int:
        # Keep at most eight MiB per active request and shrink retry units on slow links.
        return (
            min(8 * MIB, max(MIB, int(max(2, 4 * self.latency) * self.rate / self.limit)))
            if self.rate
            else 5 * MIB
        )


class TransferPool:
    """One budget per provider session. Threads never hold a permit during backoff."""

    def __init__(
        self,
        resources: Callable[[], TransferEnvironment] = environment,
        window: Window | None = None,
    ):
        self._resources = resources
        self._workers = ThreadPoolExecutor(
            max_workers=self.worker_capacity, thread_name_prefix="mcs-transfer"
        )
        self._recovery_samples = 0
        self.window = window or Window()
        self._lock = Condition()
        self._waiting: list[tuple[object, object, int]] = []
        self._env: TransferEnvironment | None = None
        self._refresh_at = 0.0
        self._owners: list[object] = []
        self._drain: object | None = None
        self._requests: set[_Request] = set()
        self._first_byte = self._live_rate = 0.0
        self._sent = self._received = self._confirmed = 0
        self._source_bytes = self._verified_bytes = 0
        self._decayed = 0.0
        self._buffered = 0
        self._active = self._preparing = self._peak = self._outstanding = 0
        self._generation = self._bytes = self._reused = self._retries = self._failures = 0
        self._wait = self._until = self._last = self._busy = 0.0
        self._count = self._volume = 0
        self._since = 0.0
        self._saturated = False

    @property
    def worker_capacity(self) -> int:
        return 4 * max(1, os.cpu_count() or 1, self._resources().processors)

    def close(self) -> None:
        self._workers.shutdown(wait=True)

    def _conditions(self, now: float) -> TransferEnvironment:
        prior = self._env
        if not self._active and self._last and now - self._last >= 15 and now - self._decayed >= 15:
            steps = int((now - max(self._last, self._decayed)) // 15)
            if steps:
                self.window.decay(min(8, steps))
                self._decayed = now
                self._live_rate = 0
        if prior and now < self._refresh_at:
            return prior
        env = self._resources()
        self._refresh_at = now + 1
        self._env = env
        w = self.window
        if prior and (
            (prior.route, prior.online, prior.metered) != (env.route, env.online, env.metered)
            or (not self._active and self._last and now - self._last >= 120)
        ):
            self._generation += 1
            w.back_off()
            w.latency = self._first_byte = self._live_rate = 0
            self._recovery_samples = 4
            self._saturated = False
            self._volume = self._count = 0
            self._busy = 0
            self._last = now
        w.conservative = env.power_limited or env.metered
        w.ceiling = max(1, min(env.processors * 4, env.memory_bytes // (4 * MIB)))
        if w.conservative:
            w.ceiling = max(1, w.ceiling // 2)
        if w.limit > w.ceiling or (prior and env.power_limited and not prior.power_limited):
            target = min(w.ceiling, max(1, w.limit // 2))
            w.back_off()
            w.limit = target
            self._volume = self._count = 0
            self._busy = 0
            self._saturated = False
            self._generation += 1
        return env

    def diagnostics(self) -> Diagnostics:
        with self._lock:
            return Diagnostics(
                self._active,
                len(self._waiting),
                self._peak,
                self.window.limit,
                self._outstanding,
                self._buffered,
                self._bytes,
                self._reused,
                self._retries,
                self._failures,
                int(self.window.rate),
                int(1000 * self.window.latency),
                int(1000 * self._wait),
                self._generation,
                self.window.ceiling,
                self._preparing,
                max(0, math.ceil(1000 * (self._until - time.monotonic()))),
                self.window.range_size(),
                self.window.conservative or self._recovery_samples > 0,
                round(self._first_byte * 1000),
                int(self._live_rate) if self._active else 0,
                self._sent,
                self._received,
                self._confirmed,
                sum(time.monotonic() - r.last >= 30 for r in self._requests),
                self._source_bytes,
                self._verified_bytes,
            )

    def verified(self, size: int) -> None:
        with self._lock:
            self._verified_bytes += size

    def source_read(self, size: int) -> None:
        with self._lock:
            self._source_bytes += size

    def reused(self, size: int) -> None:
        with self._lock:
            self._reused += size

    def file_slots(self) -> int:
        with self._lock:
            env = self._conditions(time.monotonic())
            # Leave catalog capacity for foreground reads and the current publisher.
            return max(
                1,
                min(
                    env.memory_bytes // (4 * MIB),
                    2 * self.window.limit + min(2, env.processors),
                ),
            )

    def part_size(self, size: int) -> int:
        with self._lock:
            env = self._conditions(time.monotonic())
            w = self.window
            target = int(w.rate * max(2, 4 * w.latency) / w.limit) if w.rate else 8 * MIB
            return max(
                5 * MIB,
                (size + 9999) // 10000,
                min(64 * MIB, env.memory_bytes // max(2, 2 * w.limit), target),
            )

    def use_ranges(self, size: int) -> bool:
        with self._lock:
            self._conditions(time.monotonic())
            w = self.window
            return size >= 10 * MIB or bool(
                size > 5 * MIB
                and w.rate
                and (size - 5 * MIB) * w.limit / w.rate
                > max(3, 4 * (self._first_byte or w.latency))
            )

    @contextmanager
    def preparing(self) -> Iterator[None]:
        with self._lock:
            while True:
                control.get().check()
                env = self._conditions(time.monotonic())
                if self._preparing < max(
                    1,
                    min(
                        env.processors // (2 if env.power_limited else 1),
                        env.memory_bytes // (16 * MIB),
                    ),
                ):
                    self._preparing += 1
                    break
                self._lock.wait(0.2)
        try:
            yield
        finally:
            with self._lock:
                self._preparing -= 1
                self._lock.notify_all()

    def _next(self, env: TransferEnvironment) -> object | None:
        budget = env.memory_bytes // 2
        if self.window.conservative or self._recovery_samples:
            budget = min(budget, max(5 * MIB, int(8 * self.window.rate)))
        # Rotate by file, not by the number of submitted parts. A blocked
        # head gets one bypass before we drain enough space to admit it.
        first: dict[object, tuple[object, int]] = {}
        for ticket, owner, size in self._waiting:
            first.setdefault(owner, (ticket, size))
        for owner in self._owners:
            ticket, size = first[owner]
            if not self._active or self._outstanding + size <= budget:
                return ticket
            if ticket is self._drain:
                return None
        return None

    def _fits(self, size: int, seconds: float) -> bool:
        if not size:
            return True
        window = self.window
        available = seconds - max(0.05, 2 * window.latency)
        # Allow a first measurement for small units on a new connection.
        rate = window.rate * 0.8 if window.rate else MIB
        return (size + self._outstanding) <= rate * available

    def _enter(self, owner: object, size: int, stop: Event) -> tuple[float, int]:
        ticket = object()
        queued = time.monotonic()
        entry = (ticket, owner, size)
        with self._lock:
            self._waiting.append(entry)
            if owner not in self._owners:
                self._owners.append(owner)
            try:
                while True:
                    if stop.is_set():
                        raise Interrupted("Transfer stopped")
                    control.get().check()
                    now = time.monotonic()
                    env = self._conditions(now)
                    if not env.online:
                        raise Deferred(1)
                    deadline = control.get().deadline
                    if deadline is not None and self._until >= deadline:
                        raise Interrupted("Cooldown exceeds transfer deadline")
                    if (
                        now >= self._until
                        and self._active < self.window.limit
                        and self._next(env) is ticket
                    ):
                        if deadline is not None and not self._fits(size, deadline - now):
                            raise Interrupted("Transfer unlikely to finish before deadline")
                        if not self._active:
                            self._since = now
                        self._wait += now - queued
                        self._active += 1
                        self._saturated |= self._active >= self.window.limit
                        self._peak = max(self._peak, self._active)
                        front = self._owners[0]
                        if front != owner:
                            self._drain = next(t for t, o, _ in self._waiting if o == front)
                        self._owners.remove(owner)
                        self._owners.append(owner)
                        self._outstanding += size
                        return now, self._generation
                    self._lock.wait(0.1)
            finally:
                self._waiting.remove(entry)
                if self._drain is ticket:
                    self._drain = None
                if not any(o == owner for _, o, _ in self._waiting):
                    self._owners.remove(owner)
                self._lock.notify_all()

    def _sample(self, now: float, amount: int, complete: bool, *, partial: bool = False) -> None:
        self._volume += amount
        self._count += int(complete)
        self._busy += max(0, now - self._since)
        self._since = now
        w = self.window
        if self._busy >= 0.1:
            self._live_rate = self._volume / self._busy
        # A final chunk already gets a completion sample. Require several
        # receipts per lane before probing on short, highly variable objects.
        if not complete and not partial:
            return
        if self._busy >= 3 or (
            self._busy >= 0.45 and ((partial and self._count == 0) or self._count >= 4 * w.limit)
        ):
            if self._volume and (self._waiting or self._saturated):
                prior = w.limit
                w.observe(self._volume / self._busy)
                self._recovery_samples = (
                    4 if w.limit < prior else max(0, self._recovery_samples - 1)
                )
                self._lock.notify_all()
            self._saturated = False
            self._busy = 0
            self._volume = self._count = 0

    def _leave(
        self,
        admission: tuple[float, int],
        size: int,
        received: int,
        backoff: float,
        request: _Request,
    ) -> None:
        start, generation = admission
        with self._lock:
            now = time.monotonic()
            self._requests.discard(request)
            if received and request.sent:
                self._confirmed += received
            self._active -= 1
            self._outstanding -= size
            self._last = now
            self._bytes += received
            if backoff:
                self._until = max(self._until, now + backoff)
                self.window.back_off()
                self._generation += 1
                self._volume = self._count = 0
                self._busy = 0
                self._saturated = False
                self._recovery_samples = 4
            elif generation == self._generation and received:
                elapsed = now - start
                w = self.window
                w.latency = (3 * w.latency + elapsed) / 4 if w.latency else elapsed
                self._sample(now, 0 if request.sent or request.received else received, True)
            self._since = now
            self._lock.notify_all()

    def request[R](
        self,
        operation: Callable[[], tuple[R, int]],
        *,
        size: int = 0,
        owner: object | None = None,
        stop: Event | None = None,
    ) -> R:
        owner = object() if owner is None else owner
        stop = stop or Event()
        stalled = False
        trace = logger.isEnabledFor(logging.DEBUG)
        request_id = uuid4().hex if trace else ""
        request = _Request(self)
        attempt = 0
        while True:
            attempt += 1
            before = len(request.prefix)
            weight = max(0, size - before)
            entered = self._enter(owner, weight, stop)
            request.started = request.last = entered[0]
            request.generation = entered[1]
            request.sent = request.received = 0
            with self._lock:
                self._requests.add(request)
            token = _request.set(request)
            received = 0
            delay = 0.0
            try:
                value, received = operation()
                return value
            except (*TRANSIENT, Deferred) as exc:
                proposed = exc.retry_after if isinstance(exc, Deferred) else None
                delay = max(0.01, proposed if proposed is not None else (self.window.latency or 1))
                # Keep moving while the range adds verified-by-final-digest bytes.
                # A second stall hands control back to the caller or durable job.
                progressed = len(request.prefix) > before
                if stalled and not progressed:
                    with self._lock:
                        self._failures += 1
                    raise
                stalled = not progressed
                with self._lock:
                    self._retries += 1
            except Exception:
                with self._lock:
                    self._failures += 1
                raise
            finally:
                _request.reset(token)
                self._leave(entered, weight, received, delay, request)
                if trace:
                    logger.debug(
                        "op=%s request=%s attempt=%d bytes=%d elapsed_ms=%d cooldown_ms=%d limit=%d",
                        control.get().operation or request_id,
                        request_id,
                        attempt,
                        received,
                        (time.monotonic() - entered[0]) * 1000,
                        delay * 1000,
                        self.window.limit,
                    )
            ctx = control.get()
            if ctx.deadline is not None and time.monotonic() + delay >= ctx.deadline:
                raise Interrupted("Retry would exceed transfer deadline")
            cancel = ctx.cancel
            if cancel is None:
                time.sleep(delay)
            elif cancel.wait(delay):
                raise Interrupted("Transfer cancelled")

    def map[T, R](
        self,
        items: Iterable[T],
        operation: Callable[[T], tuple[R, int]],
        *,
        weight: Callable[[T], int] = lambda _: 0,
        ordered: bool = True,
    ) -> Iterator[R]:
        """Refill on each completion. Limit resequencing and drain admitted work on exit."""
        source = iter(items)
        stop = Event()
        owner = object()
        futures: dict[Future[R], int] = {}
        ready: dict[int, R] = {}
        sent = delivered = 0
        exhausted = False
        held: dict[int, int] = {}
        pending: list[T] = []
        failures: list[BaseException] = []

        def run(item: T, size: int) -> R:
            try:
                return self.request(lambda: operation(item), size=size, owner=owner, stop=stop)
            except BaseException as exc:
                with self._lock:
                    if not failures:
                        failures.append(exc)
                    stop.set()
                    self._lock.notify_all()
                raise

        def release(number: int) -> None:
            with self._lock:
                self._buffered -= held.pop(number)
                self._lock.notify_all()

        try:
            while True:
                control.get().check()
                with self._lock:
                    width = self.window.limit
                while (
                    not stop.is_set()
                    and not exhausted
                    and len(futures) < width
                    and len(ready) < width
                ):
                    try:
                        item = pending.pop() if pending else next(source)
                    except StopIteration:
                        exhausted = True
                        break
                    size = weight(item)
                    # Hold the resequencing budget until the consumer takes the result.
                    # Never block the thread that must drain earlier completions.
                    with self._lock:
                        cost = size if ordered else 0
                        while (
                            cost
                            and self._buffered
                            and self._buffered + cost
                            > self._conditions(time.monotonic()).memory_bytes // 2
                        ):
                            if futures:
                                pending.append(item)
                                break
                            control.get().check()
                            self._lock.wait(0.1)
                        if pending:
                            break
                        self._buffered += cost
                        held[sent] = cost
                    job = copy_context()
                    future = self._workers.submit(job.run, run, item, size)
                    futures[future] = sent
                    sent += 1
                if not futures:
                    break
                done, _ = wait(futures, return_when=FIRST_COMPLETED, timeout=0.25)
                if failures:
                    raise failures[0]
                for future in done:
                    number = futures.pop(future)
                    ready[number] = future.result()
                if ordered:
                    while delivered in ready:
                        release(delivered)
                        yield ready.pop(delivered)
                        delivered += 1
                else:
                    while ready:
                        number, value = ready.popitem()
                        release(number)
                        yield value
        finally:
            stop.set()
            for future in futures:
                future.cancel()
            if futures:
                wait(futures)
            for number in list(held):
                release(number)


def transfers[T, R](
    items: Iterable[T], operation: Callable[[T], tuple[R, int]], window: Window | None = None
) -> Iterator[R]:
    yield from TransferPool(window=window).map(items, operation)


def ranges(
    op: opendal.Operator,
    key: str,
    size: int,
    pool: TransferPool | None = None,
    *,
    start: int = 0,
    reads: InFlight[bytes] | None = None,
) -> Generator[bytes]:
    session = pool or TransferPool()

    def plan() -> Iterator[tuple[int, int]]:
        offset = start
        while offset < size:
            length = min(session.window.range_size(), size - offset)
            yield offset, length
            offset += length

    def fetch(part: tuple[int, int]) -> tuple[bytes, int]:
        offset, length = part

        def read() -> bytes:
            return read_range(op, key, offset, length)

        data = reads.run((key, offset, length), read) if reads else read()
        if len(data) != length:
            raise IntegrityError("Incomplete object range")
        return data, length

    yield from session.map(plan(), fetch, weight=lambda p: p[1])
