import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timezone
import logging
import random
import time
from uuid import uuid4

from .api import ApiError, backoff, request, transient
from .registry import Registry, Seat


log = logging.getLogger(__name__)
TERMINAL = {"paid", "stalled", "closed", "lost"}


def _deadline(value):
    expiry = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if expiry.tzinfo is None:
        raise ValueError("The inventory API returned an expiry without an offset")
    return time.monotonic() + (expiry - datetime.now(timezone.utc)).total_seconds()


@dataclass
class Worker:
    name: str
    state: str = "idle"
    block: tuple[Seat, ...] = ()
    cycles: int = 0
    wake: asyncio.Event = field(default_factory=asyncio.Event)

    def active(self):
        return self.state not in TERMINAL


class Coordinator:
    def __init__(self, limits, detail, channel):
        self._channel = channel
        self._limits = limits
        self._size = limits.seats_per_principal
        self._minutes = min(limits.hold_minutes, detail["holdDurationMinutes"])
        if self._size > detail["maxSeats"] or self._minutes <= 0:
            raise ValueError("Requested size or duration exceeds the show's reservation limits")
        self.registry = Registry()
        self.workers = {}
        self.stopped = asyncio.Event()

    def register(self, name):
        worker = Worker(name)
        self.workers[name] = worker
        self._channel.send("idle", principal=name)
        return worker

    def _transition(self, worker, state, detail=""):
        if not worker.active():
            return
        worker.state = state
        log.info("%s → %s", worker.name, state)
        if state in TERMINAL:
            worker.wake.set()
        if state != "committed":
            self._channel.send(state, principal=worker.name, detail=detail)

    def stop(self, reason, *, state="closed"):
        for worker in self.workers.values():
            self._transition(worker, state, reason)
        self.stopped.set()

    def command(self, command, arg):
        if command == "/status" and not arg:
            return "\n".join(
                f"{worker.name} {worker.state.upper()}"
                + (" " + ", ".join(seat.label for seat in worker.block) if worker.block else "")
                for worker in self.workers.values()
            )
        if command == "/stop" and not arg:
            self.stop("Stopped by operator")
            return "Stopping reservations. Existing holds will expire on the vendor's timer."
        if command == "/paid":
            worker = self.workers.get(arg)
            if worker and worker.state == "paid":
                return f"Payment already recorded for {arg}."
            if worker and worker.state in {"committed", "holding", "refreshing"}:
                self._transition(worker, "paid")
                return f"Payment recorded for {arg}."
            return "No current hold for that principal."
        return "Commands are /status, /paid <principal>, and /stop."

    async def poll(self, client, show_url):
        throttle_count = 0
        clean_since = None
        failures = 0
        slowed = False
        while not self.stopped.is_set():
            delay = self._limits.poll_seconds + random.uniform(-0.4, 0.4)
            try:
                availability = await request(client, f"{show_url}/availability")
                if await self.registry.apply(availability):
                    self.stop("Online sales closed")
                    return
            except ApiError as error:
                clean_since = None
                if error.status == 429:
                    throttle_count += 1
                    slowed |= throttle_count >= 2
                    delay = max(delay, backoff(min(throttle_count - 1, 5), error))
                    failures = 0
                elif transient(error) and failures < 3:
                    throttle_count = 0
                    delay = max(delay, backoff(failures, error))
                    failures += 1
                else:
                    self.stop(f"Availability failed ({error})", state="stalled")
                    return
            except (KeyError, TypeError, ValueError):
                self.stop("Inventory returned an invalid availability response", state="stalled")
                return
            else:
                throttle_count = 0
                failures = 0
                now = time.monotonic()
                if clean_since is None:
                    clean_since = now
                if slowed and now - clean_since >= 60:
                    slowed = False
            if slowed:
                delay = max(delay, 3 * self._limits.poll_seconds)
            await asyncio.sleep(delay)

    async def run_worker(self, worker, session, index):
        await asyncio.sleep(0.8 + index * 0.4)
        preferred = ()
        excluded = ()
        after = 0
        previously_held = False
        while worker.active():
            if worker.cycles >= self._limits.max_cycles:
                self._transition(worker, "stalled", "Cycle limit reached")
                return
            block, revision = await self.registry.claim(
                worker.name, self._size, preferred=preferred, excluded=excluded, after=after,
            )
            if not block:
                if revision > after:
                    excluded = ()
                await self.registry.wait_for_poll(revision)
                continue
            if not worker.active():
                await self.registry.rollback(worker.name, block)
                return
            worker.block = block
            self._transition(worker, "re_taking" if previously_held else "claiming")
            seat_ids = tuple(seat.id for seat in block)
            ticket = str(uuid4())
            body = {
                "ticketId": ticket, "bookingId": str(uuid4()), "seatIds": list(seat_ids),
                "durationMinutes": self._minutes,
            }
            worker.cycles += 1
            try:
                result = await session.write("lock-seats", body, worker.active)
                if not worker.active():
                    return
                deadline = _deadline(result["expiresAt"])
                ticket = result["ticketId"]
            except ApiError as error:
                if not worker.active():
                    return
                if error.status in {409, 410} and not error.ambiguous:
                    await self._drop(worker)
                    self._transition(worker, "lost", "Inventory rejected the claim")
                    if worker.state == "lost":
                        worker.state = "idle"
                        worker.wake.clear()
                        self._channel.send("idle", principal=worker.name)
                    excluded = seat_ids
                    preferred = ()
                    after = await self.registry.revision()
                    continue
                await self._failed_write(worker, error, claiming=True)
                return
            except (KeyError, TypeError, ValueError, AttributeError):
                self._transition(worker, "stalled", "Inventory returned an invalid lock response")
                return

            self._transition(worker, "committed")
            kind = "reheld" if previously_held else "held"
            previously_held = True
            labels = ", ".join(seat.label for seat in block)
            self._channel.send(
                kind, principal=worker.name, detail=f"{labels}\nExpires {result['expiresAt']}",
                commit=body["ticketId"],
            )
            if not await self._hold(worker, session, ticket, seat_ids, deadline):
                return
            await self._drop(worker)
            self._transition(worker, "lapsed")
            preferred = seat_ids
            excluded = ()
            after = await self.registry.revision()

    async def _drop(self, worker):
        await self.registry.rollback(worker.name, worker.block)
        worker.block = ()

    async def _failed_write(self, worker, error, *, claiming=False):
        if claiming and error.status in {401, 403, 422, 429} and not error.ambiguous:
            await self._drop(worker)
        if error.status == 422:
            log.warning("Inventory rejected the request for %s. Response fields %s", worker.name, error.details)
        self._transition(worker, "stalled", f"Inventory request failed ({error})")

    async def _hold(self, worker, session, ticket, seat_ids, deadline):
        capped = False
        while worker.active():
            self._transition(worker, "holding")
            remaining = max(0, deadline - time.monotonic())
            exhausted = worker.cycles >= self._limits.max_cycles
            margin = min(30, remaining / 3)
            delay = remaining if capped or exhausted else remaining - margin
            try:
                await asyncio.wait_for(worker.wake.wait(), delay)
            except TimeoutError:
                pass
            if not worker.active():
                return False
            if capped or exhausted:
                await self._drop(worker)
                reason = "Vendor hold lifetime reached" if capped else "Cycle limit reached"
                self._transition(worker, "stalled", reason)
                return False
            if time.monotonic() >= deadline:
                return True
            self._transition(worker, "refreshing")
            worker.cycles += 1
            self._transition(worker, "committed")
            try:
                result = await session.write(
                    "extend-lock", {"ticketId": ticket, "seatIds": list(seat_ids)}, worker.active,
                )
                if not worker.active():
                    return False
                capped = result["maxLifetimeReached"]
                if type(capped) is not bool:
                    raise ValueError("Invalid lifetime cap")
                if result.get("extendedUntil") is not None:
                    next_deadline = _deadline(result["extendedUntil"])
                    if next_deadline <= deadline and not capped:
                        raise ValueError("Inventory returned an expiry without an extension")
                    deadline = max(deadline, next_deadline)
                elif not capped:
                    raise ValueError("Inventory omitted the new expiry")
            except ApiError as error:
                if not worker.active():
                    return False
                if error.status in {409, 410} and not error.ambiguous:
                    return True
                await self._failed_write(worker, error)
                return False
            except (KeyError, TypeError, ValueError, AttributeError):
                self._transition(worker, "stalled", "Inventory returned an invalid extension response")
                return False
        return False
