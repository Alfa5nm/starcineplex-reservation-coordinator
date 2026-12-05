import asyncio
from dataclasses import dataclass
import re


@dataclass(frozen=True)
class Seat:
    id: str | int
    row: str
    column: int
    label: str


class Registry:
    def __init__(self):
        self._lock = asyncio.Lock()
        self._changed = asyncio.Condition(self._lock)
        self._revision = 0
        self._closed = False
        self._mine = {}
        self._free = {}
        self._booked = set()
        self._rows = {}

    async def apply(self, availability):
        rows = {}
        free = {}
        booked = set()
        for record in availability["seats"]:
            seat = Seat(record["seatId"], str(record["row"]), record["column"], str(record["label"]))
            if type(seat.column) is not int:
                raise ValueError("Seat columns must be integers")
            rows.setdefault(seat.row, []).append(seat.column)
            if record["status"] == "Booked":
                booked.add(seat.id)
            if record["status"] == "Available" and not record["onlineLocked"]:
                free[seat.id] = seat
        if type(availability["onlineSalesOpen"]) is not bool:
            raise ValueError("onlineSalesOpen must be a boolean")
        async with self._changed:
            self._rows = rows
            self._free = free
            self._booked = booked
            self._closed |= not availability["onlineSalesOpen"]
            self._revision += 1
            self._changed.notify_all()
            return self._closed

    async def claim(self, principal, size, *, preferred=(), excluded=(), after=-1):
        async with self._lock:
            if self._closed or self._revision <= after or principal in self._mine.values():
                return (), self._revision
            free = {key: seat for key, seat in self._free.items() if key not in self._mine}
            block = tuple(free[key] for key in preferred if key in free)
            if len(block) != size or any(
                right.row != left.row or right.column != left.column + 1
                for left, right in zip(block, block[1:])
            ):
                block = self._best_block(free.values(), size, excluded)
            for seat in block:
                self._mine[seat.id] = principal
            return block, self._revision

    def _best_block(self, seats, size, excluded):
        by_row = {}
        for seat in seats:
            by_row.setdefault(seat.row, []).append(seat)
        ordered = sorted(
            self._rows,
            key=lambda row: (tuple(int(part) if part.isdecimal() else part.casefold()
                                   for part in re.split(r"([0-9]+)", row)), row),
        )
        ideal = min(len(ordered) - 1, int(len(ordered) * 0.55))
        best = ()
        best_score = float("inf")
        for index, row in enumerate(ordered):
            columns = self._rows[row]
            centre = (min(columns) + max(columns)) / 2
            candidates = sorted(by_row.get(row, ()), key=lambda seat: (seat.column, str(seat.id)))
            for start in range(len(candidates) - size + 1):
                block = candidates[start:start + size]
                if (
                    tuple(seat.id for seat in block) == excluded
                    or any(right.column != left.column + 1 for left, right in zip(block, block[1:]))
                ):
                    continue
                mean = (block[0].column + block[-1].column) / 2
                score = abs(index - ideal) * 3 + abs(mean - centre)
                if score < best_score:
                    best, best_score = tuple(block), score
        return best

    async def rollback(self, principal, block):
        async with self._lock:
            for seat in block:
                if self._mine.get(seat.id) == principal:
                    del self._mine[seat.id]

    async def revision(self):
        async with self._lock:
            return self._revision

    async def wait_for_poll(self, revision):
        async with self._changed:
            await self._changed.wait_for(lambda: self._revision != revision or self._closed)
