import asyncio
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
import unittest
from unittest.mock import patch
from urllib.parse import urlsplit

from reservation_coordinator.__main__ import run
from reservation_coordinator.api import ApiError
from reservation_coordinator.channel import Telegram
from reservation_coordinator.config import Channel, Config, Event, Limits, Principal, Upstream
from reservation_coordinator.coordinator import Coordinator
from reservation_coordinator.registry import Registry


def expiry(seconds):
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat()


def availability():
    return {
        "onlineSalesOpen": True,
        "seats": [
            {"seatId": f"{row}{column}", "row": row, "column": column,
             "label": f"{row}{column}", "status": "Available", "onlineLocked": False}
            for row in ("A", "B", "C") for column in range(1, 7)
        ],
    }


class Outbox:
    def __init__(self, *_args):
        self.events = []
        self.changed = asyncio.Event()
        self.finished = asyncio.Event()

    def send(self, kind, *, principal, **fields):
        self.events.append((kind, principal, fields))
        self.changed.set()

    async def listen(self, command):
        while True:
            await self.changed.wait()
            self.changed.clear()
            for kind, principal, _ in self.events:
                if kind == "held":
                    command("/paid", principal)

    async def drain(self):
        await self.finished.wait()

    def finish(self):
        self.finished.set()


class RegistryTest(unittest.IsolatedAsyncioTestCase):
    async def test_parallel_claims_use_full_row_geometry_and_exclude_owned_seats(self):
        registry = Registry()
        snapshot = availability()
        snapshot["seats"][6]["onlineLocked"] = True
        await registry.apply(snapshot)
        (first, _), (second, _) = await asyncio.gather(
            registry.claim("sam", 2), registry.claim("alex", 2),
        )
        self.assertEqual([seat.id for seat in first], ["B3", "B4"])
        self.assertEqual([seat.id for seat in second], ["B5", "B6"])

        await registry.apply(snapshot)
        self.assertEqual((await registry.claim("sam", 2))[0], ())
        await registry.rollback("alex", first)
        self.assertEqual((await registry.claim("third", 2))[0][0].row, "A")


class ChannelTest(unittest.IsolatedAsyncioTestCase):
    async def test_deduplication_keeps_distinct_commits(self):
        channel = Telegram(None, Channel("1234:placeholder", (1,), 30))
        channel.send("lost", principal="sam")
        channel.send("lost", principal="sam")
        channel.send("reheld", principal="sam", commit="first")
        channel.send("reheld", principal="sam", commit="first")
        channel.send("reheld", principal="sam", commit="second")
        channel.finish()
        with patch.object(channel, "_deliver") as delivery:
            await channel.drain()
        self.assertEqual(
            [call.args for call in delivery.call_args_list],
            [(1, "LOST sam"), (1, "REHELD sam"), (1, "REHELD sam")],
        )


class HoldTest(unittest.IsolatedAsyncioTestCase):
    async def test_lapse_retries_same_block_then_substitutes(self):
        channel = Outbox()
        coordinator = Coordinator(Limits(2, 1.6, 5, 5), {"holdDurationMinutes": 5, "maxSeats": 6}, channel)
        worker = coordinator.register("sam")
        calls = []

        class Session:
            async def write(self, endpoint, body, active):
                calls.append((endpoint, body["seatIds"]))
                if len(calls) == 2:
                    raise ApiError(410)
                if len(calls) == 3:
                    raise ApiError(409)
                return {"ticketId": body["ticketId"], "expiresAt": expiry(0.3 if len(calls) == 1 else 10)}

        async def poll():
            while True:
                await coordinator.registry.apply(availability())
                await asyncio.sleep(0.02)

        poller = asyncio.create_task(poll())
        listener = asyncio.create_task(coordinator.run_worker(worker, Session(), 0))
        try:
            async with asyncio.timeout(4):
                while not any(kind == "reheld" for kind, _, _ in channel.events):
                    channel.changed.clear()
                    await channel.changed.wait()
            self.assertEqual([call[0] for call in calls], ["lock-seats", "extend-lock", "lock-seats", "lock-seats"])
            self.assertEqual(calls[0][1], calls[2][1])
            self.assertNotEqual(calls[2][1], calls[3][1])
            self.assertEqual(coordinator.command("/paid", "sam"), "Payment recorded for sam.")
            self.assertEqual(coordinator.command("/paid", "sam"), "Payment already recorded for sam.")
            await asyncio.wait_for(listener, 1)
            self.assertEqual(len(calls), 4)
        finally:
            for task in (poller, listener):
                task.cancel()
            await asyncio.gather(poller, listener, return_exceptions=True)

    async def test_lifetime_cap_ends_renewal(self):
        channel = Outbox()
        coordinator = Coordinator(Limits(2, 1.6, 5, 8), {"holdDurationMinutes": 5, "maxSeats": 6}, channel)
        await coordinator.registry.apply(availability())
        worker = coordinator.register("sam")
        calls = []

        class Session:
            async def write(self, endpoint, body, active):
                calls.append(endpoint)
                if endpoint == "lock-seats":
                    return {"ticketId": body["ticketId"], "expiresAt": expiry(0.3)}
                return {"maxLifetimeReached": True, "extendedUntil": expiry(0.1)}

        await asyncio.wait_for(coordinator.run_worker(worker, Session(), 0), 4)
        self.assertEqual(calls, ["lock-seats", "extend-lock"])
        self.assertEqual(worker.state, "stalled")
        self.assertEqual(worker.block, ())

    async def test_policy_rejection_stalls_without_retry(self):
        channel = Outbox()
        coordinator = Coordinator(Limits(2, 1.6, 5, 8), {"holdDurationMinutes": 5, "maxSeats": 6}, channel)
        await coordinator.registry.apply(availability())
        worker = coordinator.register("sam")
        calls = []

        class Session:
            async def write(self, endpoint, body, active):
                calls.append(endpoint)
                raise ApiError(403)

        await asyncio.wait_for(coordinator.run_worker(worker, Session(), 0), 3)
        self.assertEqual(calls, ["lock-seats"])
        self.assertEqual(worker.state, "stalled")
        self.assertEqual(worker.block, ())


class IntegrationTest(unittest.IsolatedAsyncioTestCase):
    async def test_browser_sessions_discover_refresh_claim_and_accept_payment(self):
        locks = []
        authenticated = []
        reads = []

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_args):
                pass

            def reply(self, body, status=200, cookie=None):
                payload = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                if cookie:
                    self.send_header("Set-Cookie", cookie)
                self.end_headers()
                self.wfile.write(payload)

            def do_GET(self):
                route = urlsplit(self.path).path
                fixtures = {
                    "/catalog/api/venues": [{"id": "venue", "name": "Example"}],
                    "/catalog/api/movies": [{"id": "movie", "title": "Example"}],
                    "/inv/api/shows": [{"id": "show", "time": "18:30", "status": "Selling", "movieId": "movie"}],
                    "/inv/api/shows/show": {"holdDurationMinutes": 4, "maxSeats": 6},
                    "/inv/api/shows/show/availability": availability(),
                }
                if route == "/api/auth/token":
                    cookie = self.headers.get("Cookie", "")
                    if "refreshed=yes" not in cookie:
                        self.reply({}, 401)
                        return
                    principal = next(part for part in cookie.split("; ") if part.startswith("identity="))
                    authenticated.append(principal)
                    self.reply({"accessToken": principal})
                elif route in fixtures:
                    reads.append(route)
                    self.reply(fixtures[route])
                else:
                    self.reply({}, 404)

            def do_POST(self):
                if self.path == "/api/auth/refresh":
                    self.reply({}, cookie="refreshed=yes; Path=/")
                    return
                if self.path == "/inv/api/shows/show/lock-seats":
                    body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                    locks.append((self.headers["Authorization"], body))
                    self.reply({"ticketId": body["ticketId"], "expiresAt": expiry(60)})
                    return
                self.reply({}, 404)

        with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server, TemporaryDirectory() as directory:
            thread = Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                base = f"http://127.0.0.1:{server.server_port}"
                principals = []
                for name in ("sam", "alex"):
                    state = Path(directory) / f"{name}.json"
                    state.write_text(json.dumps({"cookies": [{
                        "name": "identity", "value": name, "domain": "127.0.0.1",
                        "path": "/", "expires": -1, "httpOnly": True, "secure": False,
                        "sameSite": "Lax",
                    }], "origins": []}), encoding="utf-8")
                    principals.append(Principal(name, state, None))
                config = Config(
                    Event("Example", "Example", "2026-12-15", "18:30"),
                    Limits(2, 2.0, 5, 8), Channel("1234:placeholder", (1,), 30),
                    Upstream(base + "/catalog", base + "/inv", base), tuple(principals), True,
                )
                channel = Outbox()
                with patch("reservation_coordinator.__main__.Telegram", return_value=channel):
                    await asyncio.wait_for(run(config), 15)
            finally:
                await asyncio.to_thread(server.shutdown)
                thread.join()

        self.assertCountEqual(authenticated, ["identity=sam", "identity=alex"])
        self.assertCountEqual([header for header, _ in locks], ["Bearer identity=sam", "Bearer identity=alex"])
        self.assertEqual(len({seat for _, body in locks for seat in body["seatIds"]}), 4)
        self.assertEqual({body["durationMinutes"] for _, body in locks}, {4})
        self.assertEqual(reads.count("/inv/api/shows/show/availability"), 1)
        self.assertCountEqual([principal for kind, principal, _ in channel.events if kind == "paid"], ["sam", "alex"])
