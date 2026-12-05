import asyncio
from dataclasses import dataclass
from hashlib import sha1
import logging
import time

from .api import ApiError, backoff, request, transient


log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Notification:
    chats: tuple[int, ...]
    message: str


class Telegram:
    def __init__(self, client, config):
        self._client = client
        self._base = f"https://api.telegram.org/bot{config.token}"
        self._chats = config.chat_ids
        self._ttl = config.dedupe_seconds
        self._queue = asyncio.Queue()
        self._seen = {}
        self._sent = {}
        self._started_at = int(time.time())

    async def _call(self, method, data, *, timeout=10_000):
        result = await request(
            self._client, f"{self._base}/{method}", "POST", data=data, timeout=timeout,
        )
        if not isinstance(result, dict):
            raise ApiError(None)
        if not result.get("ok"):
            raise ApiError(result.get("error_code"), retry_after=result.get("parameters", {}).get("retry_after", 0))
        return result["result"]

    def send(self, kind, *, principal, detail="", commit=None):
        now = time.monotonic()
        self._seen = {key: expiry for key, expiry in self._seen.items() if expiry > now}
        key = sha1(f"{kind}:{principal}".encode()).digest()
        if commit is not None:
            key = (key, commit)
        if key in self._seen:
            return
        self._seen[key] = now + self._ttl
        message = f"{kind.upper()} {principal}"
        if detail:
            message += f"\n{detail}"
        self._queue.put_nowait(Notification(self._chats, message))

    async def drain(self):
        while (entry := await self._queue.get()) is not None:
            await asyncio.gather(*(self._deliver(chat, entry.message) for chat in entry.chats))

    async def _deliver(self, chat, message):
        for attempt in range(4):
            delay = self._sent.get(chat, 0) + 1 - time.monotonic()
            if delay > 0:
                await asyncio.sleep(delay)
            self._sent[chat] = time.monotonic()
            try:
                await self._call("sendMessage", {"chat_id": chat, "text": message[:4096]})
                return
            except ApiError as error:
                if attempt == 3 or not (error.status == 429 or transient(error)):
                    log.warning("Channel delivery failed (%s)", error)
                    return
                await asyncio.sleep(backoff(attempt, error))

    def finish(self):
        self._queue.put_nowait(None)

    async def listen(self, dispatch):
        offset = 0
        failures = 0
        while True:
            try:
                updates = await self._call(
                    "getUpdates", {"offset": offset, "timeout": 25, "allowed_updates": ["message"]},
                    timeout=30_000,
                )
            except ApiError as error:
                if error.status not in {None, 429} and error.status < 500:
                    raise
                await asyncio.sleep(backoff(min(failures, 5), error))
                failures += 1
                continue
            failures = 0
            for update in updates:
                offset = max(offset, update["update_id"] + 1)
                message = update.get("message", {})
                chat = message.get("chat", {}).get("id")
                tokens = message.get("text", "").strip().split(maxsplit=1)
                if chat not in self._chats or not tokens or message.get("date", 0) < self._started_at:
                    continue
                command = tokens[0].split("@", 1)[0]
                if command not in {"/status", "/paid", "/stop"}:
                    continue
                reply = dispatch(command, tokens[1] if len(tokens) == 2 else "")
                if reply:
                    self._queue.put_nowait(Notification((chat,), reply))
