from dataclasses import dataclass
from datetime import date
from pathlib import Path
import re
from urllib.parse import unquote, urlsplit

import yaml


@dataclass(frozen=True)
class Principal:
    name: str
    state: Path
    proxy: dict[str, str] | None


@dataclass(frozen=True)
class Event:
    branch: str
    movie: str
    date: str
    time: str


@dataclass(frozen=True)
class Limits:
    seats_per_principal: int
    poll_seconds: float
    hold_minutes: int
    max_cycles: int


@dataclass(frozen=True)
class Channel:
    token: str
    chat_ids: tuple[int, ...]
    dedupe_seconds: int


@dataclass(frozen=True)
class Upstream:
    catalog: str
    inv: str
    site: str


@dataclass(frozen=True)
class Config:
    event: Event
    limits: Limits
    channel: Channel
    upstream: Upstream
    principals: tuple[Principal, ...]
    headless: bool


def _proxy(value):
    if value is None:
        return None
    parts = urlsplit(value)
    if (
        parts.scheme not in {"http", "https"}
        or not parts.hostname
        or not parts.port
        or parts.path not in {"", "/"}
        or parts.query
        or parts.fragment
    ):
        raise ValueError("Each proxy must be an HTTP(S) URL with a host and port")
    host = f"[{parts.hostname}]" if ":" in parts.hostname else parts.hostname
    result = {"server": f"{parts.scheme}://{host}:{parts.port}"}
    if parts.username is not None:
        result["username"] = unquote(parts.username)
    if parts.password is not None:
        result["password"] = unquote(parts.password)
    return result


def load_config(path: Path) -> Config:
    with path.open(encoding="utf-8") as source:
        data = yaml.safe_load(source)
    event = Event(
        data["event"]["branch"], data["event"]["movie"],
        date.fromisoformat(str(data["event"]["date"])).isoformat(),
        str(data["event"]["time"]),
    )
    if not all(isinstance(value, str) and value.strip() for value in (event.branch, event.movie)):
        raise ValueError("Event branch and movie must be nonempty strings")
    if not re.fullmatch(r"(?:[01][0-9]|2[0-3])(?::[0-5][0-9])?", event.time):
        raise ValueError("Event time must be quoted and use HH or HH:MM")

    limits = Limits(**data["limits"])
    counts = (limits.seats_per_principal, limits.hold_minutes, limits.max_cycles)
    if not all(type(count) is int and count > 0 for count in counts):
        raise ValueError("Seat count, hold minutes and cycle limit must be positive integers")
    if type(limits.poll_seconds) not in {int, float} or not 1.2 <= limits.poll_seconds <= 2.0:
        raise ValueError("poll_seconds must be between 1.2 and 2.0")

    raw_channel = data["channel"]
    channel = Channel(
        raw_channel["token"], tuple(dict.fromkeys(raw_channel["chat_ids"])),
        raw_channel["dedupe_seconds"],
    )
    if (
        not isinstance(channel.token, str)
        or not re.fullmatch(r"[0-9]+:[A-Za-z0-9_-]+", channel.token)
        or not channel.chat_ids
        or not all(type(chat) is int for chat in channel.chat_ids)
        or type(channel.dedupe_seconds) is not int
        or channel.dedupe_seconds < 0
    ):
        raise ValueError("Invalid channel token, chat IDs or dedupe interval")

    upstream = Upstream(**{key: value.rstrip("/") for key, value in data["upstream"].items()})
    for url in (upstream.catalog, upstream.inv, upstream.site):
        parts = urlsplit(url)
        local = parts.hostname in {"localhost", "127.0.0.1", "::1"}
        if (
            not parts.hostname or not (parts.scheme == "https" or local and parts.scheme == "http")
            or parts.username is not None or parts.query or parts.fragment
        ):
            raise ValueError("Upstream bases must be HTTPS URLs or local HTTP URLs")

    principals = []
    names = set()
    states = set()
    for entry in data["principals"]:
        name = entry["name"]
        state = (path.parent / entry["state"]).resolve(strict=True)
        if not isinstance(name, str) or not name.strip() or name != name.strip() or name in names:
            raise ValueError("Each principal needs a unique name without surrounding whitespace")
        if not state.is_file() or state in states:
            raise ValueError("Each principal needs its own storage state file")
        names.add(name)
        states.add(state)
        principals.append(Principal(name, state, _proxy(entry.get("proxy"))))
    if not principals or type(data["headless"]) is not bool:
        raise ValueError("Configure at least one principal and a boolean headless setting")
    return Config(event, limits, channel, upstream, tuple(principals), data["headless"])
