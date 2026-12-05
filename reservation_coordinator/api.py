import asyncio
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import random
import re
from urllib.parse import quote

from playwright.async_api import Error as PlaywrightError


class ApiError(Exception):
    def __init__(self, status, *, retry_after=0, details=()):
        super().__init__(f"HTTP {status}" if status else "Transport or response failure")
        self.status = status
        self.retry_after = retry_after
        self.details = details
        self.ambiguous = False


def _retry_after(header):
    if not header:
        return 0
    try:
        return max(0, int(header))
    except ValueError:
        try:
            return max(0, (parsedate_to_datetime(header) - datetime.now(timezone.utc)).total_seconds())
        except (ValueError, TypeError, OverflowError):
            return 0


async def request(client, url, method="GET", *, headers=None, data=None, params=None,
                  timeout=10_000, expect_json=True):
    response = None
    try:
        response = await client.fetch(
            url, method=method, headers=headers, data=data, params=params,
            timeout=timeout, max_redirects=0,
        )
        if not response.ok:
            details = ()
            delay = _retry_after(response.headers.get("retry-after"))
            if response.status in {422, 429}:
                try:
                    body = await response.json()
                    if isinstance(body, dict):
                        # Error values may include echoed credentials or request data.
                        if response.status == 422:
                            details = tuple(key for key in ("error", "message", "detail", "errors")
                                            if key in body)
                        parameters = body.get("parameters")
                        if isinstance(parameters, dict) and type(parameters.get("retry_after")) is int:
                            delay = max(delay, parameters["retry_after"])
                except (ValueError, PlaywrightError):
                    pass
            raise ApiError(response.status, retry_after=delay, details=details)
        return await response.json() if expect_json else None
    except (PlaywrightError, ValueError) as error:
        raise ApiError(None) from error
    finally:
        if response is not None:
            try:
                await response.dispose()
            except PlaywrightError:
                pass


def transient(error):
    return error.status is None or error.status >= 500


def backoff(attempt, error):
    return max(error.retry_after, 0.5 * 2**attempt + random.uniform(0, 0.25))


async def retry_public(operation):
    for attempt in range(4):
        try:
            return await operation()
        except ApiError as error:
            if attempt == 3 or not (transient(error) or error.status == 429):
                raise
            await asyncio.sleep(backoff(attempt, error))


def _select(records, field, expected):
    matches = [record for record in records if record[field].strip().casefold() == expected.strip().casefold()]
    if len(matches) != 1:
        raise ValueError(f"Expected a single discovery match for {field}, found {len(matches)}")
    return matches[0]["id"]


async def discover(client, upstream, event):
    async with asyncio.TaskGroup() as group:
        venues = group.create_task(retry_public(lambda: request(client, f"{upstream.catalog}/api/venues")))
        movies = group.create_task(retry_public(lambda: request(client, f"{upstream.catalog}/api/movies")))
    venue = _select(venues.result(), "name", event.branch)
    movie = _select(movies.result(), "title", event.movie)
    shows = await retry_public(lambda: request(
        client, f"{upstream.inv}/api/shows", params={"venueId": venue, "date": event.date},
    ))
    matches = []
    for show in shows:
        if show["movieId"] != movie or show["status"] != "Selling":
            continue
        # The supplied schema identifies the field as time but omits its format.
        match = re.search(r"(?:^|[T ])([0-2][0-9]:[0-5][0-9])", show["time"])
        if match and match[1].startswith(event.time):
            matches.append(show["id"])
    if len(matches) != 1:
        raise ValueError(f"Expected a single Selling show, found {len(matches)}")
    url = f"{upstream.inv}/api/shows/{quote(str(matches[0]), safe='')}"
    return url, await retry_public(lambda: request(client, url))


class Session:
    def __init__(self, client, site, show_url):
        self.client = client
        self.site = site
        self.show_url = show_url
        self._token = None

    async def _get_token(self):
        result = await request(self.client, f"{self.site}/api/auth/token")
        if not isinstance(result, dict) or not isinstance(result.get("accessToken"), str):
            raise ApiError(None)
        self._token = result["accessToken"]

    async def write(self, endpoint, body, active):
        attempt = 0
        refreshed = False
        refresh_pending = False
        ambiguous = False
        while active():
            sent = False
            try:
                if refresh_pending:
                    refresh_pending = False
                    self._token = None
                    await request(self.client, f"{self.site}/api/auth/refresh", "POST", expect_json=False)
                if self._token is None:
                    if not active():
                        return None
                    await self._get_token()
                if not active():
                    return None
                sent = True
                return await request(
                    self.client, f"{self.show_url}/{endpoint}", "POST",
                    headers={"Authorization": f"Bearer {self._token}"}, data=body,
                )
            except ApiError as error:
                ambiguous |= sent and transient(error)
                error.ambiguous = ambiguous
                if error.status == 401 and not refreshed:
                    refreshed = True
                    refresh_pending = True
                    continue
                if attempt == 3 or not (transient(error) or error.status == 429):
                    raise
                await asyncio.sleep(backoff(attempt, error))
                attempt += 1
        return None
