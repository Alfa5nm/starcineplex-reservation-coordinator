import argparse
import asyncio
import logging
from pathlib import Path

from playwright.async_api import Error as PlaywrightError, async_playwright

from .api import ApiError, Session, discover
from .channel import Telegram
from .config import load_config
from .coordinator import Coordinator


log = logging.getLogger(__name__)


async def run(config):
    async with async_playwright() as playwright:
        public = await playwright.request.new_context()
        try:
            show_url, detail = await discover(public, config.upstream, config.event)
            channel = Telegram(public, config.channel)
            coordinator = Coordinator(config.limits, detail, channel)
            browser = await playwright.chromium.launch(headless=config.headless)
            try:
                await supervise(config, browser, public, coordinator, channel, show_url)
            finally:
                await browser.close()
        finally:
            await public.dispose()


async def supervise(config, browser, public, coordinator, channel, show_url):
    async def work(worker, principal, index):
        try:
            context = await browser.new_context(
                storage_state=str(principal.state), proxy=principal.proxy, locale="en-BD",
                timezone_id="Asia/Dhaka", viewport={"width": 1366, "height": 768},
            )
        except (PlaywrightError, OSError, ValueError):
            coordinator._transition(worker, "stalled", "Could not load the browser session")
            return
        try:
            await coordinator.run_worker(worker, Session(context.request, config.upstream.site, show_url), index)
        finally:
            await context.close()

    workers = [coordinator.register(principal.name) for principal in config.principals]

    async def run_workers():
        async with asyncio.TaskGroup() as group:
            for index, (worker, principal) in enumerate(zip(workers, config.principals)):
                group.create_task(work(worker, principal, index))

    operations = [
        asyncio.create_task(run_workers()),
        asyncio.create_task(coordinator.poll(public, show_url)),
        asyncio.create_task(channel.listen(coordinator.command)),
        asyncio.create_task(coordinator.stopped.wait()),
    ]
    outbox = asyncio.create_task(channel.drain())
    try:
        finished, _ = await asyncio.wait((*operations, outbox), return_when=asyncio.FIRST_COMPLETED)
        for task in finished:
            task.result()
    except asyncio.CancelledError:
        coordinator.stop("Interrupted by operator")
        raise
    except Exception:
        coordinator.stop("Coordinator service failed", state="stalled")
        raise
    finally:
        for task in operations:
            task.cancel()
        await asyncio.gather(*operations, return_exceptions=True)
        channel.finish()
        await outbox


def main():
    parser = argparse.ArgumentParser(description="Coordinate reservations for one event")
    parser.add_argument("config", type=Path)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        config = load_config(args.config)
    except Exception as error:
        # Config and parser exceptions can embed tokens or proxy credentials.
        log.error("Could not load configuration (%s)", type(error).__name__)
        return 2
    try:
        asyncio.run(run(config))
    except KeyboardInterrupt:
        return 130
    except ApiError as error:
        log.error("Upstream request failed (%s)", error)
        return 1
    except Exception as error:
        log.error("Coordinator failed (%s)", type(error).__name__)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
