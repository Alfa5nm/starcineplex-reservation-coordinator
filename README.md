# Reservation Coordinator

This command coordinates contiguous seat holds for one event through the configured inventory API. It uses a single availability poll and a separate authenticated Chromium context for each principal. Operators confirm payment in Telegram after completing checkout themselves.

## Setup

Requires Python 3.11 or newer and Playwright Chromium.

```powershell
python -m pip install -e .
python -m playwright install chromium
Copy-Item config.example.yaml config.yaml
```

Fill in the catalog and inventory prefixes and the site origin in `config.yaml`. Use API endpoints and sessions you are authorized to use. Save each principal's Playwright storage state after signing in through the vendor's normal login flow. Place the state files under `states/` and set their paths relative to the config. The token handshake reads these files and refreshes their cookies in memory when needed. Configure one fixed HTTP(S) proxy per principal if required. Keep the config, storage state, and bot token private.

The event date and time identify the show. Branch and movie names match case-insensitively. Quote the local time and use `HH:MM` if an hour matches more than one selling show. The process starts polling when launched.

```powershell
python -m reservation_coordinator config.yaml
```

## Operation

- Send `/status` for principal states and current seat labels.
- Send `/paid <principal>` after a successful checkout. The worker then stops changing that reservation.
- Send `/stop` to stop the run. Outstanding holds follow the vendor's expiry timer.

Only chats listed in the config can issue commands. Use a private operator chat because every member of an allowed chat can issue them. Each successful acquisition queues its own `held` or `reheld` event. Other state notifications are deduplicated within the configured window. Telegram delivery uses bounded retries and one-second spacing per chat.

A worker first tries its original seats after an unexpected lapse, then looks for a substitute block if needed. A vendor lifetime cap ends renewal for that worker and allows the current hold to expire. A 403 ends the affected operation on the configured connection. The cycle limit counts acquisition and extension operations per principal. Local ownership and IDs live in memory, so after a restart vendor-side holds are observed through availability until they expire or are booked.

## Contract assumptions

The attachment ends at §13. It supplies no upstream URLs, example response payloads, or §18 probe. The implementation uses client-generated UUIDs for initial ticket and booking IDs, reads show time as a local 24-hour time or the time component of an ISO timestamp, and expects offset-aware ISO hold expiry timestamps. The live contract needs to confirm these details, including whether retrying a timed-out lock with the same IDs is idempotent. If request retries end with an ambiguous result, the worker stalls and retains the local reservation for the rest of the run.

## Tests

```powershell
python -m unittest discover -s tests -v
```

The integration test uses Chromium with temporary storage states, a local HTTP fixture, and an in-memory control channel.
