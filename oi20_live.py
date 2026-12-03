"""Receive the same verified OI20 candidates as C11, and rotate Nautilus bars."""
import asyncio
import json
import sys
import time

from nautilus_trader.adapters.binance.websocket.client import BinanceWebSocketClient
from nautilus_trader.common.component import LiveClock


class Roster:
    def __init__(self):
        self.generation = 0
        self.expiry = 0
        self.latest = None
        self.live = set()

    def update(self, frame, now):
        if frame.get("status") == "FRESH":
            gen, expires, symbols = (frame[k] for k in ("generation", "lease_until_ms", "symbols"))
            if (type(gen) is not int or type(expires) is not int or type(symbols) is not list
                    or any(type(s) is not str or not s.endswith("USDT") or not s.isalnum() for s in symbols)
                    or len(set(symbols)) != len(symbols)):
                raise ValueError("invalid publication frame")
            selected = frozenset(symbols)
            if gen >= self.generation and now < expires <= now + 60000:
                if gen == self.generation and self.latest != selected:
                    raise ValueError("same generation changed candidates")
                if gen > self.generation:
                    self.generation, self.latest, self.expiry = gen, selected, expires
        # A source lease limits entry authority, not public background collection.
        # Keep watching the last roster until a genuinely new roster replaces it.
        wanted = set(self.latest or ())
        out = wanted - self.live, self.live - wanted
        self.live = wanted
        return out


def wall():
    return time.time_ns() // 1_000_000


def log(**row):
    print(json.dumps(row, sort_keys=True), flush=True)


async def run():
    state = Roster()
    counts = {"closes": 0, "background_closes": 0, "duplicates": 0}
    actual_symbols = set()
    seen = set()
    generations = set()

    def on_message(raw):
        d = json.loads(raw)
        row = d.get("data", d).get("k", {})
        if (row.get("x") is True and row.get("i") == "1m"
                and row.get("s") in actual_symbols and row.get("s") in state.live):
            key = row["s"], row["t"]
            if key in seen:
                counts["duplicates"] += 1
                return
            seen.add(key)
            counts["closes" if wall() < state.expiry else "background_closes"] += 1

    stream = BinanceWebSocketClient(LiveClock(), "wss://fstream.binance.com/market",
                                   on_message, None, asyncio.get_running_loop())
    reader = asyncio.StreamReader()
    await asyncio.get_running_loop().connect_read_pipe(lambda: asyncio.StreamReaderProtocol(reader), sys.stdin)
    try:
        while True:
            try:
                raw = await asyncio.wait_for(reader.readline(), 1.0)
                if not raw:
                    break
                frame = json.loads(raw)
            except TimeoutError:
                frame = {"status": "HELD"}
            add, drop = state.update(frame, wall())
            if drop or add or state.generation not in generations:
                # Change Nautilus stream membership, not the original publisher.
                for s in sorted(drop):
                    await asyncio.wait_for(stream.unsubscribe_bars(s, "1m"), 8)
                    actual_symbols.discard(s)
                for s in sorted(add):
                    await asyncio.wait_for(stream.subscribe_bars(s, "1m"), 8)
                    actual_symbols.add(s)
                if state.generation and wall() < state.expiry and actual_symbols == state.live:
                    generations.add(state.generation)
                    log(event="roster_applied", generation=state.generation,
                        subscribed=len(actual_symbols), added=len(add), removed=len(drop),
                        retained=len(actual_symbols - add))
    finally:
        await stream.disconnect()
    log(event="completed", applied_generations=len(generations), **counts)
    return int(len(generations) < 2 or counts["closes"] == 0)


if __name__ == "__main__":
    raise SystemExit(asyncio.run(run()))
