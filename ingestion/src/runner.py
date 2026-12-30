"""Ingestion runner (POC).

Wires connector -> validator -> raw store, with the restart-resilience rules
from design 4.1:
- on startup, trade streams backfill an overlap window behind the checkpoint
  (5 minutes) BEFORE going live; dedup absorbs the overlap;
- checkpoints advance only after a flush has made records durable;
- trade-id sequence jumps trigger a targeted backfill, and a hole that still
  cannot be filled produces an explicit GapRecord.

Run:
    python -m ingestion.src.runner --duration 120 \
        --symbols BTC/USDT:USDT ETH/USDT:USDT BTC/USDT ETH/USDT
Stop with Ctrl-C / SIGTERM; state survives in <data-dir>/state.db.
"""
from __future__ import annotations

import argparse
import asyncio
import signal
import time
from datetime import datetime, timezone

from .envelope import utc_now_iso
from .okx_connector import OkxConnector, make_gap_record
from .registry import Registry
from .store import RawStore

OVERLAP_MS = 5 * 60 * 1000  # deliberate re-request window behind the checkpoint


class Ingestion:
    def __init__(self, config_dir: str, data_dir: str):
        self.registry = Registry(config_dir)
        self.store = RawStore(data_dir)
        self.connector = OkxConnector()
        self.stats = {"stored": 0, "quarantined": 0}
        self._last_trade_id: dict[str, int] = {}
        self._last_trade_ts_ms: dict[str, int] = {}
        # Gap repair state: pending missing id ranges per symbol, and the
        # set of trade ids actually received (bounded, for missing checks).
        self._pending_gaps: dict[str, list[list[int]]] = {}
        self._gap_attempts: dict[tuple[str, int, int], int] = {}
        self._seen_trade_ids: dict[str, set[int]] = {}
        self.repair_interval_s = 5.0   # configurable so tests run fast
        self.repair_rounds = 3
        self._stop = asyncio.Event()

    # -- validation (design section 4: registered-parameter check) ----------
    def accept(self, env) -> bool:
        if not self.registry.is_registered(env.source_id, env.parameter_id):
            self.stats["quarantined"] += 1
            return False
        if not self.registry.value_matches_type(env.parameter_id, env.value):
            self.stats["quarantined"] += 1
            return False
        if self.store.insert(env):
            self.stats["stored"] += 1
            return True
        return False

    # -- trade stream with gap handling --------------------------------------
    async def run_trades(self, symbol: str):
        stream = f"okx|trade|{symbol}"
        checkpoint = self.store.get_checkpoint(stream)
        if checkpoint:
            last_ts = int(checkpoint.split("|")[1])
            backfill = await self.connector.backfill_trades(
                symbol, since_ms=max(0, last_ts - OVERLAP_MS))
            for env in backfill:
                self._note_trade(symbol, env)
                self.accept(env)
            print(f"[restart] {stream}: backfilled {len(backfill)} trades "
                  f"from overlap window")
        async for env in self.connector.stream_trades(symbol):
            self._note_trade(symbol, env)
            self.accept(env)

    def _note_trade(self, symbol: str, env):
        """Track the id sequence and QUEUE any hole for the repair loop.

        This runs in the hot path of the live stream, so it must never do
        network I/O: an earlier version backfilled synchronously here, and
        while it waited on REST the WebSocket cache overflowed and dropped
        more trades — a gap-generating cascade (320k duplicate backfill
        records in the 2026-12-30 Mac run). Repair is the repair loop's job.
        """
        if not env.source_native_id or not env.source_native_id.isdigit():
            return
        new_id = int(env.source_native_id)
        seen = self._seen_trade_ids.setdefault(symbol, set())
        seen.add(new_id)
        if len(seen) > 300000:  # bound memory; old ids no longer repairable
            seen = set(sorted(seen)[-150000:])
            self._seen_trade_ids[symbol] = seen
        last_id = self._last_trade_id.get(symbol)
        if last_id is not None and new_id > last_id + 1:
            self._queue_gap(symbol, last_id + 1, new_id - 1)
        if last_id is None or new_id > last_id:
            self._last_trade_id[symbol] = new_id
        ts = datetime.fromisoformat(env.event_time).timestamp() * 1000
        self._last_trade_ts_ms[symbol] = int(ts)

    def _queue_gap(self, symbol: str, start: int, end: int):
        ranges = self._pending_gaps.setdefault(symbol, [])
        ranges.append([start, end])
        ranges.sort()
        merged: list[list[int]] = []
        for r in ranges:
            if merged and r[0] <= merged[-1][1] + 1:
                merged[-1][1] = max(merged[-1][1], r[1])
            else:
                merged.append(r)
        self._pending_gaps[symbol] = merged

    async def repair_loop(self):
        """Background gap repair: fill queued id ranges from OKX
        history-trades (paged by trade id). A range that survives 3 repair
        rounds is declared unrecoverable — once, as a single GapRecord for
        the whole remaining range, not one record per failed batch."""
        while not self._stop.is_set():
            await asyncio.sleep(self.repair_interval_s)
            for symbol, ranges in list(self._pending_gaps.items()):
                still_pending = []
                for start, end in ranges:
                    key = (symbol, start, end)
                    try:
                        filled = await self.connector.backfill_trade_range(
                            symbol, start, end)
                    except Exception as e:  # noqa: BLE001
                        print(f"[repair-error] {symbol} {start}-{end}: "
                              f"{type(e).__name__}: {str(e)[:150]}")
                        filled = []
                    for env in filled:
                        fid = int(env.source_native_id)
                        self._seen_trade_ids.setdefault(symbol, set()).add(fid)
                        self.accept(env)
                    seen = self._seen_trade_ids.get(symbol, set())
                    missing = [i for i in range(start, end + 1)
                               if i not in seen]
                    if not missing:
                        self._gap_attempts.pop(key, None)
                        continue
                    attempts = self._gap_attempts.get(key, 0) + 1
                    self._gap_attempts[key] = attempts
                    if attempts >= self.repair_rounds:
                        self.accept(make_gap_record(
                            symbol, "trade", str(missing[0]),
                            str(missing[-1]),
                            f"{len(missing)} trade ids unrecoverable "
                            f"after {self.repair_rounds} repair rounds"))
                        print(f"[gap] {symbol}: {len(missing)} trades "
                              f"unrecoverable, GapRecord written")
                        self._gap_attempts.pop(key, None)
                    else:
                        still_pending.append([missing[0], missing[-1]])
                self._pending_gaps[symbol] = still_pending

    # -- other streams ---------------------------------------------------------
    async def run_simple(self, stream_coro):
        async for env in stream_coro:
            self.accept(env)

    async def run_supervised(self, name: str, factory):
        """Restart a stream on failure with backoff. Errors are printed, never
        swallowed: a silently dead stream is how silent gaps are born."""
        backoff = 1.0
        while not self._stop.is_set():
            try:
                await factory()
                backoff = 1.0
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001 - supervisor must catch all
                print(f"[stream-error] {name}: {type(e).__name__}: "
                      f"{str(e)[:200]} — reconnecting in {backoff:.0f}s")
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 60.0)

    # -- lifecycle -------------------------------------------------------------
    async def flush_loop(self):
        while not self._stop.is_set():
            await asyncio.sleep(5)
            self.store.flush()
            for symbol, ts in self._last_trade_ts_ms.items():
                tid = self._last_trade_id.get(symbol, 0)
                self.store.set_checkpoint(
                    f"okx|trade|{symbol}", f"{tid}|{ts}", utc_now_iso())

    async def run(self, symbols: list[str], duration: float | None):
        tasks = [asyncio.create_task(self.flush_loop()),
                 asyncio.create_task(self.repair_loop())]
        for symbol in symbols:
            tasks.append(asyncio.create_task(self.run_supervised(
                f"trades {symbol}", lambda s=symbol: self.run_trades(s))))
            tasks.append(asyncio.create_task(self.run_supervised(
                f"book {symbol}",
                lambda s=symbol: self.run_simple(
                    self.connector.stream_book_snapshots(s)))))
            if symbol.endswith(":USDT"):  # perpetual-only series
                tasks.append(asyncio.create_task(self.run_supervised(
                    f"funding {symbol}",
                    lambda s=symbol: self.run_simple(
                        self.connector.stream_funding(s)))))
                tasks.append(asyncio.create_task(self.run_supervised(
                    f"oi {symbol}",
                    lambda s=symbol: self.run_simple(
                        self.connector.stream_open_interest(s)))))
        try:
            if duration:
                await asyncio.sleep(duration)
            else:
                await asyncio.gather(*tasks)
        finally:
            for t in tasks:
                t.cancel()
            self.store.flush()
            for symbol, ts in self._last_trade_ts_ms.items():
                tid = self._last_trade_id.get(symbol, 0)
                self.store.set_checkpoint(
                    f"okx|trade|{symbol}", f"{tid}|{ts}", utc_now_iso())
            await self.connector.close()
            print(f"[done] stored={self.stats['stored']} "
                  f"duplicates_absorbed={self.store.duplicates_absorbed} "
                  f"quarantined={self.stats['quarantined']} "
                  f"total_seen={self.store.count_seen()}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="ingestion/config")
    ap.add_argument("--data-dir", default="data")
    ap.add_argument("--symbols", nargs="+",
                    default=["BTC/USDT:USDT", "ETH/USDT:USDT",
                             "BTC/USDT", "ETH/USDT"])
    ap.add_argument("--duration", type=float, default=None,
                    help="seconds to run (default: until interrupted)")
    args = ap.parse_args()

    ing = Ingestion(args.config, args.data_dir)
    loop = asyncio.new_event_loop()
    main_task = loop.create_task(ing.run(args.symbols, args.duration))
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, main_task.cancel)
        except NotImplementedError:
            pass
    try:
        loop.run_until_complete(main_task)
    except asyncio.CancelledError:
        pass


if __name__ == "__main__":
    main()
