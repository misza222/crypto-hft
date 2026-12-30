"""OKX connector + normaliser (POC).

Public market data only — no account, no API keys. Uses ccxt.pro WebSocket
watches for trades / order book / funding rate, and REST polling for open
interest. The normaliser converts ccxt structures into DataEnvelopes; it is a
pure function of the raw payload, so re-processing after a restart reproduces
identical envelopes (design 4.1, mechanism 3).
"""
from __future__ import annotations

import asyncio
from datetime import datetime, timezone

import ccxt.pro as ccxtpro

from .envelope import DataEnvelope, utc_now_iso

SOURCE_ID = "okx"


def _iso_from_ms(ms: int | float | None) -> str:
    if ms is None:
        return utc_now_iso()
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat()


def normalise_trade(symbol: str, trade: dict) -> DataEnvelope:
    ts = _iso_from_ms(trade.get("timestamp"))
    return DataEnvelope(
        source_id=SOURCE_ID, parameter_id="trade", subject_id=symbol,
        event_time=ts, published_time=ts, ingested_time=utc_now_iso(),
        source_native_id=str(trade["id"]) if trade.get("id") else None,
        value={"price": trade.get("price"), "amount": trade.get("amount"),
               "side": trade.get("side"), "cost": trade.get("cost")})


def normalise_history_trade(symbol: str, row: dict) -> DataEnvelope:
    """Normalise a raw OKX history-trades row (tradeId/px/sz/side/ts)."""
    ts = _iso_from_ms(int(row["ts"]))
    price = float(row["px"])
    amount = float(row["sz"])
    return DataEnvelope(
        source_id=SOURCE_ID, parameter_id="trade", subject_id=symbol,
        event_time=ts, published_time=ts, ingested_time=utc_now_iso(),
        source_native_id=str(row["tradeId"]),
        value={"price": price, "amount": amount, "side": row.get("side"),
               "cost": price * amount})


def normalise_book(symbol: str, book: dict) -> DataEnvelope:
    ts = _iso_from_ms(book.get("timestamp"))
    return DataEnvelope(
        source_id=SOURCE_ID, parameter_id="book_snapshot_1s", subject_id=symbol,
        event_time=ts, published_time=ts, ingested_time=utc_now_iso(),
        source_native_id=None,
        value={"bids": book.get("bids", [])[:20],
               "asks": book.get("asks", [])[:20],
               "nonce": book.get("nonce")})


def normalise_funding(symbol: str, funding: dict) -> DataEnvelope:
    ts = _iso_from_ms(funding.get("timestamp"))
    return DataEnvelope(
        source_id=SOURCE_ID, parameter_id="funding_rate", subject_id=symbol,
        event_time=ts, published_time=ts, ingested_time=utc_now_iso(),
        source_native_id=None,
        value={"funding_rate": funding.get("fundingRate"),
               "next_funding_time": funding.get("nextFundingTime"),
               "next_funding_rate": funding.get("nextFundingRate")})


def normalise_open_interest(symbol: str, oi: dict) -> DataEnvelope:
    ts = _iso_from_ms(oi.get("timestamp"))
    return DataEnvelope(
        source_id=SOURCE_ID, parameter_id="open_interest", subject_id=symbol,
        event_time=ts, published_time=ts, ingested_time=utc_now_iso(),
        source_native_id=None,
        value={"open_interest_amount": oi.get("openInterestAmount"),
               "open_interest_value": oi.get("openInterestValue")})


def make_gap_record(symbol: str, parameter_id: str, from_seq: str, to_seq: str,
                    detail: str) -> DataEnvelope:
    """Explicit record of an unrecoverable hole (design 4.1, mechanism 5)."""
    now = utc_now_iso()
    return DataEnvelope(
        source_id="ingestion_internal", parameter_id="gap_record",
        subject_id=symbol, event_time=now, published_time=now,
        ingested_time=now, source_native_id=None,
        value={"stream_parameter": parameter_id, "from_seq": from_seq,
               "to_seq": to_seq, "detail": detail})


class OkxConnector:
    """Implements the ISourceConnector shape from the design (section 4)."""

    def __init__(self):
        # Proxy support: when the network requires a proxy (HTTP(S)_PROXY set
        # in the environment), route both REST and WebSocket traffic through
        # it and include OS certificates (some proxies present their own CA).
        # On a direct connection no proxy variables are set and all of this
        # is a no-op.
        options = {"enableRateLimit": True, "timeout": 60000,
                   "options": {"include_OS_certificates": True,
                               "tradesLimit": 10000}}
        import os
        proxy = (os.environ.get("HTTPS_PROXY") or os.environ.get("https_proxy")
                 or os.environ.get("ALL_PROXY") or os.environ.get("all_proxy"))
        if proxy:
            options.update({"httpsProxy": proxy})
        self.exchange = ccxtpro.okx(options)

    async def close(self):
        await self.exchange.close()

    async def stream_trades(self, symbol: str):
        seen_ids: set[str] = set()
        while True:
            trades = await self.exchange.watch_trades(symbol)
            for trade in trades:
                tid = str(trade.get("id"))
                if tid in seen_ids:
                    continue
                seen_ids.add(tid)
                if len(seen_ids) > 10000:
                    seen_ids = set(list(seen_ids)[-5000:])
                yield normalise_trade(symbol, trade)

    async def stream_book_snapshots(self, symbol: str, interval_s: float = 1.0):
        while True:
            book = await self.exchange.watch_order_book(symbol, limit=20)
            yield normalise_book(symbol, book)
            await asyncio.sleep(interval_s)

    async def stream_funding(self, symbol: str):
        last = None
        while True:
            funding = await self.exchange.watch_funding_rate(symbol)
            stamp = funding.get("timestamp")
            if stamp != last:
                last = stamp
                yield normalise_funding(symbol, funding)

    async def stream_open_interest(self, symbol: str, interval_s: float = 30.0):
        while True:
            oi = await self.exchange.fetch_open_interest(symbol)
            yield normalise_open_interest(symbol, oi)
            await asyncio.sleep(interval_s)

    async def backfill_trades(self, symbol: str, since_ms: int,
                              limit: int = 1000) -> list[DataEnvelope]:
        """REST history for the restart overlap / gap repair (design 4.1)."""
        trades = await self.exchange.fetch_trades(symbol, since=since_ms,
                                                  limit=limit)
        return [normalise_trade(symbol, t) for t in trades]

    async def backfill_trade_range(self, symbol: str, start_id: int,
                                   end_id: int) -> list[DataEnvelope]:
        """Fetch every trade with start_id <= id <= end_id, oldest first.

        Uses OKX's history-trades endpoint, whose paging is easy to get
        wrong (both facts verified against the live API 2026-12-30):
        - a page holds at most 50 trades, whatever limit you ask for;
        - `before=X` returns the 50 NEWEST trades with id > X — i.e. the
          page closest to now, NOT the first page after X. On a busy symbol
          a small gap is already more than 50 trades in the past by repair
          time, so paging forward from the gap never reaches it.
        - `after=X` returns the 50 newest trades with id < X. So a past
          window is retrieved by walking BACKWARD from its end:
          after=end+1, then after=<smallest id seen>, until start is
          covered. Bounded at 40 pages (2,000 trades) per call.
        """
        await self.exchange.load_markets()
        inst_id = self.exchange.market(symbol)["id"]
        want = end_id - start_id + 1
        found: dict[int, DataEnvelope] = {}
        cursor = end_id + 1
        for _ in range(40):
            if len(found) >= want:
                break
            resp = await self.exchange.public_get_market_history_trades(
                {"instId": inst_id, "after": str(cursor), "limit": "100"})
            rows = resp.get("data", [])
            if not rows:
                break
            ids = [int(r["tradeId"]) for r in rows]
            for r in rows:
                tid = int(r["tradeId"])
                if start_id <= tid <= end_id:
                    found[tid] = normalise_history_trade(symbol, r)
            new_cursor = min(ids)
            if new_cursor >= cursor:
                break
            cursor = new_cursor
            if cursor <= start_id:
                break
        return [found[i] for i in sorted(found)]
