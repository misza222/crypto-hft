"""OKX history-trades paging tests.

The stub reproduces OKX's REAL paging semantics, verified against the live
API on 2026-12-30 (this is the behaviour that broke gap repair twice):
  - a page holds at most 50 trades, whatever limit is requested;
  - before=X returns the 50 NEWEST trades with id > X (nearest to now);
  - after=X  returns the 50 NEWEST trades with id < X.
If OKX ever changes these semantics, these tests are where we adapt.

Run: python -m unittest discover -s ingestion/tests -v
"""
import asyncio
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from ingestion.src.okx_connector import OkxConnector  # noqa: E402

MAX_ID = 5000
ALL = {i: {"tradeId": str(i), "px": "100.0", "sz": "0.1", "side": "buy",
           "ts": "1767000000000"} for i in range(1, MAX_ID + 1)}


class StubOkxExchange:
    """Faithful OKX history-trades semantics over a fixed trade universe."""

    async def load_markets(self):
        return {}

    def market(self, symbol):
        return {"id": "BTC-USDT-SWAP"}

    async def public_get_market_history_trades(self, params):
        after = int(params["after"]) if "after" in params else None
        before = int(params["before"]) if "before" in params else None
        ids = sorted(ALL, reverse=True)  # newest first
        if after is not None:
            ids = [i for i in ids if i < after]
        if before is not None:
            ids = [i for i in ids if i > before]
        return {"data": [ALL[i] for i in ids[:50]]}  # hard 50 cap


def connector():
    c = OkxConnector.__new__(OkxConnector)
    c.exchange = StubOkxExchange()
    return c


def ids(envs):
    return [int(e.source_native_id) for e in envs]


class TestBackfillTradeRange(unittest.TestCase):
    def run_range(self, start, end):
        return asyncio.run(
            connector().backfill_trade_range("BTC/USDT:USDT", start, end))

    def test_window_at_head(self):
        self.assertEqual(ids(self.run_range(4990, 5000)),
                         list(range(4990, 5001)))

    def test_single_trade(self):
        self.assertEqual(ids(self.run_range(2500, 2500)), [2500])

    def test_window_within_one_page(self):
        self.assertEqual(ids(self.run_range(100, 130)),
                         list(range(100, 131)))

    def test_window_spanning_multiple_pages(self):
        # 121 ids = 3 backward pages of 50. The original forward-paging
        # implementation returned trades near "now" and missed all of these.
        self.assertEqual(ids(self.run_range(100, 220)),
                         list(range(100, 221)))

    def test_window_partially_beyond_data(self):
        # End beyond the newest trade: return what exists, do not hang.
        self.assertEqual(ids(self.run_range(4995, 5100)),
                         list(range(4995, 5001)))

    def test_window_entirely_beyond_data(self):
        self.assertEqual(self.run_range(6000, 6100), [])

    def test_results_sorted_oldest_first(self):
        got = ids(self.run_range(1000, 1200))
        self.assertEqual(got, sorted(got))


if __name__ == "__main__":
    unittest.main()
