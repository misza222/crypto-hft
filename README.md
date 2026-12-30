# crypto-hft

Michał's crypto algo-trading project. Design first, simulation first, small
capital, 1 exchange to start (OKX), fundamentals as the main signal with
technical analysis as the timing signal, and a reliability-graded data layer
underneath everything.

## Layout

- `design/` — the data-layer design document (ingestion, canonical data model,
  reliability module, serving) with Mermaid diagrams. The `.mmd` files in
  `design/diagrams/` are the diagram sources; render PNGs locally with
  `tools/render_diagrams.sh` (Mermaid CLI), they are not committed.
- `ingestion/` — the POC data ingestion layer (this is the first built module).

## Ingestion POC

Records OKX **public** market data — no account, no API keys, no money:

- symbols: `BTC/USDT:USDT`, `ETH/USDT:USDT` (perpetuals), `BTC/USDT`, `ETH/USDT` (spot)
- parameters: trades, 1-second order-book snapshots (top 20), funding rate and
  open interest (perpetuals only)
- storage: append-only Parquet partitions under `data/raw/`, partitioned by
  source / parameter / day; a SQLite `data/state.db` holds the dedup index and
  per-stream checkpoints
- restart behaviour (design 4.1): deterministic record ids, insert-if-absent
  dedup, checkpoints that advance only past durable data, a 5-minute overlap
  backfill on restart, trade-sequence gap repair, and explicit GapRecords for
  holes that cannot be backfilled

### Run it

```sh
python3 -m venv .venv && . .venv/bin/activate
pip install -r ingestion/requirements.txt
python -m ingestion.src.runner --duration 120        # 2-minute smoke test
python -m ingestion.src.runner                       # until Ctrl-C
```

Data lands in `./data/` (gitignored). Kill it mid-run and start it again —
the restart backfill and dedup counters in the final log line are the test.

### Tests

```sh
python ingestion/tests/test_store_restart.py
```

Verifies dedup, checkpoint persistence and duplicate absorption across a
simulated crash/restart without needing network access.

## Status

2026-12-30: design complete for the data layer; ingestion POC built and
smoke-tested. Not built yet: cleaning layer, reliability grader, serving
modes (live/replay/blind), simulator, strategies.
