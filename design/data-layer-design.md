# Data Layer Design — Ingestion, Data Model, Reliability, Serving

Status: draft for discussion, 2026-12-30
Scope: the data layer only. It feeds the decision-maker module (strategies, simulator,
LLM adjudicator). It never places orders and never decides trades.

## Design axioms (agreed in discussion)

1. **Price is data like any other data.** A price tick, a funding rate, an on-chain
   metric and a forum post are all the same kind of object downstream: a value from a
   source, with timestamps and a reliability score.
2. **Reliability is derived data, produced by its own module.** It is not part of the
   raw record; it is computed about the record and attached at serving time.
3. **Reliability is precomputed, never computed at serving time.** The Reliability
   Module recomputes scores in the background (on a schedule and on events such as a
   resolved outcome batch); Serving keeps the current score table in memory and
   only looks values up. Serving a record with its reliability must take under
   1 ms — it is a hash-map lookup, not a calculation.
4. **Ticks are reliable by definition: reliability = 1.0.** Price/trade/book records
   from an exchange feed carry a constant reliability of 1.0. (Feed *health* — gaps,
   outages, stale streams — is a separate operational flag, not a reliability score.)
   Every non-tick record carries a reliability in [0.0, 1.0] computed by the
   Reliability Module.
5. **Raw is never overwritten.** Cleaning is a versioned transformation layer on top
   of immutable raw records.
6. **Everything is point-in-time.** Every record carries 3 timestamps:
   `event_time` (when it happened), `published_time` (when the source published it),
   `ingested_time` (when we received it). Nothing may be served before its
   `ingested_time` in any mode.
8. **Reliability is a signed score in [-1.0, 1.0].** Positive: the source's data
   moves with reality (positive correlation with outcomes). Negative: it moves
   against reality — a reliably wrong source, which is itself usable knowledge.
   0.0 means no evidence either way. A new source starts at exactly 0.0 and climbs
   (or sinks) only as it demonstrably contributes to knowledge. Ticks are +1.0.
7. **Extensibility by registry, not by code change.** Sources and data parameters are
   registered descriptors. Downstream modules declare which parameters they
   implement; records carrying unimplemented parameters flow through the data layer
   and are **dropped at the downstream boundary** until implemented there — never
   silently altered, never an error.

---

## 1. High-level design

![High-level architecture](diagrams/01-high-level.png)

```mermaid
flowchart LR
    subgraph EXT["External sources"]
        EX["Exchange feeds<br/>ticks, book, funding, OI"]
        ON["On-chain / fundamentals<br/>DefiLlama, Glassnode, CryptoQuant"]
        SOC["Social / community<br/>X, Reddit, forums, Telegram"]
        MAC["Macro / events<br/>FRED, ETF flows, calendars, Polymarket"]
    end

    ING["1. Data Ingestion Module<br/>connectors, normalisation, raw store"]
    REL["3. Reliability Module<br/>derived data: reliability in 0.0 to 1.0<br/>ticks fixed at 1.0"]
    SERV["4. Data Serving Module<br/>live / replay / blind modes"]
    DM[("2. Canonical Data Model<br/>registry + envelopes + raw/clean stores")]

    EX --> ING
    ON --> ING
    SOC --> ING
    MAC --> ING
    ING --> DM
    DM --> REL
    REL --> DM
    DM --> SERV
    SERV --> DEC["Decision-maker module<br/>strategies / simulator / LLM adjudicator"]
    OUT["Outcomes<br/>fills, realised returns"] --> REL
```

Reading: ingestion writes canonical records into the data model stores. The
Reliability Module reads records and outcomes, and writes reliability scores back
as derived data. Serving is the only exit point: it joins records with their
reliability and applies the serving mode. The decision-maker only ever talks to
Serving.

---

## 2. Mid-level design

![Mid-level architecture](diagrams/02-mid-level.png)

```mermaid
flowchart TB
    subgraph ING["Ingestion"]
        CONN["Connector per source<br/>implements ISourceConnector"]
        NORM["Normaliser<br/>source format to DataEnvelope"]
        VAL["Envelope validator<br/>schema + registry check"]
        RAW[("Raw store<br/>append-only, immutable")]
    end

    subgraph MODEL["Canonical Data Model"]
        REG[("Source & Parameter Registry")]
        CLEAN["Cleaning transforms<br/>versioned, v1, v2, ..."]
        CLEANSTORE[("Clean store<br/>derived from raw, rebuildable")]
        LEDGER[("Reliability ledger<br/>resolved outcomes per source")]
    end

    subgraph RELM["Reliability Module"]
        EMP["Empirical scorer<br/>track record: IC, Brier, revision rate, lateness"]
        ANOM["Anomaly / manipulation detector<br/>ML/DL: bots, divergence, behaviour change"]
        COMB["Score combiner<br/>per source x parameter x regime<br/>walk-forward trained only"]
        SCORE[("Reliability store<br/>derived data, versioned by model")]
    end

    subgraph SERVING["Serving"]
        API["Query / stream API<br/>IDataService"]
        JOIN["Joiner<br/>record + reliability + flags"]
        MODE{"Mode transform<br/>live: identity<br/>replay: as-of filter<br/>blind: +N weeks shift, optional anonymise"}
        CAP["Capability filter<br/>drop parameters the consumer<br/>has not implemented"]
    end

    CONN --> NORM --> VAL --> RAW
    VAL -. checks .-> REG
    RAW --> CLEAN --> CLEANSTORE
    CLEANSTORE --> EMP
    CLEANSTORE --> ANOM
    LEDGER --> EMP
    EMP --> COMB
    ANOM --> COMB
    COMB --> SCORE
    CLEANSTORE --> JOIN
    SCORE --> JOIN
    JOIN --> MODE --> CAP --> API
    API --> CONS["Consumers"]
    CONS -. realised outcomes .-> LEDGER
```

Key mid-level decisions:

- **Reliability is a join, not a field.** Records are stored without a score; the
  score current at serving time (and valid at that point in time) is joined in.
  This keeps raw and clean data pure, and lets a better reliability model re-score
  history without touching the data.
- **The join is a lookup, not a computation.** The Reliability Module precomputes
  the full score table (per source x parameter x subject class x regime) and
  publishes versioned snapshots. Serving loads the snapshot into memory; a refresh
  swaps the snapshot atomically. Lookup budget: under 1 ms per record, so live
  trading is never waiting on the reliability model.
- **The reliability model is itself point-in-time.** Scores served in replay/blind
  mode are the scores the model would have produced then (trained walk-forward),
  never scores fitted on the full history.
- **Capability filter sits at the consumer boundary.** The data layer serves the
  full registered universe; each consumer declares implemented parameters and
  receives only those. New data therefore lands in the stores immediately and
  reaches a strategy only when that strategy implements it.

---

## 3. Canonical data model (low level)

### 3.1 The envelope — every record, every source

![DataEnvelope class diagram](diagrams/03-envelope-class.png)

```mermaid
classDiagram
    class DataEnvelope {
        +string record_id
        +string source_id
        +string parameter_id
        +string subject_id
        +datetime event_time
        +datetime published_time
        +datetime ingested_time
        +Value value
        +string schema_version
        +string cleaning_version
        +map~string,string~ attributes
        +bytes raw_ref
    }
    class Value {
        <<union>>
        +float number
        +string text
        +bool flag
        +float[] vector
        +map json
    }
    class ServedRecord {
        +DataEnvelope envelope
        +float reliability  (signed, -1.0 to 1.0; ticks +1.0)
        +string reliability_model_version
        +string[] flags
    }
    DataEnvelope --> Value
    ServedRecord --> DataEnvelope
```

- `subject_id` — what the record is about: an asset (`BTC`), a pair (`BTC/USDT`),
  a protocol, a venue. In blind mode subjects can be anonymised by Serving.
- `value` is a typed union so a tick (number), a forum post (text), a sentiment
  result (vector of scores) and an unlock event (json) all fit the same envelope.
- `raw_ref` points at the untouched source payload in the raw store.
- `ServedRecord` is the only object downstream ever sees: envelope + reliability +
  flags.

### 3.1a Flags catalogue — facts about the record, not judgements

Flags are cheap, factual metadata. The reliability score is the *judgement*
(how much this source's data has historically matched outcomes); flags are
*circumstances of this specific record* that a single score cannot express.
Downstream policies are written against flags, e.g. "never open a position on a
record flagged `stale`" or "treat `suspect_manipulation` as a fade signal".

| Flag | Meaning | Why downstream needs it |
|---|---|---|
| `stale` | Record is older than this parameter's expected update interval (e.g. a daily metric last updated 3 days ago) | Prevents trading on silently dead feeds; staleness is per-record, the score is per-source |
| `revised` | The source restated this value after first publishing it (we hold both versions) | A strategy must not react twice to the "same" news; backtests must use the first version, restated history is a separate labelled experiment |
| `late` | Arrived much later than this source's typical delay | Late data is often data the market already priced in |
| `gap_before` | Records are missing immediately before this one (feed outage, source skipped a period) | Averages and deltas computed across a gap are wrong; the consumer must know |
| `suspect_manipulation` | Anomaly layer flagged this record/period (bot burst, coordinated posting, wash-like pattern) | Lets the decision module exclude or invert it deliberately instead of unknowingly trading on a pump |
| `quarantined` | Failed validation or unregistered parameter; served only in diagnostics, never to strategies by default | Keeps bad data visible for debugging without letting it trade |
| `low_evidence` | Reliability score rests on fewer resolved observations than the minimum sample | Score exists but is fragile; sizing should treat it as near 0 |
| `cold_start` | Source registered but has no resolved outcomes yet (score = 0.0 by rule) | Distinguishes "no evidence" from "evidence of no skill" |
| `prior_based` | Reliability currently rests mainly on a class prior (e.g. exchange-native 0.8), not yet on measured outcomes | Tells the consumer this score is a starting assumption that evidence has not yet confirmed |
| `blind_shifted` / `anonymised` | Record passed through blind mode (dates shifted / subjects renamed) | Audit trail: proves a test really was blind |

Flags are an open list: a new flag is a string in the registry, not a schema
change, so this catalogue can grow the same way parameters do.

### 3.2 Registries — the extensibility mechanism

![Registry class diagram](diagrams/04-registry-class.png)

```mermaid
classDiagram
    class SourceDescriptor {
        +string source_id
        +string kind
        +string connector_class
        +string[] provides_parameters
        +string licence_notes
        +bool enabled
    }
    class ParameterDescriptor {
        +string parameter_id
        +string value_type
        +string unit
        +string default_frequency
        +bool is_tick
        +string description
    }
    class ConsumerCapability {
        +string consumer_id
        +string[] implemented_parameters
        +string min_schema_version
    }
    SourceDescriptor --> ParameterDescriptor : provides
    ConsumerCapability --> ParameterDescriptor : implements subset
```

POC simplification (agreed in review): for the proof of concept the registries are
**not a database or a service** — they are 2 plain config files in the repo
(`sources.yaml`, `parameters.yaml`) loaded at startup. That is the whole registry.
The descriptor classes below describe the *shape* of those files. A database-backed
registry is a later upgrade that changes where descriptors live, not the interfaces.

Rules:

1. Adding a **source** = adding 1 connector + 1 `SourceDescriptor`. No downstream
   change. Its records are stored from day 1 (history compounds even before use).
2. Adding a **parameter** (e.g. a new metric from an existing source) = adding 1
   `ParameterDescriptor` and mapping it in the connector. Consumers that have not
   implemented it simply never receive it (capability filter). Consumers that have,
   start receiving it with no data-layer release.
3. `is_tick = true` parameters (price, trades, book, and exchange-native series we
   designate as market data) get reliability 1.0 by rule in the Reliability Module.
4. Unknown/newer `schema_version` records are accepted and stored; consumers pin a
   `min_schema_version` and the capability filter drops what they cannot parse.
   Dropping is logged, counted, and visible — never silent in the metrics, only
   silent in the strategy's input stream, which is the point.

---

## 4. Low level — Ingestion Module

![Ingestion flow](diagrams/05-ingestion.png)

```mermaid
flowchart TB
    subgraph CONN["Per-source connector (one per source)"]
        POLL["Poller / stream client<br/>REST, WebSocket, RSS, file drop"]
        RETRY["Reconnect + backfill<br/>gap detection on ingested_time"]
    end
    DEDUP["Dedup<br/>hash of source payload + source record id"]
    NORM["Normaliser<br/>to DataEnvelope, UTC everywhere"]
    VAL{"Validator<br/>schema ok?<br/>source + parameter registered?"}
    RAW[("Raw store<br/>append-only")]
    REJ[("Reject / quarantine log<br/>unregistered or malformed")]
    MET["Metrics<br/>records/min, gaps, lateness<br/>published_time to ingested_time"]

    POLL --> DEDUP --> NORM --> VAL
    VAL -- yes --> RAW
    VAL -- no --> REJ
    RETRY --> POLL
    NORM --> MET
```

Interface:

```python
class ISourceConnector(Protocol):
    descriptor: SourceDescriptor            # what this connector provides
    def stream(self) -> Iterator[RawPayload]: ...        # live records
    def backfill(self, start: datetime, end: datetime) -> Iterator[RawPayload]: ...
    def health(self) -> SourceHealth: ...                # gaps, lag, last success

class INormaliser(Protocol):
    def to_envelope(self, raw: RawPayload) -> DataEnvelope: ...
    # one normaliser per source; pure function, unit-tested against raw fixtures
```

Notes:

- **The "parameter registered?" check, concretely:** the normaliser tags every
  record with a `parameter_id` from the connector's mapping. The validator looks
  that id up in `parameters.yaml` and checks the value type matches the
  descriptor. If it is not there, the record goes to the quarantine log instead of
  the clean store. This exists because vendors change their payloads silently:
  without the check, a renamed or new field would either crash the pipeline or,
  worse, flow downstream mislabelled as something else. With the check, an
  unregistered parameter is a deliberate decision: we see it in quarantine, and
  promoting it is a 1-line config change. In the POC this check is a dict lookup
  against the loaded YAML — nothing more.
- Backfill and live use the same path — a backfilled record differs only in
  `ingested_time`, which is exactly what point-in-time serving needs to stay honest
  (a record backfilled today was *not* available yesterday, and replay mode must
  respect its real `ingested_time` unless we deliberately run a "restated history"
  experiment, which is a separate, labelled mode).
- Connector failure never blocks other sources; health is reported per source.

### 4.1 Restart resilience — no duplicates, no silent gaps

The honest starting point: over a network, exactly-once delivery does not exist.
The design therefore aims for **at-least-once delivery into an idempotent store**,
which behaves as effectively-once — and prefers duplicates (cheap to absorb) over
gaps (expensive, sometimes impossible to repair).

![Ingestion restart recovery](diagrams/08-ingestion-restart.png)

```mermaid
flowchart TB
    CRASH["Ingestion restarts<br/>(crash, deploy, power loss)"]
    LOAD["Load checkpoints<br/>per source stream: last source sequence / cursor,<br/>last durable raw offset"]
    OVERLAP["Resubscribe with deliberate overlap<br/>re-request from checkpoint minus safety window<br/>(e.g. last 5 minutes or last 1,000 records)"]
    SEQCHK{"Sequence continuity check<br/>first new sequence = checkpoint + 1?"}
    BACKFILL["Backfill the hole via REST history<br/>trades, candles, funding, OI are queryable"]
    GAPREC["Gap cannot be backfilled<br/>(e.g. live-only liquidation or social stream):<br/>write an explicit GapRecord for the interval"]
    DEDUP["Dedup on write absorbs the overlap<br/>deterministic record_id, insert-if-absent"]
    LIVE["Normal live ingestion resumes"]
    WAL["Raw write-ahead rule (always on):<br/>payload is durable in the raw store<br/>BEFORE the checkpoint advances"]

    CRASH --> LOAD --> OVERLAP --> DEDUP --> SEQCHK
    SEQCHK -- yes --> LIVE
    SEQCHK -- "no, hole ahead of checkpoint" --> BACKFILL --> LIVE
    BACKFILL -- source cannot serve it --> GAPREC --> LIVE
    WAL -. governs .-> LOAD
    WAL -. governs .-> DEDUP
```

The 5 mechanisms, in the order they act:

1. **Deterministic record identity.** Every record's `record_id` is derived, never
   random: `hash(source_id + source-native id)` when the source provides one
   (exchange trade ids, sequence numbers, post ids), otherwise
   `hash(source_id + parameter_id + subject + event_time + payload)`. The same
   record arriving twice — live and again in a backfill — produces the same id.
2. **Insert-if-absent writes.** The raw and clean stores key on `record_id`;
   a duplicate write is a no-op, counted in metrics as "duplicates absorbed"
   (a health signal, not an error). This is what makes overlap safe.
3. **Checkpoints that only advance past durable data.** Per source stream we
   persist the last processed source sequence/cursor — but the checkpoint is
   written only *after* the corresponding payloads are durable in the raw store.
   A crash can therefore re-deliver records, but can never skip any: the worst
   case is re-processing, which mechanism 2 absorbs. The normaliser is a pure
   function, so re-processing a raw payload reproduces the identical envelope.
4. **Deliberate overlap on restart.** On resubscribe we re-request a safety
   window behind the checkpoint (last minutes / last N records, per source).
   We *choose* duplicates over gaps every time, because dedup is free and a
   missing trade is not.
5. **Gap detection and honest gap records.** Continuity is checked per stream:
   sequence numbers where the source has them, expected cadence where it does
   not (a 1-minute series silent for 10 minutes is a gap). A detected hole is
   backfilled from the source's history API where one exists (exchange trades,
   candles, funding, OI are all queryable after the fact). Where no history
   exists — some liquidation and social streams are live-only — we write an
   explicit **GapRecord** covering the interval, and the next real record
   carries the `gap_before` flag. Downstream then *knows* data is missing,
   instead of mistaking silence for "nothing happened" — for a liquidation
   feed those are opposite situations.

Special case, the order book: book streams cannot simply resume mid-sequence.
On restart the connector takes a fresh REST snapshot of the book and replays
buffered deltas from the snapshot's sequence onward — the standard exchange
book-sync procedure — and the pre-restart book state is discarded, never merged.

---

## 5. Low level — Reliability Module

Reliability is **derived data about a record**, computed from the source's history,
not from the record alone. Output: 1 signed number in [-1.0, 1.0] per
(source, parameter, subject, horizon, regime), plus flags and the observation
count. The horizon is part of the key because correlation has a delay structure —
see section 5.2.
Computation happens **in the background, never at serving time**: the module
publishes a precomputed score table, Serving holds it in memory (see section 6).

![Reliability module flow](diagrams/06-reliability.png)

```mermaid
flowchart TB
    IN["Inputs<br/>clean records, reliability ledger of resolved outcomes,<br/>cross-source values for the same parameter"]
    subgraph EMP["Empirical scorer (core, arithmetic)"]
        TR["Track record<br/>IC and Brier of past signals vs realised outcomes"]
        REV["Revision behaviour<br/>how often / how much the source restates values"]
        LATE["Lateness and completeness<br/>delay distribution, missing periods"]
        AGR["Cross-source agreement<br/>deviation from peer sources on same parameter"]
    end
    subgraph ML["Anomaly layer (ML/DL, on top)"]
        BOT["Bot / coordination detection<br/>social sources"]
        DIV["Feed divergence<br/>1 source vs venue consensus"]
        DRIFT["Behaviour change<br/>source distribution shift"]
    end
    COMB["Combiner<br/>signed score -1.0 to 1.0, shrinkage to 0<br/>precomputed, walk-forward trained, versioned"]
    OUT[("Reliability store<br/>precomputed score snapshots<br/>score + model version + valid_from + flags")]
    TICK["Tick rule<br/>is_tick parameters bypass scoring"]
    CONST["constant +1.0"]

    IN --> TR & REV & LATE & AGR
    IN --> BOT & DIV & DRIFT
    TR & REV & LATE & AGR --> COMB
    BOT & DIV & DRIFT --> COMB
    COMB --> OUT
    TICK --> CONST --> OUT
```

Scoring rules:

1. **Ticks: reliability = +1.0, always, by rule** — no model involved (axiom 4).
   A dead or gapping feed raises a *health* flag in ingestion metrics; it does not
   lower tick reliability.
2. **Cold start at 0.0:** a new source starts at exactly 0.0 — no evidence, no
   trust. The score moves only when the source demonstrably contributes to
   knowledge: its data precedes or predicts resolved outcomes. Until the minimum
   sample (default 100 resolved observations, configurable per parameter) the
   record also carries `low_evidence` / `cold_start` flags.
   **One exception — trusted-class priors:** parameters registered as
   exchange-native series (section 8) do not start at 0.0. They are derived data
   and can mislead, so they never get the ticks' 1.0; instead they start at a
   class prior of **0.8** (per-parameter override in the registry is allowed),
   served with a `prior_based` flag while evidence is thin. As resolved
   observations accrue, the served score blends from the prior toward the
   measured score — prior weight decays with n — and the measured score can
   pull it down (restatements, errors) or up toward a cap of 0.95. Only ticks
   ever hold exactly 1.0.
3. **Scores decay:** track record is computed on a rolling, exponentially weighted
   window, so a source that was good in 2024 and sold its account in 2026 loses
   reliability automatically.
4. **The score is signed — 1 number, 2 facts.** `value = sign x strength`:
   - sign = direction of the source's correlation with outcomes (its signals
     precede moves in the direction they imply: +, or against it: -),
   - strength = how consistent that correlation is, shrunk toward 0 by sample
     size (see the combiner below).
   So +0.7 is a good source, -0.7 is a reliably wrong source — which downstream
   can deliberately trade against — and 0.0 is either a new source or pure noise.
   The 2 cases at 0 are distinguished by `n_observations` and the `cold_start`
   flag, which is why both are served with the score.
5. **The module scores itself:** each reliability model version is backtested like
   a strategy — did high-reliability records actually outperform low-reliability
   ones out of sample? A model version that fails is not promoted.

### 5.1 The combiner algorithm — options, and the proposed starting point

The combiner takes the component measurements (track-record IC, Brier score,
revision rate, lateness, cross-source agreement, anomaly penalties) and produces
the single signed score. Candidate algorithms, simplest first:

| Option | How it works | Strengths | Weaknesses |
|---|---|---|---|
| A. Fixed weighted average | Score = weighted sum of normalised components, weights set by hand | Fully transparent, debuggable, no training | Weights are guesses; no calibration |
| B. Bayesian shrinkage (proposed for POC) | Score = observed signed IC x n/(n+k), with components entering as penalties; prior 0 | Starts at 0 by construction, climbs only with evidence, 1 interpretable parameter k; no training data needed | Ignores interactions between components |
| C. Online filter (EWMA / Kalman) | The score is a state updated incrementally as each outcome resolves | Naturally handles decay and regime drift; cheap to refresh | Still 1-dimensional; tuning the process noise is fiddly |
| D. Learned model (logistic regression, later GBM) | Predicts P(this record's implied direction is right) from features: source history, agreement, regime, volatility, anomaly outputs; output mapped to [-1, 1] | Captures interactions (e.g. a source good only in high volatility); calibrated probabilities | Needs a training set of resolved outcomes — which only exists after months of recording; can itself overfit, so it must be walk-forward validated like a strategy |

**Proposal:** start with **B for the core + A-style fixed penalties** for revision
rate, lateness and anomaly flags, refreshed on a schedule (e.g. hourly) and on
each outcome-resolution batch. Add C's exponential decay inside B's window. Treat
D as a version-2 candidate that must beat B in the module's own backtest before
it is promoted — the same discipline as for strategies.

**Worked example (option B, k = 100):** a sentiment source with 250 resolved
observations and a signed IC of +0.32 gets shrinkage 250/350 = 0.71, raw score
+0.23; a revision penalty of 0.03 and no anomaly penalty give a served score of
**+0.20**. An influencer feed with 900 resolved calls and signed IC of -0.45 gets
shrinkage 0.90, score **-0.41** — strongly negative, so a strategy can fade it at
known strength instead of guessing. A brand-new forum source: n = 0, score
**0.0**, flag `cold_start`.

### 5.2 Correlation is measured per lag and per horizon — there is no single delay

The grader never asks "does this source correlate with price?" once. For every
resolved observation it asks the question at a fixed grid of forward horizons
(e.g. 5 min, 1 h, 4 h, 1 day, 7 days, 30 days), producing a **lag profile**: the
signed IC at each horizon. 3 different shapes matter, and a single averaged
number would hide all of them:

1. **Immediate vs delayed.** A governance proposal may correlate with the token's
   return at 7-30 days and with nothing at 1 h; an order-flow signal lives at
   5-60 min and is noise at 7 days. The score is therefore stored and served
   **per horizon bucket**; a strategy reads the score for the horizon it trades.
   A strategy with a 1-day horizon must not inherit a source's 5-minute score.
2. **Sign flips across horizons.** The pump pattern from the research: an
   influencer call correlates *positively* with returns at 5-60 min (the pump)
   and *negatively* at 1-30 days (the dump on late buyers). The profile
   (+0.10 at 1 h, -0.35 at 7 days) is the knowledge; averaging it to about -0.1
   would destroy both the "ride it briefly" and the "fade it later" uses.
3. **Leading vs lagging (reversed timing).** Some series correlate most strongly
   at *negative* lag: they move **after** price — e.g. social sentiment volume
   spikes after a price jump, because people post about moves that already
   happened. A lagging series can show a beautiful raw correlation and still be
   worthless for prediction. The grader separates the 2: predictive reliability
   uses **forward horizons only** (signal first, outcome later); correlation at
   negative lag is recorded separately as a *reactive* profile, useful as
   confirmation/regime context, never as a predictive score. This is also the
   defence against crediting a source for echoing price: where a signal is
   suspected of merely reflecting past returns, the grader computes a partial IC
   controlling for the asset's own recent returns, and only the residual counts.

**Cross-asset lead-lag is the same mechanism with a different subject.** The
outcome an observation is graded against need not be its own subject's return:
an observation about BTC can be graded against ETH's forward return, a
stablecoin-inflow series against BTC, a BTC liquidation cascade against the
altcoin basket. The outcome space is therefore a set of (subject, horizon)
pairs, and the reliability key includes the outcome subject. In practice the
POC grades each source against: its own subject, BTC (as the market factor),
and the asset basket it claims to inform — the registry declares which outcome
subjects a parameter is graded against, so this stays bounded and auditable
rather than an all-pairs fishing expedition.

**Guardrails on lag selection.** Scanning many lags and picking the best is a
classic way to manufacture fake correlation. So: the horizon grid is fixed in
advance per parameter kind (not searched per source), every horizon on the grid
is reported (no cherry-picking), shrinkage applies per horizon (thin horizons
stay near 0), and a horizon's score is only trusted if its sign is stable
across walk-forward windows. Event-type signals (unlocks, proposals, hacks)
are graded with an event-study variant instead of IC: abnormal return of the
subject versus the basket over the post-event window, which is the same idea —
signal first, measured outcome later, benchmark removed.

Worked example — 1 source, 3 horizons, 2 outcome subjects:

| Source observation | Outcome | 1 h | 1 day | 7 days |
|---|---|---|---|---|
| Influencer "buy" post about ALT | ALT return | +0.10 | -0.12 | -0.35 |
| Influencer "buy" post about ALT | BTC return | +0.02 | 0.00 | -0.03 |
| Exchange BTC inflow spike | BTC return | -0.05 | -0.18 | -0.10 |
| Governance proposal passes | Token return | +0.01 | +0.08 | +0.22 |

Reading: the influencer is a short-horizon positive and a medium-horizon
negative on his own coin, and noise on BTC. The inflow series is a genuinely
delayed negative for BTC. The governance signal only exists at long horizons.
Each cell becomes 1 shrinkage-adjusted score in the precomputed table; Serving
returns the cell matching the consumer's subject and horizon.

Interface:

```python
class IReliabilityScorer(Protocol):
    model_version: str
    def score(self, source_id: str, parameter_id: str,
              subject: str, horizon: str, regime: str,
              as_of: datetime) -> ReliabilityScore: ...
    # as_of = point-in-time: only outcomes resolved before as_of may be used

@dataclass
class ReliabilityScore:
    value: float            # -1.0 .. 1.0, signed; exactly +1.0 for ticks
    horizon: str            # the forward horizon this score was graded at
    n_observations: int     # resolved outcomes behind this score
    components: dict        # IC, Brier, revision/lateness/anomaly parts (audit)
    model_version: str
    computed_at: datetime   # precompute time; serving only reads snapshots
    flags: list[str]
```

### 5.3 What the Prophet research changed (swarm, 2026-12-30)

Prophet (Meta) was evaluated as a candidate for the correlation/lag work.
Verdict: **Prophet is not a correlation engine and stays out of the grading
path** — it has no cross-correlation or lag estimation at all, its extra
regressors are contemporaneous only (a lag must be created by manually shifting
a series before feeding it in, which means the lag is chosen by us, not
discovered by it), it is univariate, and it has no autoregressive structure.
On 1-minute BTC data it failed catastrophically in a uniform-protocol test
(MAE about 295x ARIMA's); on daily crypto it is mid-pack and dominated by
sequence models; and since v1.4.0 it is officially in maintenance mode,
feature-frozen.

The grader's lag machinery is therefore our own, as designed in 5.2, with the
established toolbox named explicitly:

- **Core estimator:** prewhitened Spearman cross-correlation on the fixed
  horizon grid (prewhitening = fit an AR filter to the input series, apply the
  same filter to the outcome, correlate the residuals — this stops 2
  autocorrelated series manufacturing spurious cross-correlation), computed in
  rolling windows so sign stability across windows is the significance test.
- **Validation gate:** Granger causality tests (statsmodels) confirm that a
  correlation peak survives conditioning on the outcome asset's own past —
  a p-value gate only, never the score itself. Small VAR models serve the
  cross-asset block (BTC / majors / signal jointly) where pairwise grading is
  not enough.
- **Screening only:** transfer entropy may nominate suspected non-linear leads
  for a closer look; it is unsigned, so it can never grade.
- **Not used:** dynamic time warping (it optimises an alignment and therefore
  always "finds" one; no sign, no significance test).

**2 Prophet pieces are borrowed as pre-processing**, where they are genuinely
strong:

1. **Decomposition for cleaning.** Funding, OI, volume and sentiment series
   carry real calendar seasonality (daily/weekly). 2 series that merely share
   a calendar pattern correlate spuriously. Fitting Prophet's decomposition
   (trend + Fourier seasonality + event terms) to a source series and grading
   the **residuals** removes that shared-calendar component before the IC is
   computed. Scheduled events (unlocks, FOMC, expiries) can be encoded as
   Prophet "holiday" terms with windows and stripped the same way.
2. **Changepoints for regime segmentation.** Prophet's sparse-prior changepoint
   detection on price/funding series proposes regime break dates; the grader
   uses them to segment IC computation (pre/post break) instead of averaging a
   sign flip across a break into a misleading near-0 score. Changepoints are
   proposals validated by the walk-forward sign-stability check, not facts.

Expectation set by the lead-lag literature, recorded so the grader's results
are read against it: cross-venue leads are milliseconds and partly an artefact
of the recorder's own network position; perpetuals lead spot by about 50 ms at
tick scale; and BTC-to-altcoin co-movement is overwhelmingly contemporaneous —
measured 1-hour-ahead correlation is about 0.006 despite a 0.77 contemporaneous
correlation — so popular "BTC moves, alts follow minutes later" claims should
be expected to grade near 0. Real gradeable leads for this system live at
regime/horizon scale (hours to weeks), which is what 5.2 is built for.

---

## 6. Low level — Data Serving Module

The single exit point. Consumers never read the stores directly.

![Serving sequence](diagrams/07-serving-sequence.png)

```mermaid
sequenceDiagram
    participant C as Consumer (strategy / simulator / LLM)
    participant S as Serving API
    participant CS as Clean store
    participant RS as Reliability store
    participant M as Mode transform
    C->>S: subscribe(parameters, subjects, mode, as_of / shift, capabilities)
    S->>CS: stream envelopes with ingested_time at or before serve clock
    CS-->>S: DataEnvelope
    S->>RS: lookup in precomputed in-memory snapshot (as-of serve clock, under 1 ms)
    RS-->>S: ReliabilityScore
    S->>M: join, apply mode (identity / as-of / shift + anonymise)
    M-->>S: ServedRecord (only implemented parameters)
    S-->>C: ServedRecord stream
```

Modes:

| Mode | Clock | Dates served | Used for |
|---|---|---|---|
| `live` | real now | true | paper trading, live trading |
| `replay` | simulated, advances through history | true, but only records with `ingested_time <= clock` | backtesting |
| `blind` | simulated | all timestamps shifted by the same offset, a whole number of weeks; subjects optionally anonymised | final examination of a strategy; LLM adjudication without date recognition |

Interface:

```python
class IDataService(Protocol):
    def subscribe(self, req: ServeRequest) -> Iterator[ServedRecord]: ...
    def snapshot(self, req: ServeRequest, at: datetime) -> list[ServedRecord]: ...

@dataclass
class ServeRequest:
    parameters: list[str]              # parameter_ids wanted
    subjects: list[str]                # assets / pairs / protocols
    mode: Literal["live", "replay", "blind"]
    start: datetime
    end: datetime | None               # None in live mode
    blind_shift_weeks: int = 0         # blind mode only, same offset for ALL streams
    anonymise_subjects: bool = False   # blind mode only
    consumer_id: str = ""              # capability filter reads ConsumerCapability
    cleaning_version: str = "latest"
    reliability_model_version: str = "as_of"   # "as_of" = point-in-time scores
```

Performance design (live-trading requirement):

- Serving holds the **precomputed reliability snapshot in process memory** (a hash
  map keyed by source x parameter x subject class x regime). Joining a record with
  its score is a lookup with a budget of **under 1 ms**; nothing is calculated,
  no database is touched on the serving path.
- A background refresher loads new snapshots published by the Reliability Module
  and swaps them in atomically (readers never see a half-updated table). Refresh
  triggers: the module's schedule (e.g. hourly) and "refresh if necessary" events
  — a large outcome batch resolving, an anomaly alert, a source being registered
  or disabled.
- In replay/blind modes the same mechanism loads the snapshot that was valid at
  the simulated clock, so historical scores stay point-in-time honest while the
  lookup stays just as fast.

Guarantees:

- **Uniform shift:** in blind mode 1 offset applies to every source, parameter and
  the event calendar, so all relative timing (news to reaction, funding intervals,
  sequences) is preserved exactly. Offsets are whole weeks so time-of-day and
  day-of-week stay aligned with the data.
- **No future leakage in any mode:** the serve clock is the only "now" a consumer
  can observe; records, revisions and reliability scores are all as-of the clock.
- **Determinism:** the same `ServeRequest` against the same store versions returns
  the same stream — backtests are reproducible byte-for-byte.

---

## 7. How extensibility plays out — 2 worked examples

**Example A: add a new source (e.g. a whale-alert feed).**
1. Write connector + normaliser, register `SourceDescriptor` with its parameters.
2. Ingestion starts storing records immediately; reliability starts at the prior
   and begins resolving outcomes.
3. No consumer sees anything (capability filter) until a strategy adds the new
   parameter_ids to its `ConsumerCapability` and implements handling.
4. Result: history is already accumulating while the strategy work happens later.

**Example B: add a new parameter to an existing source (e.g. exchange netflow
alongside the metrics a vendor already sends).**
1. Add `ParameterDescriptor`, extend the connector mapping, bump its version.
2. Same flow as A: stored at once, served only to consumers that implement it,
   dropped (and counted) at every other consumer boundary.

---

## 8. Exchange-native series — what they are, in practice

"Exchange-native" means series the exchange itself computes and publishes, as
opposed to raw market events (trades, book updates). They arrive through the same
feeds, in the same envelopes, but their values are the exchange's own calculations:

| Series | What it is | Practical use |
|---|---|---|
| Funding rate | Periodic payment between longs and shorts on a perpetual, typically every 8 h; the rate the exchange sets | It is money we will actually pay or receive — the funding-carry strategy from the research lives on this series; also a crowded-positioning gauge |
| Open interest (OI) | Total value/number of open perpetual contracts | A sharp OI drop marks a liquidation cascade — the post-flush mean-reversion setup needs OI to confirm the flush happened |
| Mark price | The exchange's smoothed "fair" price, used to trigger liquidations instead of the last traded price | Knowing mark vs last price tells us how close positions are to liquidation cascades; backtests must liquidate on mark, not on last trade |
| Index price | Weighted average of the asset's price across major spot venues, published by the exchange | The anchor for mark price; divergence between 1 venue and the index is an anomaly input |
| Liquidation feed | Stream of forced position closures as they happen | Real-time cascade detection; input to both strategies and the anomaly layer |
| Long/short ratios | Exchange-published ratio of long vs short accounts or positions | Crowd positioning overlay — a classic contrarian input at extremes |
| Taker buy/sell volume | Exchange-aggregated aggressive buy vs sell volume | Order-flow proxy when we do not record the full book |

Reliability treatment (decided in review, 2026-12-30): these are derived data,
not market events, so they do **not** get the ticks' 1.0 — a venue's calculation
can be misleading, smoothed, or simply wrong, and venues have published wrong
funding and OI figures before. Instead the whole class is registered with a
**trusted-class prior of 0.8** (registry override per parameter allowed):
high out of the box, because for funding and mark price the published number is
also *operationally* what the exchange settles and liquidates on — but from
there the grader takes over. Restatements (captured by the `revised` flag),
cross-venue divergence and measured predictive performance pull the score down
or let it climb toward a cap of 0.95; it can never reach 1.0. While evidence is
thin the score carries the `prior_based` flag, so a consumer can tell an assumed
0.8 from an earned 0.8.

## 9. Storage — where all of this lives

The data will be large, and it is 2 very different kinds of large:

- **Market data dominates volume.** Indicative sizes for 1 liquid pair:
  trades roughly 1-5 GB/month raw; full book updates 10-50x that. Text and
  knowledge data (news, macro series, forum posts, governance) is large in
  *breadth* — economics, politics, crypto news — but small in bytes next to
  ticks: mostly text, megabytes to a few gigabytes a month, growing forever.
- **Tiered storage, 1 rule per tier:**
  - *Hot (serving):* the in-memory reliability snapshot + the recent market data
    the live system is actively using, on the trading machine's SSD.
  - *Warm (queryable history):* columnar Parquet files, partitioned by
    source / parameter / day, zstd-compressed (tick data typically compresses
    about 10x), queried with DuckDB — no database server to run for the POC.
  - *Cold (archive):* older data moved to cheap bulk storage (external drive or
    a storage box / object storage); book data is downsampled with age
    (full depth kept for the recent months, 1-second snapshots for the last
    year, 1-minute bars beyond that), trades and all knowledge data kept whole.
- **Knowledge data** is stored as raw documents (the untouched article/post/page)
  in the raw store plus its envelope; extracted facts and sentiment are separate
  derived records pointing back at the document, so an extraction can be redone
  with a better model later without re-scraping.
- **Growth plan:** the partition layout is storage-agnostic, so moving warm/cold
  tiers from a local disk to object storage later is a file copy, not a redesign.
  A single machine with a multi-TB SSD covers the POC and the first year at
  1 exchange and a handful of pairs; the design does not need a cluster.

## 10. Open questions for discussion

Resolved in review, 2026-12-30: reliability is precomputed and served from an
in-memory snapshot (under 1 ms lookups); new sources start at 0.0; the score is a
single signed value in [-1.0, 1.0] (no separate signed_skill field); registries
are plain YAML files for the POC; storage is tiered Parquet + DuckDB for the POC.

Still open:

1. Blind mode: shift in whole weeks only, or also allow whole days with a warning?
2. Combiner: is the proposed B + fixed penalties the right POC starting point,
   and what refresh cadence — hourly, or also on every outcome batch?

Resolved in review, 2026-12-30 (later): exchange-native series are not ticks —
they start at a trusted-class prior of 0.8, are graded like everything else,
and are capped at 0.95 (section 8).
