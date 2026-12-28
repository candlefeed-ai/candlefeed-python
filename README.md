> **CandleFeed closed on 31 December 2026 at 23:59 UTC.** This package can no longer fetch data: the CandleFeed API it calls has shut down and all API keys are revoked. Its offline tools, which read files you already downloaded, don't call the API. There won't be any further releases. You may keep using data you downloaded while your account was active, for your own internal use, as the CandleFeed Terms ([candlefeed.ai/terms](https://candlefeed.ai/terms)) allow; the rules against reselling or redistributing it still apply. Contact: support@candlefeed.ai.

# candlefeed

**The official Python client for [CandleFeed](https://candlefeed.ai/?utm_source=pypi&utm_medium=readme) — crypto market data that lands straight in a pandas DataFrame.**

OHLCV, funding rates, open interest, liquidations, long/short ratio, taker volume, basis, and Deribit options — across Binance (perp + spot), Bybit, OKX, dYdX, Hyperliquid, Huobi and Deribit. Auth, cursor pagination, and rate limits are handled for you. One call, one DataFrame.

REST only — there is no WebSocket feed and no announced date for one.

```bash
pip install candlefeed
```

## Time to first DataFrame

You'll need an API key: [get a free one](https://candlefeed.ai/signup?utm_source=pypi&utm_medium=readme&utm_campaign=client). Free plan, no card, takes about a minute.

```python
from candlefeed import CandleFeed

cf = CandleFeed(api_key="cf_live_...")          # or set CANDLEFEED_API_KEY
df = cf.get_ohlcv("BTCUSDT", interval="1h", max_rows=5)   # one request, five rows
print(df)
```

```
                              open      high       low     close      volume   quote_volume
time
2026-06-06 18:00:00+00:00  69841.0   70120.5   69770.0   70011.2   1183.42   8.27e+07
2026-06-06 19:00:00+00:00  70011.2   70250.0   69905.1   70180.9   964.18    6.77e+07
...
```

The frame is indexed by a tz-aware `DatetimeIndex` and every numeric column is a float — ready for `.resample()`, `.rolling()`, or a backtest loop. An empty answer has the same columns on an empty `DatetimeIndex`.

Rows come back oldest first. Without `start` the Free plan starts 30 days ago and paid plans start at the beginning of the archive, so `max_rows=5` gives the first five hours of that range, not the latest five.

## Authentication

Pass your key directly or via the environment:

```python
cf = CandleFeed(api_key="cf_live_...")
```

or set the key in your shell and let the client read it:

```bash
export CANDLEFEED_API_KEY=cf_live_...
```

```python
cf = CandleFeed()
```

Get a free key at **[candlefeed.ai/signup](https://candlefeed.ai/signup?utm_source=pypi&utm_medium=readme&utm_campaign=client)**.

| Tier | Requests/day | Max rows/request | Symbols | Datasets | History | Exchanges |
| --- | --- | --- | --- | --- | --- | --- |
| Free | 100 | 1,000 | BTC, ETH, SOL, XRP, DOGE | OHLCV + funding | last 30 days | Binance |
| Builder | 1,000 | 10,000 | all | Binance REST datasets; L2 sample days only | full | Binance |
| Advanced (id `pro`) | 10,000 | 50,000 | all | + Deribit options; L2 sample days only | full | all venues |
| Pro (id `pro_depth`) | 10,000 | 50,000 | all | Advanced + full published L2 archive | full | all venues |

Builder ($29/month) includes Binance REST datasets; Advanced ($99/month) adds other venues and Deribit options. Both include L2 sample days only: the 1st of each month from July to November 2026, subject to the 10 GiB monthly allowance. Pro ($149/month) adds the full published L2 archive: book from 2026-06-04 and trades from 2026-06-06 for the original 10 symbols; the other 15 symbols start on 2026-09-26. First days are partial.

Everything beyond Binance — Bybit, OKX, dYdX, Hyperliquid, Huobi, Deribit — needs Advanced or higher.

## Endpoints

| Method | Data | Key params |
| --- | --- | --- |
| `get_ohlcv` / `get_candles` | OHLCV candles | `symbol, exchange, interval, start, end, max_rows` |
| `get_funding_rates` | Per-exchange funding | `symbol, exchange, ...` |
| `get_funding_rates_aggregated` | OI-weighted funding across venues | `symbol, interval, exchanges` |
| `get_open_interest` | Open interest | `symbol, exchange, interval` |
| `get_liquidations` | Liquidation events (tick or bucketed) | `symbol, exchange, side, interval` |
| `get_liquidations_aggregated` | Pre-aggregated liquidation history | `symbol, exchange, interval` |
| `get_long_short_ratio` | Long/short positioning (historical top_account has mixed metrics; see API docs) | `symbol, exchange, interval, ratio_type` |
| `get_taker_volume` | Taker buy/sell volume | `symbol, exchange, ...` |
| `get_basis` | Futures basis / premium | `symbol, exchange, interval` |
| `get_combined` | Time-aligned multi-dataset frame | `symbol, interval, fields` |
| `get_options` | Deribit options chain + greeks | `currency, instrument_name, expiry` |
| `symbols` / `exchanges` / `datasets` / `status` | Metadata | — |

**Intervals** — OHLCV: `1m 5m 15m 1h 4h 1d` · aggregated funding: `1h 4h 1d` · open interest: `5m 15m 1h 4h 1d` · bucketed liquidations: `1m 5m 15m 1h 4h 1d` · aggregated liquidations: `1h 4h 6h 8h 12h 1d` · long/short ratio: `5m 15m 1h 4h 1d` · basis: `5m 1h 4h`. The same lists are importable as `candlefeed.OHLCV_INTERVALS`, `candlefeed.BASIS_INTERVALS`, and friends.

## How far back the data goes

The honest version, because a backtest will find out anyway. Full matrix at **[candlefeed.ai/coverage](https://candlefeed.ai/coverage/?utm_source=pypi&utm_medium=readme)**.

| Dataset | Depth |
| --- | --- |
| OHLCV | Binance spot 2017 · Binance perp 2019 · OKX BCH Dec 2019 / BTC Mar 2020 · Bybit Dec 2020 · Hyperliquid 1d 2023 / 4h 2024 / 1h 2025 / 1m–15m 2026 · dYdX 2025 |
| Funding rates | Binance 2020 · Hyperliquid from 2023-05-12 (BTC/ETH/SOL and 7 others; later contracts from their HL listing), every 8 hours to 2023-06-07, hourly from 2023-06-08 · OKX Dec 2025 · Bybit Jan 2026 · dYdX Mar 2026 |
| Open interest | Binance BTCUSDT Sep 2020, 15 more symbols Dec 2021 · other venues Mar 2026 |
| Liquidations — aggregated | `1d` runs from each contract's listing: Binance 2019-09, Bybit 2020-01, OKX/Huobi 2022-04, Hyperliquid 2026-05. Sub-daily buckets are forward-built (2023→2026 by venue) — use `interval="1d"` for multi-year work |
| Liquidations — tick | From late May 2026: OKX 05-27, Binance/Bybit 05-28 (forward-collected), Hyperliquid 05-28 (rebuilt from node fill data), Huobi 06-02. No pre-2026 tick history anywhere |
| Long/short ratio, taker volume | Binance only. Ratio from 2020-05 (daily in parts of 2020–2022). Taker volume: BTC daily from 2019-09-25, 5-minute from 2020-01-01. Symbols added June 2026 start then |
| Basis (spot–perp) | Binance only, all 52 symbols — 5m from 2026-04-27, 1h from 2025-12-10, 4h from 2025-05-31 |
| Deribit options | Rolling ~60-day API window (older snapshots archived); greeks native from Jun 2026, Black-76 before that |

Hyperliquid liquidations (tick and aggregated) come from Hyperliquid's node fill data and start on 2026-05-28; new rows usually land 3 to 4 hours after the liquidation. We rebuilt the series on 10 October 2026 because the earlier rows were TWAP order fills, not liquidations. If you fetched Hyperliquid liquidations before then, download them again. Each Hyperliquid liquidation row sums the liquidated fills that share a time, side and price, so `count` counts rows, not individual fills. If we ever switch a dataset off, its calls raise `CandleFeedError` with code `dataset_paused` (HTTP 404).

Symbol universe: 52 on Binance, 50 Bybit, 45 OKX, 19 Hyperliquid, ~5 dYdX.

Where an endpoint knows its own depth it tells you: `meta.history_from` and `meta.source` come back on each frame as `df.attrs["meta"]`, taken from that call's own responses. `cf.last_meta` still holds the most recent response's `meta`, but it's shared by every thread using the client, so read the frame's copy.

## Date ranges auto-paginate

Ask for a window and the client transparently follows the API's `next_cursor` until the range is complete, concatenating into one DataFrame. This example reaches back further than 30 days, so it needs Builder or above; on Free, use dates from the last 30 days:

```python
df = cf.get_funding_rates(
    "BTCUSDT", exchange="binance",
    start="2026-01-01", end="2026-03-01",
)            # many pages → a single tidy frame
```

Every page is a request against your daily quota (100 a day on Free), so the paging parameters matter:

| Parameter | Meaning |
| --- | --- |
| `max_rows` | Cap on the rows returned. The client stops as soon as it has them, and asks for no more than that per request. |
| `page_size` | Rows per request. Defaults to 10,000 (5,000 for `get_combined` and `get_liquidations_aggregated`); the server trims it to your plan's maximum, so Free gets 1,000 and Builder 10,000. Advanced and Pro allow 50,000, but the default stays at 10,000 so a page of wide rows (options chains, combined) finishes well inside the 60-second request deadline and 64 MiB body cap. For pulls of millions of rows on those plans, `page_size=50_000` takes a fifth of the requests. `get_combined` has its own caps because its rows are wider: 500 on Free, 5,000 on Builder, 25,000 on Advanced and Pro, 50,000 on Enterprise. `get_liquidations_aggregated` takes at most 5,000 on every plan, and the client cuts a larger value to that. |
| `limit` | The older name for `page_size`. It is not a row cap: `limit=5` pages through the whole range five rows at a time. A `limit` under 1,000 on a paging call without `max_rows` raises a `UserWarning` that says so. |
| `paginate=False` | One request only. |
| `cursor` | Continue from a server cursor, such as `e.resume_cursor` below. Pass it back exactly as you got it. |

When `max_rows` or `paginate=False` stops before the end of the range, `df.attrs["has_more"]` is `True` and
`df.attrs["next_cursor"]` is the cursor to continue from. Pass it as `cursor=` rather than restarting at the
last timestamp: `start` is inclusive, so `start=df.index[-1]` returns the rows at that time again, and on
endpoints with several rows per timestamp (options chains, tick liquidations, long/short with `ratio_type="both"`)
nudging `start` forward skips the ones you haven't had yet.

```python
first = cf.get_options(currency="BTC", start="2026-10-01", max_rows=50_000)
if first.attrs["has_more"]:
    rest = cf.get_options(currency="BTC", cursor=first.attrs["next_cursor"], max_rows=50_000)
```

The client asks each request for no more than the rows still wanted, so `next_cursor` is the API's own cursor
and marks exactly where the returned rows end. The exception is long/short with `ratio_type="both"` at 15m and
above, which returns whole buckets and can send a row more than asked for. If `max_rows` cuts such a page,
`df.attrs["truncated"]` is `True` and `next_cursor` is `None`: there's no cursor for a point inside a bucket, so
that export can't be resumed mid-page. Drop `max_rows` and let the client page through with the API's cursor, or
pick a `max_rows` that ends on a bucket boundary.

Paging follows the API's `next_cursor` verbatim and stops when there is none or a page comes back empty.
Cursors are opaque: some endpoints send a compound value rather than a timestamp, so never parse one or pass it
as `start`.

If a request fails partway through a long range, the exception carries the rows already fetched as
`e.partial` (a DataFrame) and `e.resume_cursor`, the cursor the failed request sent. Repeat the call with the
same arguments plus `cursor=e.resume_cursor`, then `pd.concat([e.partial, rest])`:

```python
import pandas as pd
from candlefeed import CandleFeedError

try:
    df = cf.get_ohlcv("BTCUSDT", interval="1m", start="2026-09-01", end="2026-10-01")
except CandleFeedError as e:
    if e.resume_cursor is None:
        raise
    rest = cf.get_ohlcv("BTCUSDT", interval="1m", start="2026-09-01", end="2026-10-01", cursor=e.resume_cursor)
    df = pd.concat([e.partial, rest])
```

`get_liquidations_aggregated` has no cursor. It returns `meta.total` instead, and the client keeps asking, each
time from the open of the bucket after the last one returned, until it has every row. The API returns whole
buckets from a bucket-aligned start; earlier API versions rebuilt the bucket before it on 8h rollups, so the
client still leaves room for one extra row and drops any bucket it already has. A request that brings nothing
new while rows remain raises `CandleFeedError` (code `incomplete_result`)
rather than returning a short frame. Its exceptions carry `e.resume_start` (pass it as `start`) instead of a
cursor: the open of the bucket after the last complete one in `e.partial`. A `start` on a bucket open returns
buckets from that open on, so `pd.concat([e.partial, rest])` has no duplicate or partial bucket. Passing `limit` on its own keeps the old single-request behaviour and warns when that page holds fewer
rows than `meta.total`.

## Multi-exchange, time-aligned

Cross-venue funding needs Advanced or above (Builder gets Binance only), and the combined frame with open interest and liquidations needs Builder or above:

```python
agg = cf.get_funding_rates_aggregated(
    "BTCUSDT", interval="1h",
    exchanges=["binance", "bybit", "okx"],
    start="2026-09-01",
)
agg[["weighted_funding_rate", "total_oi_usd", "exchange_count"]].tail()
agg.attrs["funding_rate_basis"]   # "per_hour"
```

`weighted_funding_rate` is a rate per hour at every interval, not per settlement and not the bucket's total:
each venue's settlement is divided by its own settlement hours before the OI weighting, so Hyperliquid's hourly
prints and Binance's 8-hour prints can be averaged. A Binance-style per-8h figure is `rate * 8`, and a simple
annual rate is `rate * 24 * 365`. `get_funding_rates` returns each venue's raw rate per settlement with its
`interval_hours`; divide by it before comparing venues. `get_combined`'s `funding_rate` is the raw rate per
settlement too.

```python
panel = cf.get_combined(
    "BTCUSDT", interval="1h",
    fields=["ohlcv", "funding_rate", "open_interest", "liquidations"],
    start="2026-09-01",
)   # OHLCV timeline; funding + OI forward-filled, liquidations summed per candle (0 when none)
```

## Order book (L2) and tick trades: daily files

Binance USD-M order book diffs with REST snapshots (`"book"`) and raw tick trades (`"trades"`) come as
daily Parquet files, not DataFrames. `download_l2` fetches them, checks each file's size and SHA-256,
and skips anything already on disk with a matching hash, so a rerun picks up where it stopped.
Downloads need CPython on Linux or macOS: files are written with directory-relative, no-follow
operations so nothing can be redirected outside `dest_dir`, and on platforms without them (Windows)
`download_l2` refuses to run rather than fall back to weaker path checks.

```python
cf = CandleFeed(api_key="cf_live_...")
out = cf.download_l2("book", "BTCUSDT", "2026-09-01", "2026-09-30", "data/")
# data/book/binance/BTCUSDT/2026-09-01/depth/00.parquet ... depth/23.parquet, snapshot.parquet, manifest.json
print(len(out["downloaded"]), "files,", out["bytes"] / 1e9, "GB")
print(out["missing"])   # days not available, each with a reason
```

`cf.l2_files(dataset, symbol, start, end)` returns the listing itself: per day the files (name, size,
sha256, a download link valid for 15 minutes) and a QC summary from that day's manifest. Pro and
Enterprise get every day. Other plans get the 1st of each month from July to November 2026, up to 10 GiB of new files per account
per month; downloading the same file again that month doesn't count twice. When an allowance runs out
the client raises `QuotaExceededError` straight away instead of retrying.

`cf.l2_coverage()` and `cf.l2_gaps()` return the public coverage table and gap log (no plan needed).

A few sample days can be downloaded without an account (version 0.3.2 or later), with the same checks:

```python
from candlefeed import CandleFeed

public = CandleFeed(public=True)        # never sends a key
print(public.l2_sample()["samples"])    # the days on offer
public.download_l2_sample("BTCUSDT", "2026-10-01", "data/")
```

### Rebuilding the book

`candlefeed.l2book` turns a downloaded `book` day into an order book you can query. It needs pyarrow:

```bash
pip install "candlefeed[l2]"
```

```python
from candlefeed.l2book import L2Book

book = L2Book.load("data/", "BTCUSDT", "2026-09-01")       # one day, or pass an end date for a range
view = book.book_at("2026-09-01T13:05:00Z", levels=10)    # top 10 a side after every event up to then
print(view.best_bid, view.best_ask, view.spread_bps)
print(view.bids.head())                                    # price, qty, best first

spreads = book.spread_series("1s")                         # bid, ask, mid, spread, spread_bps
depth = book.depth_at("2026-09-01T13:05:00Z", bps=[10, 50])  # base and quote size within 10 and 50 bps of mid
for v in book.iterate("2026-09-01T13:00Z", "2026-09-01T14:00Z", every="1min"):
    ...
```

It applies the published rule: anchor on a snapshot that isn't `in_gap`, apply the first event with
`u >= lastUpdateId` whole even when the snapshot's id falls inside it (the straddle case: 848 of the
861 BTCUSDT snapshots on 25 September 2026), and drop the book at every break in the update chain until a snapshot anchors it
again. Moments with no trustworthy book raise `BookUnavailable` in `book_at` and come back as NaN in
`spread_series`. `book.segments()` lists the unbroken stretches of the day and when each was anchored.
Each query anchors on the latest snapshot at or before it, so results don't depend on where you start
reading. A 10-million-row synthetic day loads in under a second and gives a one-second spread series
for the full day in about 4 seconds on an M-series Mac; a BTC day has about 100 million rows. Real-day runtime and peak memory have not been validated; synthetic timings are not production benchmarks.

Depth outside the anchor snapshot's known price window is partial. Report completeness per band and exclude incomplete samples from full-depth statistics. `depth_at` and `spread_series(depth_bps=...)` carry a `*_complete` flag per band, and
`book_at` returns only levels inside the window (`bids_complete`/`asks_complete` say when that's fewer than
asked for; an empty side has no best price). Days are checked against their manifest before use, so an
incomplete or mixed download raises `IncompleteDay`, and a moment after the last loaded event raises
`BookUnavailable`. `row_cache_bytes` (default 2 GiB) limits the decoded diff rows kept between queries, and an hour file that wouldn't fit in it is refused. It isn't a bound on the rebuild's total memory: the event index (about 80 bytes per diff event, roughly 70 MB for a BTCUSDT day), the decoded snapshots, Arrow's read buffers and any series you build come on top. Hard per-file caps are checked from each footer before decoding: snapshot files at 2 million rows and 512 MiB decoded, hour files at 2 GiB decoded, footers at 64 MB, with column types validated and strings read as dictionaries. The manifest has to be the one for that exchange, symbol, date and generation, every
file has to sit under its full published key, and each file's rows have to carry the requested symbol.
The SHA-256 checks prove the files are consistent with what CandleFeed published for that day. They aren't a signature: hashes delivered by the same service as the files can't detect that service itself being compromised or malicious.

## Freqtrade: backtest on CandleFeed history

`candlefeed-freqtrade` writes CandleFeed candles and funding into a Freqtrade data directory, in the layout Freqtrade 2026.10's data handlers read, so `freqtrade backtesting` runs without `freqtrade download-data`. A [free key](https://candlefeed.ai/signup?utm_source=freqtrade&utm_medium=readme) covers BTC, ETH, SOL, XRP and DOGE (USDT) for the last 30 days.

```bash
pip install "candlefeed[freqtrade]"          # adds pyarrow for feather/parquet
export CANDLEFEED_API_KEY=cf_live_...
candlefeed-freqtrade --pairs BTC/USDT:USDT ETH/USDT:USDT --timeframes 15m --days 30 \
    --datadir user_data/data/binance
freqtrade backtesting --config config.json --datadir user_data/data/binance \
    --strategy MyStrategy --timeframe 15m --timerange 20261017-20261114
```

`--exchange binance` (the default) is Binance USD-M perpetuals and writes Freqtrade futures files; `--exchange binance_spot` writes spot files. Both go in the same `binance` data directory, as Freqtrade expects:

```
user_data/data/binance/BTC_USDT-1h.feather                          spot candles
user_data/data/binance/futures/BTC_USDT_USDT-15m-futures.feather    perp candles
user_data/data/binance/futures/BTC_USDT_USDT-1h-funding_rate.feather
user_data/data/binance/futures/BTC_USDT_USDT-1h-mark.feather
```

Candles are `date` (UTC) plus `open, high, low, close, volume`, with `volume` in the base coin as Freqtrade expects. Timeframes are the ones CandleFeed serves: `1m, 5m, 15m, 1h, 4h, 1d`. The default format is feather; `--data-format parquet` works if your config sets `"dataformat_ohlcv": "parquet"`.

Freqtrade charges funding in a futures backtest by multiplying each settlement's rate by the `open` of the mark-price candle at that time. The funding-rate file holds every settlement CandleFeed has, at Binance's own interval for that contract (8h, 4h or 1h). The mark file is not an hourly mark-price series: it has one row per settlement, with open, high, low and close all set to the mark price Binance reported for that settlement, and volume 0. That's exactly the number Freqtrade's fee calculation reads, but don't use the mark file as a price series in a strategy. The funding-rate file uses the two-column layout (`date, funding_rate`) Freqtrade introduced in 2026.8, so futures exports need Freqtrade 2026.8 or later; spot files load in older versions too. Freqtrade fills the hours between settlements forward when it loads the file and logs `Missing data fillup for BTC/USDT:USDT, 1h: before: 85 - after: 673`; that's the mark file, and it's expected.

Missing candles are counted and reported, never filled in, and the candle still open at export time is left out, including one an earlier run or another tool wrote before it closed. Running the same command again fetches from the last candle on disk onwards, so that candle is replaced with the final one. Every funding settlement needs a mark price. A mark row already in the file is kept and used; CandleFeed's mark only fills settlements the file lacks. If one of those has no mark price in CandleFeed (or, with `--no-incremental` or a fresh export, any settlement does), Freqtrade would skip it or charge it at another settlement's price, so neither funding file is written for that pair and the exporter lists the settlement times (pass `--no-funding` or pick a `--timerange` that avoids them). Funding rates returned for the range replace overlapping rates already in the funding-rate file; mark rows already there are unchanged. Funding is three rows a day on an 8h contract, so every run, reruns included, refetches the whole range's settlements and then checks the files as they'd be written, older rows included: each settlement in the funding-rate file needs a finite rate and a positive mark price at the same time, or neither file is written. That's one funding request per pair for a free key's 30 days; a longer range takes one request per page of settlements (up to 1,000 rows a page on Free, 10,000 on paid plans), and it takes them again on every run. The refetch is also how an interrupted write gets repaired. Rows already in a mark file are never changed. If Freqtrade downloaded an hourly mark file, every candle in it stays as it was, and the exporter only adds rows for settlements the file doesn't have, priced at CandleFeed's settlement mark, which can differ slightly from the open of Binance's hourly mark candle. If an existing row at a settlement time has a zero, negative or missing open, the pair is refused, not overwritten; move the mark file aside or pass `--no-incremental` to rebuild both files. Freqtrade only charges at funding-rate rows, so the extra hours don't change the fees. A file already on disk in another layout is reported and left alone; `--no-incremental` replaces it, and if CandleFeed has no rows for that range it leaves the file alone and says so instead of reporting success. Files are written to a temporary name and renamed into place, so an interrupted run can't leave half a file. `--open-interest` adds `...-open_interest` files (`open_interest_amount` in the base coin, `open_interest_value` in USDT), which a strategy can read with `self.dp.get_pair_dataframe(pair, "1h", candle_type="open_interest")`; each row is CandleFeed's last 5-minute reading in the bucket, stamped with the bucket's start. Open interest needs the Builder plan.

If your plan doesn't cover a request (older than 30 days on Free, another symbol, open interest), the export stops at the first refusal, keeps the files already written and says what the Builder plan adds. The same thing from Python:

```python
from candlefeed.freqtrade import export_freqtrade

result = export_freqtrade(["BTC/USDT:USDT"], timeframes=["1h"], days=30, datadir="user_data/data/binance")
for f in result.files:
    print(f.kind, f.pair, f.rows_written, f.missing, f.path)
# A refused file or a plan limit doesn't raise: it lands in result.refused or result.error.
if not result.ok:
    raise SystemExit("\n".join(result.refused + [result.error or ""]).strip())
```

Binance's `1000PEPE/USDT:USDT` isn't exported: CandleFeed stores that contract in per-coin units, so its prices wouldn't match Freqtrade's market. A worked example with real output is at [candlefeed.ai/docs/freqtrade](https://candlefeed.ai/docs/freqtrade?utm_source=freqtrade&utm_medium=readme).

## hftbacktest: queue-aware backtests on the order book

`candlefeed-hftbacktest` turns downloaded order-book days into the event files [hftbacktest](https://github.com/nkaz001/hftbacktest) 2.4.4 replays: one NumPy `.npz` per hour holding a `data` array in hftbacktest's `event_dtype`, plus `candlefeed_hftbacktest.json` with the file list and counts. The book is rebuilt by the same rule as `L2Book`; a break in the update chain writes a clear on both sides and nothing more until the next snapshot. hftbacktest 2.4.4 needs numpy below 2.3, which gives wrong answers on Python 3.14, so run it on Python 3.11 to 3.13 (the converter refuses that combination).

```bash
pip install "candlefeed[hftbacktest]" "hftbacktest==2.4.4"
python -c "from candlefeed import CandleFeed; CandleFeed(public=True).download_l2_sample('BTCUSDT', '2026-10-01', 'data/')"
candlefeed-hftbacktest --symbol BTCUSDT --start 2026-10-01 --data-dir data --out hbt --latency 4ms
```

`--latency` has no default: pass a constant such as `4ms`, which sets `local_ts = exch_ts + 4 ms` on every row. Receive-time latency (`recv`) isn't offered in this version, because our recorded receive times include pauses on the capture node of up to several seconds. `exch_ts` is Binance's transaction time `T`, except where `T` steps backwards within a stream (rows from two of our nodes meeting): that row is held at the previous row's time and counted under `depth_exch_ts_raised` or `trade_exch_ts_raised`. A snapshot goes in at the earlier of its own `T` and the `T` of the diff it anchors, which those counters don't count. `--trades` adds the day's trades file, if you've downloaded it with a key, so hftbacktest can fill orders resting at the touch; without it, fills only happen when the opposite best price moves through an order. It keeps `MARKET` trades and the trades our nodes recovered over REST, which the collector writes without an order type; a live trade with no order type or any other type is dropped and counted. A trades file holding a trade timed outside its UTC day stops the run with an error naming the file, the day and the trade time, since our collector files trades by trade time. `candlefeed_hftbacktest.json` lists the files in order, names any day with no usable snapshot to anchor its diffs, and has our recorded receive-latency percentiles per day (`recorded_recv_latency_*`, depth and live trades); it's deleted before the first file is replaced and rewritten only after the last one. Any account, a [free key](https://candlefeed.ai/signup?utm_source=hftbacktest&utm_medium=readme) included, gets the 1st of each month from July to November 2026 (1 October and 1 November only for the fifteen symbols added on 26 September); Pro has every recorded day. From Python, `candlefeed.hftbacktest.convert_l2(data_dir, symbol, start, end, out_dir, latency="4ms", trades=False)` returns the file paths and counts. A worked example with real output is at [candlefeed.ai/docs/hftbacktest](https://candlefeed.ai/docs/hftbacktest?utm_source=hftbacktest&utm_medium=readme).

## Error handling

Every API error maps to a typed exception carrying the API `code` and `message`:

```python
from candlefeed import (
    CandleFeed, AuthenticationError, TierRestrictedError,
    InvalidParameterError, RateLimitError,
)

cf = CandleFeed(api_key="cf_live_...")
try:
    df = cf.get_options(currency="BTC")
except TierRestrictedError as e:
    print(e.message)        # "...requires the Advanced plan or higher... Upgrade at https://candlefeed.ai/pricing"
except RateLimitError as e:
    print("limit resets at", e.reset_at, "in", e.retry_after, "seconds")
except (AuthenticationError, InvalidParameterError) as e:
    print(e.code, e.message)
```

| Exception | HTTP | When |
| --- | --- | --- |
| `AuthenticationError` | 401 | missing / invalid / revoked key |
| `TierRestrictedError` | 403 | symbol, dataset, exchange, or history window above your plan |
| `InvalidParameterError` | 400 / 422 | bad symbol, interval, or timestamp |
| `RateLimitError` | 429 | short waits retried first; the daily request limit (or any wait over `max_retry_wait`) raises at once |
| `QuotaExceededError` | 429 | L2 monthly sample allowance or daily download limit reached; not retried |
| `CandleFeedError` | — | base class; network / unexpected errors |

On HTTP 429 the client reads `Retry-After` (seconds or an HTTP date) or `X-RateLimit-Reset`. A wait of up to `max_retry_wait` seconds (default 60) is slept through and retried, and every other retry wait (backoff after network errors, 429s without a wait header and 5xx) is cut to `max_retry_wait` too, so `max_retry_wait=0` retries at once, with waits over 5 s logged at WARNING on the `candlefeed` logger. A longer wait, such as the daily request limit that resets at 00:00 UTC, raises `RateLimitError` straight away with `retry_after` and `reset_at` set, instead of blocking until midnight. `CandleFeed(max_retry_wait=None)` restores the old wait-however-long behaviour. HTTP 500, 502, 503 and 504 are retried with backoff too; pages already fetched are kept. Remaining-quota headers are exposed on `cf.last_rate_limit`.

## Requirements

Python ≥ 3.9, `requests`, and `pandas`. That's the whole dependency surface. The `[l2]` extra adds `pyarrow` and `numpy` for the order book files, `[freqtrade]` adds `pyarrow` for `candlefeed-freqtrade`, and `[hftbacktest]` adds `pyarrow` and `numpy` for `candlefeed-hftbacktest`.

## Links

- Free API key — **[candlefeed.ai/signup](https://candlefeed.ai/signup?utm_source=pypi&utm_medium=readme&utm_campaign=client)**
- Site — **[candlefeed.ai](https://candlefeed.ai/?utm_source=pypi&utm_medium=readme)**
- Pricing — **[candlefeed.ai/#pricing](https://candlefeed.ai/?utm_source=pypi&utm_medium=readme#pricing)**

The software is MIT-licensed. CandleFeed data, including samples, is licensed for internal use under Terms §5.3. Published charts, statistics, and research must not include Raw Data or Substantially Raw Derivatives.
