# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A bot that reads trade signals from a Telegram channel and executes them on Binance. LONG (`BUY`) → **Spot**: market entry sized in fixed USDT + OCO (TP/SL). SHORT (`SELL`) → **Futures USDT-M** (when `FUTURES_SHORTS`, default on): Spot can't short without holding the coin, and the signal source (crypto-price-alerts) emits almost only SHORTs. Dependencies in `requirements.txt` (`restart-bot.sh` installs them).

## Commands

```bash
pip3 install -r requirements.txt
```

Run the bot:
```bash
python3 main.py
```

Run tests:
```bash
python3 -m pytest tests/ -v
python3 -m pytest tests/test_trading_executor.py::test_buy_blocked_when_usdt_balance_insufficient -v  # single test
```
`tests/conftest.py` stubs the `binance` package with fakes if `python-binance` isn't installed, so the test suite runs without Binance credentials or network access. All Binance interaction in tests goes through a mocked `client` attribute on `TradingExecutor`.

## Configuration (`.env`)

- `BINANCE_API_KEY`, `BINANCE_API_SECRET` — Binance credentials.
- `BINANCE_TESTNET` — `True`/`False`; selects Spot testnet vs. real trading (`trading_executor.py`).
- `BINANCE_SPOT_TESTNET_API_KEY`, `BINANCE_SPOT_TESTNET_API_SECRET` — Spot testnet (testnet.binance.vision) keys, used only when `BINANCE_TESTNET=True`, so the real keys in `BINANCE_API_*` stay untouched. Missing → falls back to `BINANCE_API_*` with a warning (real keys on testnet = -2015 on every order).
- `TRADE_SIZE_USD` — fixed USDT size per trade (default `10.0`). The quantity parsed from the Telegram signal is **ignored** for entry sizing — `execute_order` always recomputes quantity from `TRADE_SIZE_USD / entry_price`.
- `FUTURES_SHORTS` — `True` (default) routes SHORT to Futures USDT-M; `False` = old Spot SELL path (needs the coin in balance).
- `BINANCE_FUTURES_TESTNET` — default `True`, **independent of `BINANCE_TESTNET`**: going real on shorts must be explicit.
- `BINANCE_FUTURES_API_KEY`, `BINANCE_FUTURES_API_SECRET` — Futures testnet (testnet.binancefuture.com) has its own keys, different from Spot testnet. Fall back to `BINANCE_API_*`.
- `FUTURES_LEVERAGE` (default `1`, ISOLATED margin), `FUTURES_MAX_NOTIONAL_USD` (default `5000`) — cap because Futures qty comes from the signal (risk / SL distance), not `TRADE_SIZE_USD`.
- `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHANNEL_ID` — used by `telegram_listener_bot.py` (the listener actually wired up in `main.py`).
- `RISK_PER_TRADE_USD` — used only by the `ENTER_RAW` inline-button fallback path in `telegram_listener_bot.py`, to derive quantity from entry/stop distance and risk multiple.
- `TELEGRAM_API_ID`, `TELEGRAM_API_HASH`, `TELEGRAM_PHONE_NUMBER`, `TELEGRAM_CHANNEL_USERNAME` — used only by `telegram_listener.py`, a Telethon-based userbot listener that is **not** wired into `main.py` (legacy/alternate implementation, kept for reference).

## Architecture

Producer/consumer over an `asyncio.Queue` of order dicts (`{symbol, side, tp_percent, sl_percent, ...}`), run concurrently via `asyncio.gather`:

- **Listener** (`telegram_listener_bot.py::TelegramBotListener`) — polls a Telegram channel via the Bot API. Parses raw text signals (`LONG BTCUSDT 0.01184 4.11% TP 4.00% SL`) with a regex, or reconstructs an order from inline-button callback data (`ENTER:`, `ENTER_RAW:`, `REJECT:`). Pushes parsed orders onto the queue. Also exposes `send_report()`, wired as `TradingExecutor`'s `notify_fn` so execution results get posted back to the same Telegram chat.
- **Executor** (`trading_executor.py::TradingExecutor`) — consumes the queue and drives the full trade lifecycle per order:
  1. Fetch current price, size the order in `TRADE_SIZE_USD`, round to the symbol's `LOT_SIZE` step and validate against `minQty`/`MIN_NOTIONAL`. All filters + `baseAsset` are fetched in one shot per order via `_get_symbol_filters` (a single `get_symbol_info` call, not three) and fall back to conservative defaults — logged as a warning — if Binance errors or changes the filter shape.
  2. Verify account balance (`get_account`) covers the order before submitting — blocks on insufficient USDT (BUY) or base-asset balance (SELL). If the balance check itself errors, it logs and proceeds rather than blocking the trade.
  3. Submit the market order (`order_market_buy`/`order_market_sell`), then re-read the **actual post-trade balance** as the source of truth for OCO quantity (falls back to fills-minus-commission if that re-read fails).
  4. Compute TP/SL prices off the real average fill price, then place an OCO exit via a direct `client._post('orderList/oco', ...)` call — the installed `python-binance` client wrapper doesn't yet support the newer `aboveType`/`belowType` OCO API shape, so this bypasses the library's helper method and hits the endpoint directly.
  5. Reports progress/errors at each stage via `self.report()` → `notify_fn`.
  - `start()`'s consumer loop wraps each `execute_order` call in try/except: an unexpected exception on one order (malformed order dict, non-`BinanceAPIException` network error, etc.) is logged + reported but does not propagate — it would otherwise crash the whole process via `asyncio.gather` in `main.py`, taking the Telegram listener down with it.
  - Binance calls (`python-binance`'s `Client`) are synchronous and currently run inline inside the executor's coroutines, blocking the shared event loop for their duration — including the listener's polling — for as long as each Binance request takes. Not yet addressed; would need `run_in_executor` or a migration to `binance.client.AsyncClient`.

- **Futures SHORT** (`execute_futures_short`): signal qty (capped) → refuse if a position is already open on the symbol → ISOLATED + leverage → margin check → market SELL → **SL first** (`STOP_MARKET`, then `TAKE_PROFIT_MARKET`), both `closePosition=true`, `workingType=MARK_PRICE`, via `futures_create_algo_order` (Binance moved conditional futures orders to `/fapi/v1/algoOrder` in Dec 2025; plain `futures_create_order` with those types fails on older python-binance). If the SL can't be placed, the position is closed at market — never leave a short without a stop. Assumes one-way position mode. Futures client is lazy (`Client()` pings on construction).

`main.py` is the entrypoint wiring `TelegramBotListener` + `TradingExecutor` together; it does not use `telegram_listener.py`.
