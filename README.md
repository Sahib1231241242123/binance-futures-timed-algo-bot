# Binance Futures Timed Algo Bot

This script is built for Binance USDⓈ-M Futures. It places conditional trigger-based algo orders for a list of symbols at a specified UTC time, then cancels them at another specified UTC time and exits.

## What Is Implemented

- Binance Futures API integration.
- Symbol list loaded from `config.json`.
- Support for `buy_only`, `sell_only`, and `both`.
- Trigger price calculation based on current `bid/ask` and a configurable percentage distance.
- Conversion from `USDT` amount to order `quantity`.
- `tickSize`, `stepSize`, and `minQty` handling.
- Parallel order placement and parallel cancellation.
- UTC-based scheduling with Binance server time sync.
- Console and file logging.
- Per-symbol error handling without stopping the whole run.
- API verification that orders were actually opened and later actually canceled.
- Runtime state persistence and recovery after interruption or crash.

## Project Files

- `binance_futures_bot.py` — main script.
- `config.json` — editable runtime configuration.
- `requirements.txt` — Python dependencies.
- `logs/` — execution logs.
- `state/` — runtime state and recovery files.

## Installation

```bash
pip install -r requirements.txt
```

## Configuration

The main settings are stored in `config.json`.

The file supports `//` comments, so it can be edited as a documented template.

Main fields:

- `api_key` — Binance API key.
- `api_secret` — Binance API secret.
- `testnet` — `true` for Binance Futures testnet, `false` for live trading.
- `symbols` — list of trading pairs, for example `["BTCUSDT", "ETHUSDT"]`.
- `percent` — trigger distance in percent.
- `volume_usdt` — size of one order in USDT.
- `open_time` — order placement time in UTC, format `HH:MM:SS`.
- `close_time` — cancellation time in UTC, format `HH:MM:SS`.
- `mode` — `buy_only`, `sell_only`, or `both`.
- `working_type` — `CONTRACT_PRICE` or `MARK_PRICE`.

Reliability-related options:

- `verify_after_open` — verify through API that orders are really open.
- `verify_after_cancel` — verify through API that orders are really canceled.
- `verify_poll_attempts` — number of verification retries.
- `verify_poll_interval_sec` — delay between verification retries.
- `cancel_retry_attempts` — number of cancel retries.
- `execution_mode` — `safe` or `fast`.
- `recover_previous_run` — recover unfinished previous run state.
- `strict_exit_code` — return a non-zero exit code on critical failure.

## Run

```bash
python binance_futures_bot.py --config config.json
```

## How It Works

1. The script loads settings from `config.json`.
2. It connects to Binance and synchronizes time.
3. It waits until `open_time` in UTC.
4. It fetches current `bid/ask` for each symbol.
5. It calculates trigger prices and quantities.
6. It places conditional algo orders.
7. If verification is enabled, it confirms through the API that the orders are really open.
8. It waits until `close_time`.
9. It cancels all orders placed by the run.
10. If verification is enabled, it confirms through the API that the orders are really canceled.
11. It stores the final execution status and exits.

## Hot Reload of `config.json`

While the bot is waiting for order placement or order cancellation time, it can reload `config.json` without restarting.

Before orders are placed, you can safely change:

- `symbols`
- `percent`
- `volume_usdt`
- `open_time`
- `close_time`
- `mode`
- `working_type`
- retry and verification settings

After orders are already placed, the bot will safely reload:

- `close_time`
- `percent`
- `volume_usdt`
- `mode`
- `working_type`
- retry and verification settings

Changes to `symbols` after placement are ignored until the next run to avoid losing control over already open orders.

## Logging

The bot logs:

- placed orders;
- trigger prices;
- quantities;
- timestamps;
- canceled orders;
- open/cancel verification results;
- errors and critical events;
- final execution status.

## Important Notes

- The script uses Binance Futures conditional algo orders.
- Absolute execution guarantees do not exist when using a public exchange API. Network latency, API limits, exchange-side delays, and triggered orders can still happen.
- For safer execution, `execution_mode: "safe"` with `verify_after_open` and `verify_after_cancel` enabled is recommended.
- API keys should not be committed to a public repository. Environment variables or a private local config are safer.
