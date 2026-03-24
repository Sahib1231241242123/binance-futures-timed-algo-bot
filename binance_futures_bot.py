import asyncio
import argparse
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
import json
import logging
import os
import re
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable
from uuid import uuid4

from binance import AsyncClient
from binance.exceptions import BinanceAPIException


# ------------------------------------------------------------------
# Logging
# ------------------------------------------------------------------

def setup_logger() -> logging.Logger:
    os.makedirs("logs", exist_ok=True)
    log_file = f"logs/bot_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.log"

    logger = logging.getLogger("binance_bot")
    if logger.handlers:
        return logger
    logger.setLevel(logging.DEBUG)

    fmt = logging.Formatter(
        "%(asctime)s.%(msecs)03d | %(levelname)-8s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )
    fmt.converter = time.gmtime

    # Console
    console = logging.StreamHandler()
    console.setLevel(logging.INFO)
    console.setFormatter(fmt)

    # File
    file_handler = logging.FileHandler(log_file, encoding="utf-8")
    file_handler.setLevel(logging.DEBUG)
    file_handler.setFormatter(fmt)

    logger.addHandler(console)
    logger.addHandler(file_handler)

    return logger


log = setup_logger()


# ------------------------------------------------------------------
# Config loading
# ------------------------------------------------------------------

def load_config(path: str = "config.json") -> dict:
    with open(path, "r", encoding="utf-8") as f:
        raw_text = f.read()
        cleaned_text = re.sub(r"^\s*//.*$", "", raw_text, flags=re.MULTILINE)
        config = json.loads(cleaned_text)

    required = ["api_key", "api_secret", "symbols", "percent", "volume_usdt", "open_time", "close_time"]
    for key in required:
        if key not in config:
            raise ValueError(f"Missing parameter in config.json: {key}")

    if not isinstance(config["symbols"], list) or not config["symbols"]:
        raise ValueError("Parameter symbols must be a non-empty list.")

    config["symbols"] = list(dict.fromkeys([str(s).upper().strip() for s in config["symbols"]]))
    config["percent"] = float(config["percent"])
    config["volume_usdt"] = float(config["volume_usdt"])
    config["mode"] = str(config.get("mode", "both")).strip().lower()

    if config["mode"] not in {"both", "buy_only", "sell_only"}:
        raise ValueError("Parameter mode must be: both / buy_only / sell_only")
    if config["percent"] <= 0:
        raise ValueError("Parameter percent must be > 0")
    if config["volume_usdt"] <= 0:
        raise ValueError("Parameter volume_usdt must be > 0")

    # Reliability and API-limit settings
    config["max_retries"] = int(config.get("max_retries", 3))
    config["retry_backoff_sec"] = float(config.get("retry_backoff_sec", 0.2))
    config["max_concurrency"] = int(config.get("max_concurrency", 10))
    config["cancel_all_open_on_close"] = bool(config.get("cancel_all_open_on_close", False))
    config["working_type"] = str(config.get("working_type", "CONTRACT_PRICE")).strip().upper()
    config["verify_after_open"] = bool(config.get("verify_after_open", True))
    config["verify_after_cancel"] = bool(config.get("verify_after_cancel", True))
    config["verify_poll_attempts"] = int(config.get("verify_poll_attempts", 10))
    config["verify_poll_interval_sec"] = float(config.get("verify_poll_interval_sec", 0.3))
    config["cancel_retry_attempts"] = int(config.get("cancel_retry_attempts", 3))
    config["state_dir"] = str(config.get("state_dir", "state")).strip() or "state"
    config["execution_mode"] = str(config.get("execution_mode", "safe")).strip().lower()
    config["strict_exit_code"] = bool(config.get("strict_exit_code", True))
    config["recover_previous_run"] = bool(config.get("recover_previous_run", True))

    if config["working_type"] not in {"MARK_PRICE", "CONTRACT_PRICE"}:
        raise ValueError("Parameter working_type must be: MARK_PRICE / CONTRACT_PRICE")
    if config["execution_mode"] not in {"safe", "fast"}:
        raise ValueError("Parameter execution_mode must be: safe / fast")

    # Validate time format early
    parse_utc_time(config["open_time"])
    parse_utc_time(config["close_time"])

    return config


# ------------------------------------------------------------------
# Helper functions
# ------------------------------------------------------------------

def parse_utc_time(time_str: str) -> datetime:
    """Parse UTC time in HH:MM:SS or ISO 8601 format."""
    now = datetime.now(timezone.utc)
    raw = str(time_str).strip()

    # HH:MM:SS -> nearest next UTC occurrence
    if len(raw) == 8 and raw.count(":") == 2:
        h, m, s = map(int, raw.split(":"))
        target = now.replace(hour=h, minute=m, second=s, microsecond=0)
        if target <= now:
            target = target + timedelta(days=1)
        return target

    # ISO 8601 UTC/offset
    iso_raw = raw.replace("Z", "+00:00")
    dt = datetime.fromisoformat(iso_raw)
    if dt.tzinfo is None:
        raise ValueError("ISO time must include timezone information, for example Z")
    return dt.astimezone(timezone.utc)


async def wait_until(target: datetime):
    """Wait until the target UTC time."""
    await wait_until_with_clock(target, lambda: datetime.now(timezone.utc))


async def wait_until_with_clock(target: datetime, now_fn: Callable[[], datetime]):
    """Wait until the target UTC time using the provided clock source."""
    while True:
        now = now_fn()
        delta = (target - now).total_seconds()
        if delta <= 0:
            break
        # Sleep in larger chunks when far from target, then more precisely near target
        if delta > 5:
            await asyncio.sleep(delta - 2)
        elif delta > 0.2:
            await asyncio.sleep(0.02)
        else:
            await asyncio.sleep(0.001)

    log.info("⏰ Target time reached: %s UTC", target.strftime("%H:%M:%S"))


def round_step(value: float, step: float, rounding_mode: str = "nearest") -> float:
    """Round a value to a Binance step in the requested direction."""
    if step <= 0:
        return value

    value_dec = Decimal(str(value))
    step_dec = Decimal(str(step))
    units = value_dec / step_dec

    if rounding_mode == "floor":
        rounded_units = units.to_integral_value(rounding=ROUND_FLOOR)
    elif rounding_mode == "ceil":
        rounded_units = units.to_integral_value(rounding=ROUND_CEILING)
    else:
        rounded_units = units.quantize(Decimal("1"))

    return float(rounded_units * step_dec)


# ------------------------------------------------------------------
# Main class
# ------------------------------------------------------------------

class BinanceFuturesBot:
    def __init__(self, config: dict, config_path: str):
        self.config    = config
        self.config_path = Path(config_path)
        self.client    = None
        self.run_id    = uuid4().hex[:12]
        self.symbols   = config["symbols"]
        self.percent   = config["percent"]
        self.volume    = config["volume_usdt"]
        self.mode      = config["mode"]          # both / buy_only / sell_only
        self.testnet   = config.get("testnet", False)
        self.max_retries = config["max_retries"]
        self.retry_backoff_sec = config["retry_backoff_sec"]
        self.max_concurrency = config["max_concurrency"]
        self.api_semaphore = asyncio.Semaphore(self.max_concurrency)
        self.cancel_all_open_on_close = config["cancel_all_open_on_close"]
        self.working_type = config["working_type"]
        self.verify_after_open = config["verify_after_open"]
        self.verify_after_cancel = config["verify_after_cancel"]
        self.verify_poll_attempts = config["verify_poll_attempts"]
        self.verify_poll_interval_sec = config["verify_poll_interval_sec"]
        self.cancel_retry_attempts = config["cancel_retry_attempts"]
        self.state_dir = Path(config["state_dir"])
        self.execution_mode = config["execution_mode"]
        self.strict_exit_code = config["strict_exit_code"]
        self.recover_previous_run = config["recover_previous_run"]
        self.server_time_offset_ms = 0
        self.open_time = config["open_datetime_utc"]
        self.close_time = config["close_datetime_utc"]
        self.config_mtime_ns = self._get_config_mtime_ns()
        self.phase = "initialized"
        self.critical_events: list[str] = []
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.state_path = self.state_dir / "runtime_state.json"
        self.completed_state_path = self.state_dir / f"runtime_state_{self.run_id}.json"

        # Stores placed order IDs: {symbol: [algo_id, ...]}
        self.placed_orders: dict[str, list] = {s: [] for s in self.symbols}

        # Precision rules per symbol
        self.exchange_info: dict[str, dict] = {}

        self._apply_execution_mode_defaults()
        self._persist_state("initialized")

    def _apply_execution_mode_defaults(self):
        if self.execution_mode == "fast":
            self.verify_after_open = False
            self.verify_poll_attempts = min(self.verify_poll_attempts, 3)
            self.verify_poll_interval_sec = min(self.verify_poll_interval_sec, 0.1)

    def _record_critical(self, message: str):
        self.critical_events.append(message)
        log.critical(message)

    def _serialize_state(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "phase": self.phase,
            "config_path": str(self.config_path),
            "symbols": self.symbols,
            "percent": self.percent,
            "volume_usdt": self.volume,
            "mode": self.mode,
            "working_type": self.working_type,
            "open_time": self.open_time.isoformat(),
            "close_time": self.close_time.isoformat(),
            "placed_orders": self.placed_orders,
            "critical_events": self.critical_events,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }

    def _persist_state(self, phase: str | None = None):
        if phase:
            self.phase = phase
        payload = self._serialize_state()
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.state_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")

    def _finalize_state(self):
        self._persist_state("completed")
        self.completed_state_path.write_text(self.state_path.read_text(encoding="utf-8"), encoding="utf-8")
        try:
            self.state_path.unlink()
        except FileNotFoundError:
            pass

    def _load_runtime_state(self) -> dict[str, Any] | None:
        if not self.state_path.exists():
            return None
        try:
            return json.loads(self.state_path.read_text(encoding="utf-8"))
        except Exception as exc:
            log.error("Failed to read runtime state: %s", exc)
            return None

    def _get_config_mtime_ns(self) -> int:
        try:
            return self.config_path.stat().st_mtime_ns
        except FileNotFoundError:
            return -1

    def _rebuild_schedule(self, config: dict) -> tuple[datetime, datetime]:
        open_time = parse_utc_time(config["open_time"])
        close_time = parse_utc_time(config["close_time"])
        if close_time <= open_time:
            close_time = close_time + timedelta(days=1)
        return open_time, close_time

    async def _apply_runtime_config(self, new_config: dict, phase: str):
        previous_symbols = list(self.symbols)
        previous_open_time = self.open_time
        previous_close_time = self.close_time

        if (
            new_config["api_key"] != self.config["api_key"]
            or new_config["api_secret"] != self.config["api_secret"]
            or bool(new_config.get("testnet", False)) != self.testnet
        ):
            log.warning("API key and testnet changes will only apply after restarting the script.")

        self.config = new_config
        self.percent = new_config["percent"]
        self.volume = new_config["volume_usdt"]
        self.mode = new_config["mode"]
        self.max_retries = new_config["max_retries"]
        self.retry_backoff_sec = new_config["retry_backoff_sec"]
        self.cancel_all_open_on_close = new_config["cancel_all_open_on_close"]
        self.working_type = new_config["working_type"]
        self.verify_after_open = new_config["verify_after_open"]
        self.verify_after_cancel = new_config["verify_after_cancel"]
        self.verify_poll_attempts = new_config["verify_poll_attempts"]
        self.verify_poll_interval_sec = new_config["verify_poll_interval_sec"]
        self.cancel_retry_attempts = new_config["cancel_retry_attempts"]

        max_concurrency = new_config["max_concurrency"]
        if self.max_concurrency != max_concurrency:
            self.max_concurrency = max_concurrency
            self.api_semaphore = asyncio.Semaphore(max_concurrency)

        if phase == "pre_open":
            self.symbols = new_config["symbols"]
            self.open_time, self.close_time = self._rebuild_schedule(new_config)

            if self.symbols != previous_symbols:
                self.placed_orders = {symbol: [] for symbol in self.symbols}
                self.exchange_info = {}
                await self._load_exchange_info()
                log.info("Config updated: new symbol list: %s", ", ".join(self.symbols))
        else:
            if new_config["symbols"] != previous_symbols:
                log.warning("Changes to symbols after order placement are ignored until the next run.")
            self.symbols = previous_symbols
            self.close_time = parse_utc_time(new_config["close_time"])
            if self.close_time <= self.open_time:
                self.close_time = self.close_time + timedelta(days=1)

        if self.open_time != previous_open_time:
            log.info("New placement time: %s", self.open_time.strftime("%Y-%m-%d %H:%M:%S UTC"))
        if self.close_time != previous_close_time:
            log.info("New cancellation time: %s", self.close_time.strftime("%Y-%m-%d %H:%M:%S UTC"))

        log.info(
            "Active parameters: distance=%.4f%%, volume=%.4f USDT, mode=%s, trigger_type=%s, cancel_all=%s",
            self.percent,
            self.volume,
            self.mode,
            self.working_type,
            self.cancel_all_open_on_close,
        )

    async def reload_config_if_changed(self, phase: str):
        current_mtime_ns = self._get_config_mtime_ns()
        if current_mtime_ns == self.config_mtime_ns:
            return

        try:
            new_config = load_config(str(self.config_path))
            new_config["open_datetime_utc"], new_config["close_datetime_utc"] = self._rebuild_schedule(new_config)
            await self._apply_runtime_config(new_config, phase=phase)
            self.config_mtime_ns = current_mtime_ns
            self._persist_state()
            log.info("Config reloaded without restart.")
        except Exception as exc:
            log.error("Failed to apply updated config.json: %s", exc)

    async def recover_previous_runtime_state(self):
        if not self.recover_previous_run:
            return

        state = self._load_runtime_state()
        if not state:
            return

        previous_phase = str(state.get("phase", ""))
        previous_orders = state.get("placed_orders", {})
        if previous_phase in {"completed", "initialized"} or not previous_orders:
            return

        log.warning("Found unfinished previous run: phase=%s, run_id=%s", previous_phase, state.get("run_id"))
        recovered_orders: dict[str, list[int]] = {}

        for symbol, algo_ids in previous_orders.items():
            open_orders = await self._get_open_algo_orders(symbol)
            open_ids = {int(order["algoId"]) for order in open_orders if "algoId" in order}
            alive_ids = [int(algo_id) for algo_id in algo_ids if int(algo_id) in open_ids]
            if alive_ids:
                recovered_orders[symbol] = alive_ids

        if recovered_orders:
            merged_symbols = list(dict.fromkeys(list(recovered_orders.keys()) + list(self.symbols)))
            self.symbols = merged_symbols
            self.placed_orders = {symbol: list(ids) for symbol, ids in recovered_orders.items()}
            for symbol in self.symbols:
                self.placed_orders.setdefault(symbol, [])
            self.phase = "recovered_orders"
            self._persist_state()
            log.warning("Recovered control over open algo orders from previous run: %s", recovered_orders)
        else:
            log.info("Unfinished previous run found, but there are no open algo orders anymore.")
            self._persist_state("recovered_no_open_orders")

    async def _wait_until_target_with_reload(self, target_name: str, phase: str):
        while True:
            await self.reload_config_if_changed(phase=phase)
            target = getattr(self, target_name)
            now = self.now_utc()
            delta = (target - now).total_seconds()
            if delta <= 0:
                break
            if delta > 5:
                await asyncio.sleep(min(delta - 2, 1))
            elif delta > 0.2:
                await asyncio.sleep(0.02)
            else:
                await asyncio.sleep(0.001)

        log.info("⏰ Target time reached: %s", getattr(self, target_name).strftime("%Y-%m-%d %H:%M:%S UTC"))

    # ------------------------------------------------------------------
    # Connection
    # ------------------------------------------------------------------

    async def connect(self):
        log.info("Connecting to Binance (%s)...", "testnet" if self.testnet else "live")
        self.client = await AsyncClient.create(
            api_key=self.config["api_key"],
            api_secret=self.config["api_secret"],
            testnet=self.testnet,
        )

        # Sync time with Binance server
        server_time = await self.client.get_server_time()
        server_ms = int(server_time["serverTime"])
        local_ms = int(time.time() * 1000)
        self.client.timestamp_offset = server_ms - local_ms
        self.server_time_offset_ms = server_ms - local_ms
        drift_ms = local_ms - server_ms
        log.info("Binance server time drift: %.1f ms", drift_ms)

        # Load symbol precision rules
        await self._load_exchange_info()
        log.info("Connected. Loaded rules for %d symbols.", len(self.exchange_info))

    async def _api_call(self, func: Callable[..., Awaitable[Any]], *args, **kwargs) -> Any:
        """API wrapper with concurrency control and retries for temporary failures."""
        for attempt in range(1, self.max_retries + 2):
            try:
                async with self.api_semaphore:
                    return await func(*args, **kwargs)
            except BinanceAPIException as exc:
                message = str(getattr(exc, "message", exc))
                code = getattr(exc, "code", None)
                retriable = code in {-1003, -1006, -1015, -1021} or "too many requests" in message.lower()
                if retriable and attempt <= self.max_retries:
                    delay = self.retry_backoff_sec * (2 ** (attempt - 1))
                    log.warning("Retry %d/%d after Binance API error (code=%s): %s", attempt, self.max_retries, code, message)
                    await asyncio.sleep(delay)
                    continue
                raise
            except Exception:
                if attempt <= self.max_retries:
                    delay = self.retry_backoff_sec * (2 ** (attempt - 1))
                    log.warning("Retry %d/%d after network error", attempt, self.max_retries)
                    await asyncio.sleep(delay)
                    continue
                raise

    async def disconnect(self):
        if self.client:
            await self.client.close_connection()
        log.info("Connection closed.")

    def now_utc(self) -> datetime:
        """Current UTC time adjusted by Binance server drift."""
        return datetime.fromtimestamp(
            (time.time() * 1000 + self.server_time_offset_ms) / 1000,
            tz=timezone.utc,
        )

    # ------------------------------------------------------------------
    # Load precision rules (tick size, step size)
    # ------------------------------------------------------------------

    async def _load_exchange_info(self):
        info = await self._api_call(self.client.futures_exchange_info)
        for symbol_info in info["symbols"]:
            sym = symbol_info["symbol"]
            if sym not in self.symbols:
                continue

            tick_size  = 1.0
            step_size  = 1.0
            min_qty    = 0.0

            for f in symbol_info["filters"]:
                if f["filterType"] == "PRICE_FILTER":
                    tick_size = float(f["tickSize"])
                elif f["filterType"] == "LOT_SIZE":
                    step_size = float(f["stepSize"])
                    min_qty   = float(f["minQty"])

            self.exchange_info[sym] = {
                "tick_size":  tick_size,
                "step_size":  step_size,
                "min_qty":    min_qty,
            }
            log.debug("%s | tick=%.8f step=%.8f", sym, tick_size, step_size)

    # ------------------------------------------------------------------
    # Get current price (bid/ask)
    # ------------------------------------------------------------------

    async def _get_price(self, symbol: str) -> dict | None:
        try:
            book = await self._api_call(self.client.futures_order_book, symbol=symbol, limit=5)
            bid  = float(book["bids"][0][0])
            ask  = float(book["asks"][0][0])
            return {"bid": bid, "ask": ask, "mid": (bid + ask) / 2}
        except Exception as exc:
            log.error("%s | Failed to fetch price: %s", symbol, exc)
            return None

    # ------------------------------------------------------------------
    # Calculate trigger price
    # ------------------------------------------------------------------

    def _calc_trigger_price(self, symbol: str, bid: float, ask: float, side: str) -> float:
        """
        BUY trigger  -> below bid by X%
        SELL trigger -> above ask by X%
        """
        info      = self.exchange_info[symbol]
        tick_size = info["tick_size"]

        if side == "BUY":
            price = bid * (1 - self.percent / 100)
            rounding_mode = "floor"
        else:
            price = ask * (1 + self.percent / 100)
            rounding_mode = "ceil"

        return round_step(price, tick_size, rounding_mode=rounding_mode)

    # ------------------------------------------------------------------
    # Calculate quantity (USDT -> quantity)
    # ------------------------------------------------------------------

    def _calc_quantity(self, symbol: str, price: float) -> float:
        info      = self.exchange_info[symbol]
        step_size = info["step_size"]
        min_qty   = info["min_qty"]
        quantity  = self.volume / price
        quantity  = round_step(quantity, step_size, rounding_mode="floor")
        if quantity < min_qty:
            return 0.0
        return quantity

    # ------------------------------------------------------------------
    # Place one order
    # ------------------------------------------------------------------

    async def _place_order(self, symbol: str, side: str, trigger_price: float, quantity: float):
        """Place a conditional MARKET order by trigger.

        For BUY below market and SELL above market, the script uses the
        Binance Algo Order API with TAKE_PROFIT_MARKET.
        """
        try:
            order = await self._api_call(
                self.client._request_futures_api,
                "post",
                "algoOrder",
                True,
                data={
                    "algoType": "CONDITIONAL",
                    "symbol": symbol,
                    "side": side,
                    "type": "TAKE_PROFIT_MARKET",
                    "triggerPrice": trigger_price,
                    "quantity": quantity,
                    "workingType": self.working_type,
                },
            )
            algo_id = order["algoId"]
            self.placed_orders[symbol].append(algo_id)
            self._persist_state("orders_placed")
            log.info(
                "✅ PLACED | %s | %s | trigger=%.8f | qty=%.8f | type=%s | algoId=%s",
                symbol, side, trigger_price, quantity, self.working_type, algo_id
            )
        except BinanceAPIException as exc:
            log.error("❌ PLACEMENT ERROR | %s | %s | %s", symbol, side, exc.message)
        except Exception as exc:
            log.error("❌ PLACEMENT ERROR | %s | %s | %s", symbol, side, exc)

    async def _get_open_algo_orders(self, symbol: str) -> list[dict]:
        try:
            orders = await self._api_call(
                self.client._request_futures_api,
                "get",
                "openAlgoOrders",
                True,
                data={"symbol": symbol},
            )
            return orders if isinstance(orders, list) else []
        except Exception as exc:
            log.error("%s | Failed to fetch open algo orders: %s", symbol, exc)
            return []

    async def _query_algo_order(self, algo_id: int) -> dict | None:
        try:
            return await self._api_call(
                self.client._request_futures_api,
                "get",
                "algoOrder",
                True,
                data={"algoId": algo_id},
            )
        except BinanceAPIException as exc:
            log.warning("Failed to query algoId=%s: %s", algo_id, exc.message)
            return None
        except Exception as exc:
            log.warning("Failed to query algoId=%s: %s", algo_id, exc)
            return None

    async def _verify_symbol_open_orders(self, symbol: str) -> tuple[bool, list[int]]:
        expected_ids = {int(algo_id) for algo_id in self.placed_orders.get(symbol, [])}
        if not expected_ids:
            return True, []

        for attempt in range(1, self.verify_poll_attempts + 1):
            open_orders = await self._get_open_algo_orders(symbol)
            open_ids = {int(order["algoId"]) for order in open_orders if "algoId" in order}
            missing_ids = sorted(expected_ids - open_ids)
            if not missing_ids:
                log.info("OPEN CONFIRMED | %s | found %d of %d orders", symbol, len(expected_ids), len(expected_ids))
                return True, []
            if attempt < self.verify_poll_attempts:
                await asyncio.sleep(self.verify_poll_interval_sec)

        log.error("OPEN NOT CONFIRMED | %s | missing algoId=%s", symbol, missing_ids)
        return False, missing_ids

    async def _verify_all_open_orders(self):
        results = await asyncio.gather(
            *[self._verify_symbol_open_orders(symbol) for symbol in self.symbols],
            return_exceptions=True,
        )
        not_confirmed = []
        for symbol, result in zip(self.symbols, results):
            if isinstance(result, Exception):
                not_confirmed.append(symbol)
                log.error("Open-order verification failed | %s | %s", symbol, result)
                continue
            ok, missing_ids = result
            if not ok:
                not_confirmed.append(symbol)
                log.error("CRITICAL: not all orders were confirmed by Binance | %s | %s", symbol, missing_ids)

        if not_confirmed:
            self._record_critical(
                "CRITICAL: Binance did not confirm all placed algo orders for symbols: "
                + ", ".join(not_confirmed)
            )

    async def _verify_algo_cancelled(self, symbol: str, algo_id: int) -> bool:
        terminal_statuses = {"CANCELED", "EXPIRED", "FINISHED", "TRIGGERED"}
        for attempt in range(1, self.verify_poll_attempts + 1):
            open_orders = await self._get_open_algo_orders(symbol)
            open_ids = {int(order["algoId"]) for order in open_orders if "algoId" in order}
            if algo_id not in open_ids:
                order_state = await self._query_algo_order(algo_id)
                status = str(order_state.get("algoStatus", "")) if order_state else ""
                if not status or status in terminal_statuses:
                    log.info("CANCEL CONFIRMED | %s | algoId=%s | status=%s", symbol, algo_id, status or "NOT_OPEN")
                    return True
            if attempt < self.verify_poll_attempts:
                await asyncio.sleep(self.verify_poll_interval_sec)

        self._record_critical(f"CRITICAL: cancellation not confirmed | {symbol} | algoId={algo_id}")
        return False

    # ------------------------------------------------------------------
    # Process one symbol during placement
    # ------------------------------------------------------------------

    async def _process_symbol_open(self, symbol: str):
        if symbol not in self.exchange_info:
            log.warning("%s | No precision data found, skipping", symbol)
            return

        price = await self._get_price(symbol)
        if not price:
            return

        bid, ask = price["bid"], price["ask"]
        log.info("%s | bid=%.4f ask=%.4f", symbol, bid, ask)

        tasks = []

        if self.mode in ("both", "buy_only"):
            trigger = self._calc_trigger_price(symbol, bid, ask, "BUY")
            qty     = self._calc_quantity(symbol, trigger)
            if qty > 0:
                tasks.append(self._place_order(symbol, "BUY", trigger, qty))
            else:
                log.warning("%s | BUY skipped: quantity below minQty", symbol)

        if self.mode in ("both", "sell_only"):
            trigger = self._calc_trigger_price(symbol, bid, ask, "SELL")
            qty     = self._calc_quantity(symbol, trigger)
            if qty > 0:
                tasks.append(self._place_order(symbol, "SELL", trigger, qty))
            else:
                log.warning("%s | SELL skipped: quantity below minQty", symbol)

        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    # ------------------------------------------------------------------
    # Cancel orders per symbol
    # ------------------------------------------------------------------

    async def _cancel_symbol_orders(self, symbol: str):
        if self.cancel_all_open_on_close:
            try:
                result = await self._api_call(
                    self.client._request_futures_api,
                    "delete",
                    "algoOpenOrders",
                    True,
                    data={"symbol": symbol},
                )
                log.info("🗑 ALL OPEN ALGO CANCELED | %s | %s", symbol, result)
                if self.verify_after_cancel:
                    remaining_open = await self._get_open_algo_orders(symbol)
                    if remaining_open:
                        remaining_ids = [order.get("algoId") for order in remaining_open]
                        self._record_critical(
                            f"CRITICAL: open algo orders still remain after bulk cancel | {symbol} | {remaining_ids}"
                        )
                    else:
                        log.info("CANCEL CONFIRMED | %s | no open algo orders remain", symbol)
                self.placed_orders[symbol].clear()
                self._persist_state("closing")
                return
            except Exception as exc:
                log.error("❌ BULK CANCEL ERROR | %s | %s", symbol, exc)

        algo_ids = list(self.placed_orders.get(symbol, []))
        if not algo_ids:
            log.info("%s | No orders to cancel", symbol)
            return

        try:
            for algo_id in algo_ids:
                cancelled = False
                for attempt in range(1, self.cancel_retry_attempts + 1):
                    try:
                        await self._api_call(
                            self.client._request_futures_api,
                            "delete",
                            "algoOrder",
                            True,
                            data={"algoId": algo_id},
                        )
                        log.info("🗑 CANCELED | %s | algoId=%s | attempt=%d", symbol, algo_id, attempt)
                        cancelled = True
                        break
                    except BinanceAPIException as exc:
                        # The order may have already triggered or been canceled earlier.
                        log.warning("%s | Failed to cancel algoId=%s | attempt=%d | %s", symbol, algo_id, attempt, exc.message)
                    except Exception as exc:
                        log.warning("%s | Cancellation error for algoId=%s | attempt=%d | %s", symbol, algo_id, attempt, exc)
                    await asyncio.sleep(self.verify_poll_interval_sec)

                if not cancelled:
                    self._record_critical(f"CRITICAL: cancellation request did not return success | {symbol} | algoId={algo_id}")

                if self.verify_after_cancel:
                    await self._verify_algo_cancelled(symbol, algo_id)
                if algo_id in self.placed_orders.get(symbol, []):
                    self.placed_orders[symbol].remove(algo_id)
                self._persist_state("closing")
            self.placed_orders[symbol].clear()
            self._persist_state("closing")
        except Exception as exc:
            log.error("❌ CANCEL ERROR | %s | %s", symbol, exc)

    # ------------------------------------------------------------------
    # Main pipeline
    # ------------------------------------------------------------------

    async def run(self) -> int:
        now = self.now_utc()
        if self.cancel_all_open_on_close:
            log.warning("cancel_all_open_on_close=true is enabled: all open orders for selected symbols will be canceled.")
        log.info("Run ID           : %s", self.run_id)
        log.info("Execution mode   : %s", self.execution_mode)
        log.info("=" * 60)
        log.info("Current UTC time  : %s", now.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3])
        log.info("Config open time  : %s", self.config["open_time"])
        log.info("Config close time : %s", self.config["close_time"])
        log.info("Placement time    : %s", self.open_time.strftime("%Y-%m-%d %H:%M:%S UTC"))
        log.info("Cancellation time : %s", self.close_time.strftime("%Y-%m-%d %H:%M:%S UTC"))
        log.info("Symbols           : %s", ", ".join(self.symbols))
        log.info("Distance          : %.2f%%", self.percent)
        log.info("Volume            : %.0f USDT", self.volume)
        log.info("Mode              : %s", self.mode)
        log.info("=" * 60)

        await self.recover_previous_runtime_state()

        # Wait until placement time
        self._persist_state("waiting_open")
        log.info("Waiting for placement time...")
        await self._wait_until_target_with_reload("open_time", phase="pre_open")

        # Place all orders in parallel
        self._persist_state("opening")
        log.info("🚀 Placing orders for %d symbols...", len(self.symbols))
        start = self.now_utc()

        await asyncio.gather(*[
            self._process_symbol_open(sym) for sym in self.symbols
        ], return_exceptions=True)

        elapsed = (self.now_utc() - start).total_seconds() * 1000
        log.info("⚡ All orders placed in %.1f ms", elapsed)
        if self.verify_after_open:
            log.info("Checking that Binance can actually see the open algo orders...")
            await self._verify_all_open_orders()

        # Wait until cancellation time
        self._persist_state("waiting_close")
        log.info("Waiting for cancellation time...")
        await self._wait_until_target_with_reload("close_time", phase="post_open")

        # Cancel all orders in parallel
        self._persist_state("closing")
        log.info("🗑 Canceling all orders...")
        start = self.now_utc()

        await asyncio.gather(*[
            self._cancel_symbol_orders(sym) for sym in self.symbols
        ], return_exceptions=True)

        elapsed = (self.now_utc() - start).total_seconds() * 1000
        log.info("✅ All orders canceled in %.1f ms", elapsed)
        exit_code = 0
        final_status = "SUCCESS"
        if self.critical_events:
            final_status = "CRITICAL_FAILURE"
            exit_code = 2 if self.strict_exit_code else 0

        log.info("Final status      : %s", final_status)
        if self.critical_events:
            log.info("Critical events   : %d", len(self.critical_events))
        log.info("Run finished.")
        self._finalize_state()
        return exit_code


# ------------------------------------------------------------------
# Entry point
# ------------------------------------------------------------------

async def main() -> int:
    parser = argparse.ArgumentParser(description="Binance Futures time-scheduled bot")
    parser.add_argument("--config", default="config.json", help="Path to config.json")
    args = parser.parse_args()

    config_path = str(Path(args.config).expanduser().resolve())
    if not Path(config_path).exists():
        print(f"File {config_path} was not found.")
        sys.exit(1)

    config = load_config(config_path)
    config_mtime_utc = datetime.fromtimestamp(Path(config_path).stat().st_mtime, tz=timezone.utc)

    log.info("Config file       : %s", config_path)
    log.info("Config updated    : %s UTC", config_mtime_utc.strftime("%Y-%m-%d %H:%M:%S"))

    config["open_datetime_utc"] = parse_utc_time(config["open_time"])
    config["close_datetime_utc"] = parse_utc_time(config["close_time"])
    bot    = BinanceFuturesBot(config, config_path=config_path)

    exit_code = 0
    try:
        await bot.connect()
        exit_code = await bot.run()
    except asyncio.CancelledError:
        log.info("Stopped by user (Ctrl+C)")
        raise
    except Exception as exc:
        bot._record_critical(f"Top-level critical error: {exc}")
        bot._persist_state("failed")
        log.critical("Critical error: %s", exc, exc_info=True)
        exit_code = 2 if bot.strict_exit_code else 1
    finally:
        await bot.disconnect()
    return exit_code


if __name__ == "__main__":
    try:
        sys.exit(asyncio.run(main()))
    except KeyboardInterrupt:
        # Normal manual stop without traceback.
        pass
