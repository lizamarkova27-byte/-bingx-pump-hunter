import asyncio
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import aiohttp

BINGX = "https://open-api.bingx.com"
TELEGRAM = "https://api.telegram.org"
THRESHOLDS = (20, 30, 50, 100, 150, 200)
STATE_FILE = Path("state.json")
CONCURRENCY = 35
REQUESTS_PER_SECOND = 40
REQUEST_TIMEOUT = aiohttp.ClientTimeout(total=20)

def utc_day_start_ms():
    now = datetime.now(timezone.utc)
    start = now.replace(hour=0, minute=0, second=0, microsecond=0)
    return int(start.timestamp() * 1000), now

def load_state(day_key):
    try:
        state = json.loads(STATE_FILE.read_text(encoding="utf-8"))
        if state.get("date") == day_key:
            return state
    except (OSError, json.JSONDecodeError):
        pass
    return {"date": day_key, "sent": {}}

class Pace:
    def __init__(self, per_second):
        self.interval = 1.0 / per_second
        self.lock = asyncio.Lock()
        self.next_at = 0.0

    async def wait(self):
        async with self.lock:
            now = time.monotonic()
            delay = max(0.0, self.next_at - now)
            self.next_at = max(now, self.next_at) + self.interval
        if delay:
            await asyncio.sleep(delay)

async def get_json(session, url, params=None, pace=None):
    last_error = None
    for attempt in range(4):
        if pace:
            await pace.wait()
        try:
            async with session.get(url, params=params) as response:
                if response.status == 429 or response.status >= 500:
                    await asyncio.sleep(1.5 * (attempt + 1))
                    continue
                response.raise_for_status()
                payload = await response.json(content_type=None)
                if payload.get("code") not in (0, "0", None):
                    raise RuntimeError(f"BingX API error: {payload}")
                return payload.get("data")
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            last_error = exc
            await asyncio.sleep(1.0 * (attempt + 1))
    raise RuntimeError(f"Request failed after retries: {last_error}")

async def telegram_send(session, token, chat_id, text):
    url = f"{TELEGRAM}/bot{token}/sendMessage"
    async with session.post(url, json={
        "chat_id": chat_id,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True
    }) as response:
        body = await response.json(content_type=None)
        if response.status >= 400 or not body.get("ok"):
            raise RuntimeError(f"Telegram send failed: {body}")

async def scan_symbol(session, sem, pace, symbol, day_start_ms):
    async with sem:
        candles = await get_json(
            session,
            f"{BINGX}/openApi/swap/v3/quote/klines",
            {"symbol": symbol, "interval": "1h",
             "startTime": day_start_ms, "limit": 24},
            pace=pace
        )
    if not candles:
        return None

    # Use hourly candles beginning at 00:00 UTC, not the exchange's
    # daily candle (whose timezone alignment may differ).
    valid = []
    for candle in candles:
        if isinstance(candle, dict):
            open_time = int(candle.get("time", candle.get("openTime", 0)))
            open_price = float(candle.get("open", candle.get("o")))
            high_price = float(candle.get("high", candle.get("h")))
        else:
            open_time = int(candle[0])
            open_price = float(candle[1])
            high_price = float(candle[2])
        if open_time >= day_start_ms and open_price > 0:
            valid.append((open_time, open_price, high_price))

    if not valid:
        return None
    valid.sort(key=lambda x: x[0])
    day_open = valid[0][1]
    day_high = max(item[2] for item in valid)
    gain = (day_high / day_open - 1) * 100
    return symbol, day_open, day_high, gain

async def main():
    token = os.environ["TELEGRAM_BOT_TOKEN"].strip()
    chat_id = os.environ["TELEGRAM_CHAT_ID"].strip()
    day_start_ms, now = utc_day_start_ms()
    day_key = now.strftime("%Y-%m-%d")
    state = load_state(day_key)
    sent = state.setdefault("sent", {})

    connector = aiohttp.TCPConnector(limit=CONCURRENCY, ttl_dns_cache=300)
    async with aiohttp.ClientSession(timeout=REQUEST_TIMEOUT, connector=connector) as session:
        pace = Pace(REQUESTS_PER_SECOND)
        contracts = await get_json(
            session, f"{BINGX}/openApi/swap/v2/quote/contracts", pace=pace
        )
        symbols = sorted({
            item.get("symbol") for item in (contracts or [])
            if item.get("symbol", "").endswith("-USDT")
            and str(item.get("status", "")) == "1"
        })
        if not symbols:
            raise RuntimeError("BingX returned no active USDT perpetual contracts")

        sem = asyncio.Semaphore(CONCURRENCY)
        results = await asyncio.gather(
            *(scan_symbol(session, sem, pace, s, day_start_ms) for s in symbols),
            return_exceptions=True
        )

        checked = 0
        errors = 0
        alerts = 0
        for result in results:
            if isinstance(result, Exception):
                errors += 1
                continue
            if result is None:
                continue
            checked += 1
            symbol, open_price, high_price, gain = result
            already = set(sent.get(symbol, []))
            for level in THRESHOLDS:
                if gain >= level and level not in already:

                    bingx_link = f"https://bingx.com/en/perpetual/{symbol}"
                    coin = symbol.replace("-USDT", "")
                    coinglass_link = f"https://www.coinglass.com/currencies/{coin}"

                    message = (
                        f"🚀 <b>BingX PUMP ALERT</b>\n"
                        f"Монета: <b>{symbol}</b>\n"
                        f"📈 Рост от открытия UTC-суток: +{gain:.2f}%\n"
                        f"🎯 Достигнут уровень: +{level}%\n"
                        f"💰 Открытие суток: {open_price:g}\n"
                        f"🔥 Максимум суток: {high_price:g}\n"
                        f"📅 Дата UTC: {day_key}\n\n"
                        f'🔗 <a href="{bingx_link}">Открыть на BingX</a>\n'
                        f'📊 <a href="{coinglass_link}">Посмотреть на CoinGlass</a>'
                    )

                    await telegram_send(session, token, chat_id, message)
                    already.add(level)
                    alerts += 1
            sent[symbol] = sorted(already)

    print(f"UTC date={day_key}; active={len(symbols)}; checked={checked}; "
          f"errors={errors}; alerts={alerts}")
    if errors > max(10, len(symbols) // 10):
        raise RuntimeError(
            f"Too many candle requests failed: {errors}/{len(symbols)}. "
            "State was not saved so missing symbols can be retried next run."
        )

    state["date"] = day_key
    state["sent"] = sent
    STATE_FILE.write_text(
        json.dumps(state, ensure_ascii=False, indent=2),
        encoding="utf-8"
    )
if __name__ == "__main__":
    asyncio.run(main())
