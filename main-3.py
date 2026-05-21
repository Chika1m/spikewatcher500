import asyncio
import json
import time
import logging
import aiohttp
import websockets
from datetime import datetime

# ── CONFIG ──────────────────────────────────────────────────────────────────
TELEGRAM_TOKEN  = "8904493218:AAF-YXwQXMAPX_2eE_qqR0FSWylQG9o_c9o"
CHAT_ID         = "7452230597"
DERIV_WS_URL    = "wss://ws.binaryws.com/websockets/v3?app_id=1089"
SYMBOL          = "BOOM500"          # Boom 500 Index
GRANULARITY     = 60                 # 1-minute candles (seconds)
CANDLE_HISTORY  = 10                 # how many past candles to keep
MIN_RED_CANDLES = 5                  # downtrend: at least 5 red candles before signal
MAX_BODY_RATIO  = 0.35               # green candle body ≤ 35% of avg red candle body
COOLDOWN_SECS   = 300                # 5-minute cooldown between alerts

# ── LOGGING ─────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)s  %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

# ── STATE ────────────────────────────────────────────────────────────────────
candles: list[dict] = []          # list of closed candles  {open, high, low, close}
last_alert_time: float = 0


# ── TELEGRAM ─────────────────────────────────────────────────────────────────
async def send_telegram(session: aiohttp.ClientSession, message: str) -> None:
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    payload = {"chat_id": CHAT_ID, "text": message, "parse_mode": "HTML"}
    try:
        async with session.post(url, json=payload) as resp:
            if resp.status == 200:
                log.info("✅ Telegram alert sent!")
            else:
                log.warning(f"Telegram error {resp.status}: {await resp.text()}")
    except Exception as e:
        log.error(f"Telegram send failed: {e}")


# ── SIGNAL DETECTION ─────────────────────────────────────────────────────────
def is_green(c: dict) -> bool:
    return c["close"] > c["open"]

def is_red(c: dict) -> bool:
    return c["close"] < c["open"]

def body_size(c: dict) -> float:
    return abs(c["close"] - c["open"])

def check_signal() -> bool:
    """
    Signal = small green candle after at least MIN_RED_CANDLES consecutive red candles.
    The green candle body must be ≤ MAX_BODY_RATIO of the average red candle body.
    """
    if len(candles) < MIN_RED_CANDLES + 1:
        return False

    latest = candles[-1]
    if not is_green(latest):
        return False

    # Check preceding candles are all red
    preceding = candles[-(MIN_RED_CANDLES + 1):-1]
    if not all(is_red(c) for c in preceding):
        return False

    # Compare green body size to average red body
    avg_red_body = sum(body_size(c) for c in preceding) / len(preceding)
    green_body   = body_size(latest)

    if avg_red_body == 0:
        return False

    ratio = green_body / avg_red_body
    log.info(f"Green candle detected — body ratio: {ratio:.2%} (threshold ≤ {MAX_BODY_RATIO:.0%})")
    return ratio <= MAX_BODY_RATIO


# ── DERIV WEBSOCKET ──────────────────────────────────────────────────────────
async def run_bot() -> None:
    global last_alert_time

    async with aiohttp.ClientSession() as session:
        # Send startup message
        await send_telegram(session, "🤖 <b>SpikeWatcher500 Bot started!</b>\nMonitoring Boom 500 Index on M1…")

        while True:
            try:
                log.info("Connecting to Deriv WebSocket…")
                async with websockets.connect(DERIV_WS_URL, ping_interval=30) as ws:
                    log.info("Connected ✅")

                    # Subscribe to 1-minute OHLC candles
                    subscribe_msg = {
                        "ticks_history": SYMBOL,
                        "adjust_start_time": 1,
                        "count": CANDLE_HISTORY,
                        "end": "latest",
                        "granularity": GRANULARITY,
                        "style": "candles",
                        "subscribe": 1,
                    }
                    await ws.send(json.dumps(subscribe_msg))
                    log.info(f"Subscribed to {SYMBOL} M1 candles")

                    async for raw in ws:
                        msg = json.loads(raw)
                        msg_type = msg.get("msg_type")

                        # ── Initial history ──────────────────────────────
                        if msg_type == "candles":
                            for c in msg["candles"]:
                                candles.append({
                                    "open":  float(c["open"]),
                                    "high":  float(c["high"]),
                                    "low":   float(c["low"]),
                                    "close": float(c["close"]),
                                    "epoch": c["epoch"],
                                })
                            # Keep only last CANDLE_HISTORY candles
                            while len(candles) > CANDLE_HISTORY:
                                candles.pop(0)
                            log.info(f"Loaded {len(candles)} historical candles")

                        # ── Live candle update ───────────────────────────
                        elif msg_type == "ohlc":
                            ohlc = msg["ohlc"]
                            new_candle = {
                                "open":  float(ohlc["open"]),
                                "high":  float(ohlc["high"]),
                                "low":   float(ohlc["low"]),
                                "close": float(ohlc["close"]),
                                "epoch": ohlc["epoch"],
                            }

                            # Update or append candle
                            if candles and candles[-1]["epoch"] == new_candle["epoch"]:
                                candles[-1] = new_candle          # update current candle
                            else:
                                candles.append(new_candle)        # new candle closed
                                log.info(
                                    f"New candle — O:{new_candle['open']} "
                                    f"H:{new_candle['high']} "
                                    f"L:{new_candle['low']} "
                                    f"C:{new_candle['close']} "
                                    f"{'🟢' if is_green(new_candle) else '🔴'}"
                                )
                                # Trim history
                                while len(candles) > CANDLE_HISTORY:
                                    candles.pop(0)

                                # Check for signal on every new closed candle
                                now = time.time()
                                if check_signal():
                                    if now - last_alert_time >= COOLDOWN_SECS:
                                        last_alert_time = now
                                        ts = datetime.utcnow().strftime("%H:%M UTC")
                                        alert = (
                                            "🚨 <b>SELL SIGNAL — Boom 500 Index</b>\n\n"
                                            f"📉 Small green candle after {MIN_RED_CANDLES}+ red candles\n"
                                            f"⏱ Duration: <b>4 minutes</b>\n"
                                            f"🕐 Time: {ts}\n\n"
                                            "⚠️ <i>Trade at your own risk</i>"
                                        )
                                        await send_telegram(session, alert)
                                    else:
                                        remaining = int(COOLDOWN_SECS - (now - last_alert_time))
                                        log.info(f"Signal found but cooldown active ({remaining}s remaining)")

                        elif msg_type == "error":
                            log.error(f"Deriv error: {msg.get('error', {}).get('message')}")

            except (websockets.exceptions.ConnectionClosed, Exception) as e:
                log.error(f"Connection error: {e} — reconnecting in 5s…")
                await asyncio.sleep(5)


# ── ENTRY POINT ──────────────────────────────────────────────────────────────
if __name__ == "__main__":
    asyncio.run(run_bot())
