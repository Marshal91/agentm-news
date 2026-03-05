"""
╔══════════════════════════════════════════════════════════════╗
║     OLYMPTRADE NEWS EVENT AGENT — Economic Calendar v1      ║
║  Trades NFP · CPI · Fed Rate · GDP around event windows     ║
║  Two signals per event: PRE (15min before) + POST (reaction)║
║  Nairobi EAT timezone aware · WhatsApp alerts via Twilio    ║
╚══════════════════════════════════════════════════════════════╝
"""

import asyncio
import json
import logging
import os
import random
from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo
from typing import Optional

import httpx
import numpy as np
import pandas as pd
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from fastapi import FastAPI
from fastapi.responses import JSONResponse, HTMLResponse
from pathlib import Path
from twilio.rest import Client as TwilioClient

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("agent_news")

# ─── Config ─────────────────────────────────────────────────
TWILIO_ACCOUNT_SID = os.environ.get("TWILIO_ACCOUNT_SID", "")
TWILIO_AUTH_TOKEN  = os.environ.get("TWILIO_AUTH_TOKEN", "")
TWILIO_FROM        = os.environ.get("TWILIO_WHATSAPP_FROM", "whatsapp:+14155238886")
ALERT_TO           = os.environ.get("ALERT_WHATSAPP_TO", "")
TD_KEY             = os.environ.get("TWELVE_DATA_KEY", "demo")
MIN_CONFIDENCE     = float(os.environ.get("MIN_CONFIDENCE", "75"))
TRADE_AMOUNT       = float(os.environ.get("TRADE_AMOUNT", "5"))
PAYOUT_PCT         = float(os.environ.get("PAYOUT_PCT", "80"))

NAIROBI_TZ = ZoneInfo("Africa/Nairobi")

# ─── In-memory state ─────────────────────────────────────────
signal_log   = []
agent_status = {
    "running": False,
    "last_check": None,
    "alerts_sent": 0,
    "next_event": None,
    "events_today": 0,
}

# ─── Assets most affected by each event type ─────────────────
EVENT_ASSETS = {
    "NFP":  ["EURUSD", "GBPUSD", "BTCUSD"],
    "CPI":  ["EURUSD", "GBPUSD", "XAUUSD"],
    "FED":  ["EURUSD", "GBPUSD", "XAUUSD", "BTCUSD"],
    "GDP":  ["EURUSD", "GBPUSD"],
}

TD_SYMBOLS = {
    "EURUSD": "EUR/USD",
    "GBPUSD": "GBP/USD",
    "XAUUSD": "XAU/USD",
    "BTCUSD": "BTC/USD",
}


# ════════════════════════════════════════════════════════════
#  ECONOMIC CALENDAR — fetches from Twelve Data
# ════════════════════════════════════════════════════════════

TRACKED_EVENTS = [
    "Non-Farm Payrolls",
    "Nonfarm Payrolls",
    "CPI",
    "Consumer Price Index",
    "Fed Interest Rate Decision",
    "Federal Funds Rate",
    "FOMC",
    "GDP",
    "Gross Domestic Product",
]

async def fetch_economic_calendar() -> list[dict]:
    """
    Fetch upcoming high-impact economic events from Twelve Data.
    Returns list of events with name, country, datetime, impact.
    Falls back to hardcoded schedule if API unavailable.
    """
    if TD_KEY and TD_KEY != "demo":
        try:
            # Twelve Data economic calendar endpoint
            now = datetime.now(timezone.utc)
            start = now.strftime("%Y-%m-%d")
            end   = (now + timedelta(days=7)).strftime("%Y-%m-%d")
            url   = (
                f"https://api.twelvedata.com/economic_calendar"
                f"?start_date={start}&end_date={end}"
                f"&importance=high&country=US"
                f"&apikey={TD_KEY}"
            )
            async with httpx.AsyncClient(timeout=15) as client:
                r = await client.get(url)
                data = r.json()

            if data.get("status") == "ok" and "result" in data:
                events = []
                for e in data["result"].get("list", []):
                    name = e.get("event", "")
                    # Only track our target events
                    if any(k.lower() in name.lower() for k in TRACKED_EVENTS):
                        try:
                            dt = datetime.fromisoformat(e["date"].replace("Z", "+00:00"))
                        except Exception:
                            continue
                        events.append({
                            "name":     name,
                            "type":     classify_event(name),
                            "country":  e.get("country", "US"),
                            "datetime": dt,
                            "impact":   e.get("importance", "high"),
                            "forecast": e.get("forecast", "N/A"),
                            "previous": e.get("previous", "N/A"),
                        })
                log.info(f"Fetched {len(events)} tracked events from Twelve Data calendar")
                return events

        except Exception as e:
            log.warning(f"Calendar fetch failed: {e} — using hardcoded schedule")

    # ── Fallback: hardcoded 2026 schedule for key events ────
    return get_hardcoded_schedule()


def classify_event(name: str) -> str:
    name_lower = name.lower()
    if "nonfarm" in name_lower or "non-farm" in name_lower or "nfp" in name_lower:
        return "NFP"
    if "cpi" in name_lower or "consumer price" in name_lower or "inflation" in name_lower:
        return "CPI"
    if "fed" in name_lower or "fomc" in name_lower or "federal funds" in name_lower or "interest rate" in name_lower:
        return "FED"
    if "gdp" in name_lower or "gross domestic" in name_lower:
        return "GDP"
    return "OTHER"


def get_hardcoded_schedule() -> list[dict]:
    """
    Hardcoded 2026 schedule for major US events.
    NFP  = first Friday of each month at 13:30 UTC (16:30 EAT)
    CPI  = ~mid-month Tuesday/Wednesday at 13:30 UTC
    FOMC = 8 meetings/year, Wed at 19:00 UTC (22:00 EAT)
    GDP  = quarterly, ~last Thursday at 13:30 UTC
    """
    now = datetime.now(timezone.utc)
    events = []

    # 2026 NFP dates (first Friday of each month) at 13:30 UTC
    nfp_dates = [
        "2026-03-06 13:30", "2026-04-03 13:30", "2026-05-01 13:30",
        "2026-06-05 13:30", "2026-07-02 13:30", "2026-08-07 13:30",
        "2026-09-04 13:30", "2026-10-02 13:30", "2026-11-06 13:30",
        "2026-12-04 13:30",
    ]

    # 2026 CPI dates at 13:30 UTC
    cpi_dates = [
        "2026-03-11 13:30", "2026-04-10 13:30", "2026-05-13 13:30",
        "2026-06-10 13:30", "2026-07-14 13:30", "2026-08-12 13:30",
        "2026-09-11 13:30", "2026-10-14 13:30", "2026-11-13 13:30",
        "2026-12-10 13:30",
    ]

    # 2026 FOMC dates at 19:00 UTC
    fomc_dates = [
        "2026-03-18 19:00", "2026-05-06 19:00", "2026-06-17 19:00",
        "2026-07-29 19:00", "2026-09-16 19:00", "2026-11-04 19:00",
        "2026-12-16 19:00",
    ]

    # 2026 GDP dates at 13:30 UTC (advance estimate)
    gdp_dates = [
        "2026-04-29 13:30", "2026-07-29 13:30",
        "2026-10-28 13:30", "2026-01-28 13:30",
    ]

    schedule = [
        ("Non-Farm Payrolls", "NFP",  nfp_dates),
        ("CPI (US)",          "CPI",  cpi_dates),
        ("FOMC Rate Decision","FED",  fomc_dates),
        ("GDP (Advance)",     "GDP",  gdp_dates),
    ]

    for name, etype, dates in schedule:
        for d in dates:
            try:
                dt = datetime.strptime(d, "%Y-%m-%d %H:%M").replace(tzinfo=timezone.utc)
                if dt > now - timedelta(hours=2):  # include recent past
                    events.append({
                        "name":     name,
                        "type":     etype,
                        "country":  "US",
                        "datetime": dt,
                        "impact":   "high",
                        "forecast": "N/A",
                        "previous": "N/A",
                    })
            except Exception:
                continue

    events.sort(key=lambda x: x["datetime"])
    log.info(f"Using hardcoded schedule: {len(events)} upcoming events")
    return events


# ════════════════════════════════════════════════════════════
#  MARKET DATA — Twelve Data 5-min candles
# ════════════════════════════════════════════════════════════

async def fetch_candles(asset: str, n: int = 60) -> pd.DataFrame:
    """Fetch recent 5-min OHLCV candles for momentum analysis."""
    if TD_KEY and TD_KEY != "demo":
        try:
            symbol = TD_SYMBOLS.get(asset, "EUR/USD")
            url = (
                f"https://api.twelvedata.com/time_series"
                f"?symbol={symbol}&interval=5min"
                f"&outputsize={n}&apikey={TD_KEY}"
            )
            async with httpx.AsyncClient(timeout=15) as client:
                r = await client.get(url)
                data = r.json()

            if data.get("status") == "ok" and "values" in data:
                rows = []
                for v in reversed(data["values"]):
                    rows.append({
                        "time":   v["datetime"],
                        "open":   float(v["open"]),
                        "high":   float(v["high"]),
                        "low":    float(v["low"]),
                        "close":  float(v["close"]),
                        "volume": float(v.get("volume", 1)),
                    })
                df = pd.DataFrame(rows).reset_index(drop=True)
                df["_source"] = "LIVE"
                return df
            else:
                log.warning(f"TD candle error for {asset}: {data.get('message','')}")
        except Exception as e:
            log.warning(f"Candle fetch failed for {asset}: {e}")

    # Fallback simulation
    base = {"EURUSD": 1.085, "GBPUSD": 1.265, "XAUUSD": 2900.0, "BTCUSD": 85000.0}.get(asset, 1.0)
    closes = [base]
    for _ in range(n - 1):
        closes.append(closes[-1] * (1 + random.gauss(0, 0.0008)))
    rows = []
    for i, c in enumerate(closes):
        o = closes[i-1] if i > 0 else c
        h = max(o,c) * (1 + abs(random.gauss(0, 0.0003)))
        l = min(o,c) * (1 - abs(random.gauss(0, 0.0003)))
        rows.append({"time": i, "open": o, "high": h, "low": l, "close": c, "volume": 1000})
    df = pd.DataFrame(rows)
    df["_source"] = "DEMO"
    return df


# ════════════════════════════════════════════════════════════
#  EVENT SIGNAL ENGINE
# ════════════════════════════════════════════════════════════

def rsi(series: pd.Series, period: int = 14) -> pd.Series:
    delta = series.diff()
    gain  = delta.clip(lower=0).rolling(period).mean()
    loss  = (-delta.clip(upper=0)).rolling(period).mean()
    rs    = gain / (loss + 1e-9)
    return 100 - (100 / (1 + rs))


def analyse_momentum(df: pd.DataFrame, asset: str) -> dict:
    """
    Analyse recent momentum to determine direction bias.
    Used alongside event context to build a signal.
    """
    close      = df["close"]
    rsi_val    = rsi(close).iloc[-1]
    ema20      = close.ewm(span=20, adjust=False).mean().iloc[-1]
    ema50      = close.ewm(span=50, adjust=False).mean().iloc[-1]
    price      = close.iloc[-1]
    price_5ago = close.iloc[-5] if len(close) >= 5 else close.iloc[0]
    momentum   = (price - price_5ago) / (price_5ago + 1e-9) * 100

    bull_pts = 0
    bear_pts = 0
    reasons  = []

    if rsi_val > 55:
        bull_pts += 1
        reasons.append(f"RSI bullish ({rsi_val:.1f})")
    elif rsi_val < 45:
        bear_pts += 1
        reasons.append(f"RSI bearish ({rsi_val:.1f})")

    if ema20 > ema50:
        bull_pts += 1
        reasons.append("EMA20 > EMA50 — uptrend")
    else:
        bear_pts += 1
        reasons.append("EMA20 < EMA50 — downtrend")

    if price > ema20:
        bull_pts += 1
        reasons.append("Price above EMA20")
    else:
        bear_pts += 1
        reasons.append("Price below EMA20")

    if momentum > 0.05:
        bull_pts += 1
        reasons.append(f"Positive 25-min momentum (+{momentum:.3f}%)")
    elif momentum < -0.05:
        bear_pts += 1
        reasons.append(f"Negative 25-min momentum ({momentum:.3f}%)")

    return {
        "bull_pts": bull_pts,
        "bear_pts": bear_pts,
        "rsi":      round(rsi_val, 2),
        "momentum": round(momentum, 4),
        "reasons":  reasons,
        "price":    round(price, 6),
        "source":   df["_source"].iloc[-1] if "_source" in df.columns else "UNKNOWN",
    }


async def generate_event_signal(
    event: dict,
    signal_type: str,  # "PRE" or "POST"
) -> list[dict]:
    """
    Generate trading signals for an economic event.

    PRE signal  — fired 15 min before event
      Logic: trade WITH current momentum (anticipation move)
      Expiry: 1 hour (covers event + reaction)

    POST signal — fired 5 min after event
      Logic: trade in direction of initial market reaction
      Expiry: 1 hour (ride the wave)
    """
    signals   = []
    event_type = event["type"]
    assets     = EVENT_ASSETS.get(event_type, ["EURUSD", "GBPUSD"])
    now_eat    = datetime.now(NAIROBI_TZ).strftime("%H:%M EAT")

    for asset in assets:
        try:
            df       = await fetch_candles(asset, n=60)
            momentum = analyse_momentum(df, asset)

            bull = momentum["bull_pts"]
            bear = momentum["bear_pts"]
            total = bull + bear
            if total == 0:
                continue

            # Determine direction
            if bull > bear:
                direction = "CALL ↑"
                score     = bull
            elif bear > bull:
                direction = "PUT ↓"
                score     = bear
            else:
                continue  # No clear bias

            # Confidence: base 65% + momentum strength bonus
            confidence = round(min(95, 65 + (score / total) * 30), 1)

            # POST signals get a boost — market has already shown direction
            if signal_type == "POST":
                confidence = round(min(95, confidence + 8), 1)

            if confidence < MIN_CONFIDENCE:
                log.info(f"{asset} {signal_type} signal below threshold ({confidence}% < {MIN_CONFIDENCE}%)")
                continue

            signal = {
                "asset":        asset,
                "direction":    direction,
                "confidence":   confidence,
                "expiry":       "1 hour",
                "price":        momentum["price"],
                "rsi":          momentum["rsi"],
                "momentum":     momentum["momentum"],
                "reasons":      momentum["reasons"],
                "event_name":   event["name"],
                "event_type":   event["type"],
                "event_time":   event["datetime"].isoformat(),
                "signal_type":  signal_type,  # PRE or POST
                "forecast":     event.get("forecast", "N/A"),
                "previous":     event.get("previous", "N/A"),
                "data_source":  momentum["source"],
                "nairobi_time": now_eat,
                "timestamp":    datetime.now(timezone.utc).isoformat(),
            }
            signals.append(signal)
            log.info(f"EVENT SIGNAL [{signal_type}]: {asset} {direction} | {confidence}% | {event['name']}")

        except Exception as e:
            log.error(f"Signal generation failed for {asset}: {e}")

    return signals


# ════════════════════════════════════════════════════════════
#  WHATSAPP ALERT
# ════════════════════════════════════════════════════════════

def send_whatsapp_alert(signal: dict):
    if not TWILIO_ACCOUNT_SID or not TWILIO_AUTH_TOKEN or not ALERT_TO:
        log.warning("Twilio not configured — skipping alert")
        return False

    direction_emoji = "🟢" if "CALL" in signal["direction"] else "🔴"
    type_emoji      = "⏰" if signal["signal_type"] == "PRE" else "⚡"
    type_label      = "PRE-EVENT (15min before)" if signal["signal_type"] == "PRE" else "POST-EVENT (reaction)"
    source_badge    = "🟢 LIVE MARKET DATA" if signal["data_source"] == "LIVE" else "🟡 DEMO DATA"
    reasons_str     = "\n  • ".join(signal["reasons"])
    event_dt        = datetime.fromisoformat(signal["event_time"])
    event_eat       = event_dt.astimezone(NAIROBI_TZ).strftime("%d %b %Y %H:%M EAT")

    msg = (
        f"{'='*35}\n"
        f"📰 *NEWS EVENT SIGNAL ALERT*\n"
        f"{'='*35}\n"
        f"{type_emoji} *{type_label}*\n"
        f"{direction_emoji} *{signal['asset']}* — *{signal['direction']}*\n\n"
        f"📅 Event: *{signal['event_name']}*\n"
        f"🕐 Event Time: {event_eat}\n"
        f"📊 Forecast: {signal['forecast']} | Previous: {signal['previous']}\n\n"
        f"💰 Entry Price: `{signal['price']}`\n"
        f"⏱ Expiry: *{signal['expiry']}*\n"
        f"📊 Confidence: *{signal['confidence']}%*\n"
        f"📉 RSI: {signal['rsi']} | Momentum: {signal['momentum']}%\n\n"
        f"📋 *Momentum Reasons:*\n  • {reasons_str}\n\n"
        f"📡 Data: *{source_badge}*\n"
        f"🕐 Nairobi: {signal['nairobi_time']}\n"
        f"✅ _News-driven · 1-hour expiry_\n"
        f"⚠️ _Always trade responsibly. Not financial advice._\n"
        f"🕐 {signal['timestamp']}"
    )

    try:
        client  = TwilioClient(TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN)
        message = client.messages.create(body=msg, from_=TWILIO_FROM, to=ALERT_TO)
        log.info(f"WhatsApp alert sent! SID: {message.sid}")
        return True
    except Exception as e:
        log.error(f"Twilio send failed: {e}")
        return False


# ════════════════════════════════════════════════════════════
#  EVENT MONITOR LOOP
# ════════════════════════════════════════════════════════════

# Track which signals have already fired (prevent duplicates)
fired_signals: set = set()


async def check_economic_events():
    """
    Runs every 5 minutes. Checks if any tracked event is:
    - 15 min away  → fire PRE signal
    - 5 min past   → fire POST signal
    """
    log.info("─── Checking economic calendar ───")
    agent_status["last_check"] = datetime.now(timezone.utc).isoformat()
    now = datetime.now(timezone.utc)

    events = await fetch_economic_calendar()
    if not events:
        log.info("No upcoming events found")
        return

    # Find next event for status display
    future = [e for e in events if e["datetime"] > now]
    if future:
        next_e    = future[0]
        mins_away = int((next_e["datetime"] - now).total_seconds() / 60)
        eat_time  = next_e["datetime"].astimezone(NAIROBI_TZ).strftime("%d %b %H:%M EAT")
        agent_status["next_event"] = f"{next_e['name']} in {mins_away}min ({eat_time})"

    signals_fired = 0

    for event in events:
        event_dt   = event["datetime"]
        mins_until = (event_dt - now).total_seconds() / 60
        mins_past  = (now - event_dt).total_seconds() / 60

        # PRE signal window: 16-14 minutes before event
        pre_key = f"PRE_{event['name']}_{event_dt.date()}_{event_dt.hour}"
        if 14 <= mins_until <= 16 and pre_key not in fired_signals:
            log.info(f"PRE-EVENT window: {event['name']} in {mins_until:.1f} min")
            sigs = await generate_event_signal(event, "PRE")
            for s in sigs:
                signal_log.insert(0, s)
                if len(signal_log) > 100:
                    signal_log.pop()
                sent = send_whatsapp_alert(s)
                if sent:
                    agent_status["alerts_sent"] += 1
                    signals_fired += 1
            fired_signals.add(pre_key)

        # POST signal window: 5-7 minutes after event
        post_key = f"POST_{event['name']}_{event_dt.date()}_{event_dt.hour}"
        if 5 <= mins_past <= 7 and post_key not in fired_signals:
            log.info(f"POST-EVENT window: {event['name']} was {mins_past:.1f} min ago")
            sigs = await generate_event_signal(event, "POST")
            for s in sigs:
                signal_log.insert(0, s)
                if len(signal_log) > 100:
                    signal_log.pop()
                sent = send_whatsapp_alert(s)
                if sent:
                    agent_status["alerts_sent"] += 1
                    signals_fired += 1
            fired_signals.add(post_key)

    agent_status["events_today"] = len([
        e for e in events
        if e["datetime"].date() == now.date()
    ])

    log.info(f"Calendar check complete. Next: {agent_status.get('next_event','N/A')}")


# ════════════════════════════════════════════════════════════
#  FASTAPI APP
# ════════════════════════════════════════════════════════════

app = FastAPI(title="OlympTrade News Event Agent")


@app.get("/")
async def root():
    stats = th_stats()
    return {
        "status":       "running",
        "agent":        "OlympTrade News Event Agent v1",
        "last_check":   agent_status["last_check"],
        "next_event":   agent_status.get("next_event", "Checking..."),
        "events_today": agent_status["events_today"],
        "alerts_sent":  agent_status["alerts_sent"],
        "signals_in_log": len(signal_log),
        "nairobi_time": datetime.now(NAIROBI_TZ).strftime("%H:%M EAT"),
        "data_source":  "Twelve Data" if TD_KEY != "demo" else "Demo/Simulated",
    }


def th_stats():
    """Lightweight stats — no dependency on trade_history module."""
    return {}


@app.get("/health")
def health():
    return {"ok": True, "timestamp": datetime.now(timezone.utc).isoformat()}


@app.get("/signals")
def get_signals(limit: int = 20):
    return {"signals": signal_log[:limit], "total": len(signal_log)}


@app.get("/signals/latest")
def latest_signal():
    if signal_log:
        return signal_log[0]
    return {"message": "No signals yet"}


@app.get("/calendar")
async def get_calendar():
    """Return upcoming tracked events."""
    events = await fetch_economic_calendar()
    now    = datetime.now(timezone.utc)
    result = []
    for e in events[:20]:
        mins_away = int((e["datetime"] - now).total_seconds() / 60)
        eat_time  = e["datetime"].astimezone(NAIROBI_TZ).strftime("%d %b %Y %H:%M EAT")
        result.append({
            "name":      e["name"],
            "type":      e["type"],
            "datetime":  e["datetime"].isoformat(),
            "eat_time":  eat_time,
            "mins_away": mins_away,
            "forecast":  e.get("forecast", "N/A"),
            "previous":  e.get("previous", "N/A"),
        })
    return {"events": result, "count": len(result)}


@app.post("/check")
async def manual_check():
    """Manually trigger an event calendar check."""
    await check_economic_events()
    return {
        "message":    "Calendar check complete",
        "next_event": agent_status.get("next_event", "None upcoming"),
        "signals":    len(signal_log),
    }


@app.get("/dashboard", response_class=HTMLResponse)
async def dashboard():
    html_path = Path(__file__).parent / "dashboard_news.html"
    if html_path.exists():
        return HTMLResponse(content=html_path.read_text())
    return HTMLResponse(content="<h1>Dashboard loading...</h1>")


# ════════════════════════════════════════════════════════════
#  STARTUP
# ════════════════════════════════════════════════════════════

@app.on_event("startup")
async def startup():
    log.info("🚀 OlympTrade News Event Agent v1 starting...")
    scheduler = AsyncIOScheduler(timezone="UTC")

    # Check calendar every 5 minutes
    scheduler.add_job(
        lambda: asyncio.create_task(check_economic_events()),
        "interval",
        minutes=5,
        id="check_events",
    )

    # Run immediately on startup
    scheduler.add_job(
        lambda: asyncio.create_task(check_economic_events()),
        "date",
        run_date=datetime.now(timezone.utc) + timedelta(seconds=5),
    )

    scheduler.start()
    agent_status["running"] = True
    log.info("✅ Event monitor running — checking every 5 minutes")
