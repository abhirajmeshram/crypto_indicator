import asyncio
import os
from contextlib import asynccontextmanager, suppress
from datetime import datetime, timezone

import httpx
from fastapi import FastAPI

BINANCE_BASE = "https://data-api.binance.vision"
SYMBOLS = [
    s.strip().upper()
    for s in os.getenv("SYMBOLS", "BTCUSDT,ETHUSDT,SOLUSDT").split(",")
    if s.strip()
]
POLL_INTERVAL = max(30, int(os.getenv("POLL_INTERVAL_SECONDS", "60")))

state: dict = {
    "status": "starting",
    "last_updated": None,
    "last_error": None,
    "prices": {},
}


async def poll_prices() -> None:
    async with httpx.AsyncClient(base_url=BINANCE_BASE, timeout=10.0) as client:
        while True:
            try:
                updated: dict[str, dict] = {}
                for symbol in SYMBOLS:
                    resp = await client.get(
                        "/api/v3/ticker/24hr", params={"symbol": symbol}
                    )
                    resp.raise_for_status()
                    data = resp.json()
                    updated[symbol] = {
                        "symbol": data["symbol"],
                        "lastPrice": float(data["lastPrice"]),
                        "change24hPct": float(data["priceChangePercent"]),
                        "high24h": float(data["highPrice"]),
                        "low24h": float(data["lowPrice"]),
                        "quoteVolume24h": round(float(data["quoteVolume"]), 2),
                    }
                state["prices"] = updated
                state["last_updated"] = datetime.now(timezone.utc).isoformat()
                state["last_error"] = None
                state["status"] = "ok"
            except Exception as exc:
                state["last_error"] = str(exc)
            await asyncio.sleep(POLL_INTERVAL)


@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(poll_prices())
    try:
        yield
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task


app = FastAPI(title="Crypto Stream Bot", lifespan=lifespan)


@app.get("/")
def root():
    return {
        "service": "crypto-stream-bot",
        "status": state["status"],
        "symbols": SYMBOLS,
        "last_updated": state["last_updated"],
        "last_error": state["last_error"],
    }


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/prices")
def prices():
    return {
        "last_updated": state["last_updated"],
        "last_error": state["last_error"],
        "prices": state["prices"],
    }
