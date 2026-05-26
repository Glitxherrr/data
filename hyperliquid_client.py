"""
Hyperliquid REST + WebSocket client.
Handles historical candle fetching and real-time trade / order-book streams.
"""

import asyncio
import json
import time
import logging
from typing import Callable, Optional

import aiohttp
import websockets
from websockets.exceptions import ConnectionClosed

import config

log = logging.getLogger("hyperliquid")


# ─── REST helpers ────────────────────────────────────────────

async def fetch_candles(
    coin: str = config.COIN,
    interval: str = "15m",
    start_time: Optional[int] = None,
    end_time: Optional[int] = None,
) -> list[dict]:
    """Fetch historical candles from Hyperliquid REST API."""
    if end_time is None:
        end_time = int(time.time() * 1000)
    if start_time is None:
        start_time = end_time - config.HISTORY_DAYS * 86_400_000

    payload = {
        "type": "candleSnapshot",
        "req": {
            "coin": coin,
            "interval": interval,
            "startTime": start_time,
            "endTime": end_time,
        },
    }

    async with aiohttp.ClientSession() as session:
        async with session.post(config.HYPERLIQUID_REST_URL, json=payload) as resp:
            if resp.status != 200:
                log.error("REST error %s: %s", resp.status, await resp.text())
                return []
            raw = await resp.json()

    candles = []
    for c in raw:
        candles.append({
            "time": int(c["t"]) // 1000,       # lightweight-charts wants seconds
            "open": float(c["o"]),
            "high": float(c["h"]),
            "low": float(c["l"]),
            "close": float(c["c"]),
            "volume": float(c["v"]),
        })
    return candles


# ─── WebSocket manager ──────────────────────────────────────

class HyperliquidWS:
    """Manages a single WebSocket connection to Hyperliquid with auto-reconnect."""

    def __init__(self):
        self._ws: Optional[websockets.WebSocketClientProtocol] = None
        self._running = False
        self._on_trade: Optional[Callable] = None
        self._on_l2book: Optional[Callable] = None
        self._on_liquidation: Optional[Callable] = None
        self._reconnect_delay = 1

    def on_trade(self, cb: Callable):
        self._on_trade = cb

    def on_l2book(self, cb: Callable):
        self._on_l2book = cb

    def on_liquidation(self, cb: Callable):
        self._on_liquidation = cb

    async def start(self):
        """Connect and run the read loop forever (with auto-reconnect)."""
        self._running = True
        while self._running:
            try:
                await self._connect_and_run()
            except Exception as exc:
                log.warning("WS error: %s — reconnecting in %ss", exc, self._reconnect_delay)
                await asyncio.sleep(self._reconnect_delay)
                self._reconnect_delay = min(self._reconnect_delay * 2, 30)

    async def stop(self):
        self._running = False
        if self._ws:
            await self._ws.close()

    # ── internals ────────────────────────────────────────────

    async def _connect_and_run(self):
        log.info("Connecting to %s", config.HYPERLIQUID_WS_URL)
        async with websockets.connect(
            config.HYPERLIQUID_WS_URL,
            ping_interval=20,
            ping_timeout=10,
            max_size=10 * 1024 * 1024,
        ) as ws:
            self._ws = ws
            self._reconnect_delay = 1
            log.info("Connected — subscribing …")

            # Subscribe to trades
            await ws.send(json.dumps({
                "method": "subscribe",
                "subscription": {"type": "trades", "coin": config.COIN},
            }))

            # Subscribe to l2 order book
            await ws.send(json.dumps({
                "method": "subscribe",
                "subscription": {"type": "l2Book", "coin": config.COIN},
            }))

            # Subscribe to liquidations (all coins, filter BTC in handler)
            await ws.send(json.dumps({
                "method": "subscribe",
                "subscription": {"type": "trades", "coin": config.COIN},
            }))

            log.info("Subscribed to trades + l2Book + liquidations for %s", config.COIN)

            async for raw_msg in ws:
                try:
                    msg = json.loads(raw_msg)
                    channel = msg.get("channel")

                    if channel == "trades" and self._on_trade:
                        for trade in msg.get("data", []):
                            # Check if this trade is a liquidation
                            if trade.get("liquidation") and self._on_liquidation:
                                side_raw = trade.get("side", "B")
                                price = float(trade.get("px", 0))
                                qty = float(trade.get("sz", 0))
                                await self._on_liquidation({
                                    "exchange": "hyperliquid",
                                    "side": "long_liq" if side_raw == "A" else "short_liq",
                                    "price": price,
                                    "size": qty,
                                    "usd": round(price * qty, 2),
                                    "time": int(trade.get("time", time.time() * 1000)),
                                })
                            await self._on_trade(trade)

                    elif channel == "l2Book" and self._on_l2book:
                        await self._on_l2book(msg.get("data", {}))

                except json.JSONDecodeError:
                    log.warning("Bad JSON from WS: %s", raw_msg[:200])
                except Exception as exc:
                    log.error("Handler error: %s", exc, exc_info=True)
