"""
Multi-exchange order book connections for BTC.
Binance, Bybit, OKX, Coinbase — all public WebSocket streams.
"""
import asyncio, json, logging, time
from typing import Callable, Optional
import websockets, aiohttp

log = logging.getLogger("exchanges")


class LocalBook:
    """Maintains a local order book from snapshot + delta updates."""
    def __init__(self):
        self.bids = {}
        self.asks = {}

    def snapshot(self, bids, asks):
        self.bids = {str(b[0]): float(b[1]) for b in bids}
        self.asks = {str(a[0]): float(a[1]) for a in asks}

    def delta(self, bid_updates, ask_updates):
        for p, s in bid_updates:
            k = str(p)
            if float(s) == 0:
                self.bids.pop(k, None)
            else:
                self.bids[k] = float(s)
        for p, s in ask_updates:
            k = str(p)
            if float(s) == 0:
                self.asks.pop(k, None)
            else:
                self.asks[k] = float(s)

    def get(self, limit=1000):
        bids = sorted(self.bids.items(), key=lambda x: float(x[0]), reverse=True)[:limit]
        asks = sorted(self.asks.items(), key=lambda x: float(x[0]))[:limit]
        return (
            [{"price": float(p), "size": s} for p, s in bids],
            [{"price": float(p), "size": s} for p, s in asks],
        )


class ExchangeManager:
    EXCHANGES = ["binance", "bybit", "okx", "coinbase"]

    def __init__(self):
        self.books = {ex: {"bids": [], "asks": []} for ex in self.EXCHANGES}
        self.status = {ex: False for ex in self.EXCHANGES}
        self._local = {ex: LocalBook() for ex in self.EXCHANGES}
        self._running = False
        self._on_update: Optional[Callable] = None
        self._on_liquidation: Optional[Callable] = None
        self.liquidations = []  # recent liquidation events
        self.liq_count = 0      # running total count

    def on_update(self, cb: Callable):
        self._on_update = cb

    def on_liquidation(self, cb: Callable):
        self._on_liquidation = cb

    async def start(self):
        self._running = True
        await asyncio.gather(
            self._run_binance(),
            self._run_bybit(),
            self._run_okx(),
            self._run_coinbase(),
            self._run_binance_liquidations(),
            self._run_bybit_liquidations(),
            self._run_okx_liquidations(),
            return_exceptions=True,
        )

    async def stop(self):
        self._running = False

    def get_composite(self, limit=1000):
        """Merge all exchange books into composite bids/asks."""
        all_bids = {}
        all_asks = {}
        per_ex = {}

        for ex in self.EXCHANGES:
            b = self.books[ex]
            per_ex[ex] = {
                "bid_vol": sum(l["size"] for l in b["bids"]),
                "ask_vol": sum(l["size"] for l in b["asks"]),
                "connected": self.status[ex],
            }
            for lvl in b["bids"]:
                p = round(lvl["price"], 1)
                all_bids[p] = all_bids.get(p, 0) + lvl["size"]
            for lvl in b["asks"]:
                p = round(lvl["price"], 1)
                all_asks[p] = all_asks.get(p, 0) + lvl["size"]

        bids = sorted([{"price": p, "size": s} for p, s in all_bids.items()],
                       key=lambda x: -x["price"])[:limit]
        asks = sorted([{"price": p, "size": s} for p, s in all_asks.items()],
                       key=lambda x: x["price"])[:limit]

        return {"bids": bids, "asks": asks, "per_exchange": per_ex}

    async def _emit(self, exchange):
        bids, asks = self._local[exchange].get()
        self.books[exchange] = {"bids": bids, "asks": asks}
        if self._on_update:
            await self._on_update(exchange)

    async def _emit_liquidation(self, liq: dict):
        """Emit a normalized liquidation event."""
        self.liq_count += 1
        self.liquidations.append(liq)
        # Keep only last 200 liquidations in memory
        if len(self.liquidations) > 200:
            self.liquidations = self.liquidations[-200:]
        if self._on_liquidation:
            await self._on_liquidation(liq)

    # ── Binance (REST polling for deep book) ──────────────
    async def _run_binance(self):
        url = "https://api.binance.com/api/v3/depth?symbol=BTCUSDT&limit=5000"
        while self._running:
            try:
                async with aiohttp.ClientSession() as session:
                    self.status["binance"] = True
                    log.info("Binance connected (REST depth)")
                    while self._running:
                        async with session.get(url) as resp:
                            if resp.status == 200:
                                d = await resp.json()
                                self._local["binance"].snapshot(d["bids"], d["asks"])
                                await self._emit("binance")
                        await asyncio.sleep(2)  # poll every 2 seconds
            except Exception as e:
                log.warning("Binance error: %s", e)
                self.status["binance"] = False
                await asyncio.sleep(5)

    # ── Bybit ────────────────────────────────────────────────
    async def _run_bybit(self):
        url = "wss://stream.bybit.com/v5/public/linear"
        while self._running:
            try:
                async with websockets.connect(url, ping_interval=20) as ws:
                    await ws.send(json.dumps({
                        "op": "subscribe", "args": ["orderbook.200.BTCUSDT"]
                    }))
                    self.status["bybit"] = True
                    log.info("Bybit connected")
                    async for raw in ws:
                        d = json.loads(raw)
                        if d.get("topic") != "orderbook.200.BTCUSDT":
                            continue
                        data = d["data"]
                        b_updates = [(x[0], x[1]) for x in data.get("b", [])]
                        a_updates = [(x[0], x[1]) for x in data.get("a", [])]
                        if d["type"] == "snapshot":
                            self._local["bybit"].snapshot(b_updates, a_updates)
                        else:
                            self._local["bybit"].delta(b_updates, a_updates)
                        await self._emit("bybit")
            except Exception as e:
                log.warning("Bybit error: %s", e)
                self.status["bybit"] = False
                await asyncio.sleep(5)

    # ── OKX ──────────────────────────────────────────────────
    async def _run_okx(self):
        url = "wss://ws.okx.com:8443/ws/v5/public"
        while self._running:
            try:
                async with websockets.connect(url, ping_interval=20) as ws:
                    await ws.send(json.dumps({
                        "op": "subscribe",
                        "args": [{"channel": "books", "instId": "BTC-USDT-SWAP"}],
                    }))
                    self.status["okx"] = True
                    log.info("OKX connected (books - full depth)")
                    async for raw in ws:
                        d = json.loads(raw)
                        if "data" not in d:
                            continue
                        book = d["data"][0]
                        bids = [(x[0], x[1]) for x in book.get("bids", [])]
                        asks = [(x[0], x[1]) for x in book.get("asks", [])]
                        action = d.get("action", "snapshot")
                        if action == "snapshot":
                            self._local["okx"].snapshot(bids, asks)
                        else:
                            self._local["okx"].delta(bids, asks)
                        await self._emit("okx")
            except Exception as e:
                log.warning("OKX error: %s", e)
                self.status["okx"] = False
                await asyncio.sleep(5)

    # ── Coinbase ─────────────────────────────────────────────
    async def _run_coinbase(self):
        url = "wss://ws-feed.exchange.coinbase.com"
        while self._running:
            try:
                async with websockets.connect(
                    url, ping_interval=20, max_size=20 * 1024 * 1024,
                ) as ws:
                    await ws.send(json.dumps({
                        "type": "subscribe",
                        "product_ids": ["BTC-USD"],
                        "channels": ["level2_batch"],
                    }))
                    self.status["coinbase"] = True
                    log.info("Coinbase connected")
                    last_emit = 0
                    async for raw in ws:
                        d = json.loads(raw)
                        mtype = d.get("type")
                        if mtype == "snapshot":
                            self._local["coinbase"].snapshot(
                                d.get("bids", []), d.get("asks", [])
                            )
                            await self._emit("coinbase")
                        elif mtype == "l2update":
                            b_up, a_up = [], []
                            for side, price, size in d.get("changes", []):
                                if side == "buy":
                                    b_up.append((price, size))
                                else:
                                    a_up.append((price, size))
                            self._local["coinbase"].delta(b_up, a_up)
                            now = time.time()
                            if now - last_emit > 0.5:
                                await self._emit("coinbase")
                                last_emit = now
            except Exception as e:
                log.warning("Coinbase error: %s", e)
                self.status["coinbase"] = False
                await asyncio.sleep(5)

    # ═══════════════════════════════════════════════════════════
    #  LIQUIDATION STREAMS
    # ═══════════════════════════════════════════════════════════

    async def _run_binance_liquidations(self):
        """Binance Futures forced liquidation stream."""
        url = "wss://fstream.binance.com/ws/btcusdt@forceOrder"
        while self._running:
            try:
                async with websockets.connect(url, ping_interval=20) as ws:
                    log.info("Binance liquidations connected")
                    async for raw in ws:
                        d = json.loads(raw)
                        order = d.get("o", {})
                        if not order:
                            continue
                        side = order.get("S", "")  # BUY or SELL
                        price = float(order.get("p", 0))
                        qty = float(order.get("q", 0))
                        ts = int(order.get("T", time.time() * 1000))
                        await self._emit_liquidation({
                            "exchange": "binance",
                            "side": "long_liq" if side == "SELL" else "short_liq",
                            "price": price,
                            "size": qty,
                            "usd": round(price * qty, 2),
                            "time": ts,
                        })
            except Exception as e:
                log.warning("Binance liq error: %s", e)
                await asyncio.sleep(5)

    async def _run_bybit_liquidations(self):
        """Bybit liquidation stream."""
        url = "wss://stream.bybit.com/v5/public/linear"
        while self._running:
            try:
                async with websockets.connect(url, ping_interval=20) as ws:
                    await ws.send(json.dumps({
                        "op": "subscribe", "args": ["liquidation.BTCUSDT"]
                    }))
                    log.info("Bybit liquidations connected")
                    async for raw in ws:
                        d = json.loads(raw)
                        if d.get("topic") != "liquidation.BTCUSDT":
                            continue
                        data = d.get("data", {})
                        side = data.get("side", "")
                        price = float(data.get("price", 0))
                        qty = float(data.get("size", 0))
                        ts = int(data.get("updatedTime", time.time() * 1000))
                        await self._emit_liquidation({
                            "exchange": "bybit",
                            "side": "long_liq" if side == "Sell" else "short_liq",
                            "price": price,
                            "size": qty,
                            "usd": round(price * qty, 2),
                            "time": ts,
                        })
            except Exception as e:
                log.warning("Bybit liq error: %s", e)
                await asyncio.sleep(5)

    async def _run_okx_liquidations(self):
        """OKX liquidation orders stream."""
        url = "wss://ws.okx.com:8443/ws/v5/public"
        while self._running:
            try:
                async with websockets.connect(url, ping_interval=20) as ws:
                    await ws.send(json.dumps({
                        "op": "subscribe",
                        "args": [{"channel": "liquidation-orders", "instType": "SWAP"}],
                    }))
                    log.info("OKX liquidations connected")
                    async for raw in ws:
                        d = json.loads(raw)
                        if "data" not in d:
                            continue
                        for item in d["data"]:
                            inst = item.get("instId", "")
                            if "BTC" not in inst:
                                continue
                            details = item.get("details", [])
                            for det in details:
                                side = det.get("side", "")
                                price = float(det.get("bkPx", 0))
                                qty = float(det.get("sz", 0))
                                ts = int(det.get("ts", time.time() * 1000))
                                await self._emit_liquidation({
                                    "exchange": "okx",
                                    "side": "long_liq" if side == "sell" else "short_liq",
                                    "price": price,
                                    "size": qty,
                                    "usd": round(price * qty, 2),
                                    "time": ts,
                                })
            except Exception as e:
                log.warning("OKX liq error: %s", e)
                await asyncio.sleep(5)

