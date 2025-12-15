import asyncio
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Tuple

import pandas as pd

from src.recorders.base import connect_to_ws
from src.utils.core import setup_logger, ts_us_to_str

logger = setup_logger("spot-recorder")


BINANCE_SPOT_WS_URLS: List[str] = [
    "wss://stream.binance.com:9443/stream?streams=",
    "wss://stream.binance.com:443/stream?streams=",
    "wss://data-stream.binance.vision/stream?streams=",
]

STREAMS = ["@bookTicker", "@aggTrade", "@depth@100ms"]
SYMBOL = "xrpusdt"
TIME_UNIT = "&timeUnit=MICROSECOND"

DATA_DIR = Path("data/spot")
FLUSH_INTERVAL_SEC = 60  # one parquet per minute (per stream)
RUN_DURATION_SEC = 15 * 60  # 15 minutes


def build_streams_url(symbol: str, ws_base: str) -> str:
    url = ws_base
    for i in range(len(STREAMS) - 1):
        url += symbol + STREAMS[i] + "/"
    url += symbol + STREAMS[-1] + TIME_UNIT
    return url


@dataclass
class BookTicker:
    ts_us: int
    symbol: str
    bid: float
    ask: float
    bid_qty: float
    ask_qty: float

    @property
    def mid(self) -> float:
        return 0.5 * (self.bid + self.ask)

    @property
    def spread(self) -> float:
        return self.ask - self.bid

    def to_row(self) -> dict:
        return {
            "ts_us": self.ts_us,
            "symbol": self.symbol,
            "bid": self.bid,
            "ask": self.ask,
            "bid_qty": self.bid_qty,
            "ask_qty": self.ask_qty,
            "mid": self.mid,
            "spread": self.spread,
        }


@dataclass
class AggTrade:
    ts_us: int
    symbol: str
    price: float
    qty: float
    is_taker_buy: bool

    def to_row(self) -> dict:
        return {
            "ts_us": self.ts_us,
            "symbol": self.symbol,
            "price": self.price,
            "qty": self.qty,
            "is_taker_buy": self.is_taker_buy,
            "signed_qty": self.qty if self.is_taker_buy else -self.qty,
        }


@dataclass
class DepthUpdate:
    ts_us: int
    symbol: str
    first_update_id: int
    last_update_id: int
    bids: List[Tuple[float, float]]
    asks: List[Tuple[float, float]]

    def to_row(self) -> dict:
        return {
            "ts_us": self.ts_us,
            "symbol": self.symbol,
            "first_update_id": self.first_update_id,
            "last_update_id": self.last_update_id,
            "bid_levels": self.bids,
            "ask_levels": self.asks,
            "bid_count": len(self.bids),
            "ask_count": len(self.asks),
        }


def parse_spot_ws_message(stream: str, data: dict):
    if stream.endswith("@bookTicker"):
        return BookTicker(
            ts_us=data["u"],
            symbol=data["s"],
            bid=float(data["b"]),
            ask=float(data["a"]),
            bid_qty=float(data["B"]),
            ask_qty=float(data["A"]),
        )

    if stream.endswith("@aggTrade"):
        return AggTrade(
            ts_us=data["T"],
            symbol=data["s"],
            price=float(data["p"]),
            qty=float(data["q"]),
            is_taker_buy=not data["m"],
        )

    if stream.endswith("@depth@100ms"):
        bids = [(float(p), float(q)) for p, q in data["b"]]
        asks = [(float(p), float(q)) for p, q in data["a"]]
        return DepthUpdate(
            ts_us=data["E"],
            symbol=data["s"],
            first_update_id=data["U"],
            last_update_id=data["u"],
            bids=bids,
            asks=asks,
        )

    return None


buffers: Dict[str, List[dict]] = defaultdict(list)
start_ts_us: Dict[str, int] = {}
seen_streams: set[str] = set()


def build_parquet_path(
    base_dir: Path,
    symbol: str,
    stream: str,
    start_ts: int,
    end_ts: int,
) -> Path:
    start_str = ts_us_to_str(start_ts)
    end_str = ts_us_to_str(end_ts)

    filename = f"{start_str}-{end_str}_{symbol}_{stream}.parquet"
    return base_dir / symbol / stream / filename


def flush_to_parquet(ws_url: str):
    logger.info("Flushing buffers to parquet")

    for stream, rows in list(buffers.items()):
        if not rows:
            logger.warning(f"[SKIP] {stream}: no rows buffered")
            continue

        df = pd.DataFrame(rows)

        start = start_ts_us.get(stream)
        if start is None:
            start = int(df["ts_us"].iloc[0])

        end = int(df["ts_us"].iloc[-1])

        path = build_parquet_path(
            DATA_DIR,
            SYMBOL,
            stream,
            start,
            end,
        )

        df.attrs["ws_url"] = ws_url
        df.attrs["symbol"] = SYMBOL
        df.attrs["stream"] = stream

        path.parent.mkdir(parents=True, exist_ok=True)
        df.to_parquet(path, index=False)

        logger.info(
            "PARQUET SAVED | stream=%s rows=%d window=%s–%s file=%s",
            stream,
            len(df),
            ts_us_to_str(start),
            ts_us_to_str(end),
            path.name,
        )

    buffers.clear()
    start_ts_us.clear()


def handle_ws_message(stream: str, data: dict):
    event = parse_spot_ws_message(stream, data)
    if event is None:
        return

    if stream.endswith("@bookTicker"):
        key = "bookTicker"
    elif stream.endswith("@aggTrade"):
        key = "aggTrade"
    elif stream.endswith("@depth@100ms"):
        key = "depth100ms"
    else:
        return

    if key not in seen_streams:
        logger.info(f"Receiving stream: {key}")
        seen_streams.add(key)

    row = event.to_row()
    buffers[key].append(row)

    if key not in start_ts_us:
        start_ts_us[key] = row["ts_us"]

    n = len(buffers[key])
    if n % 10_000 == 0:
        logger.info(f"[{key}] buffered rows={n}")


async def periodic_flush(ws_url: str, interval_sec: int):
    while True:
        await asyncio.sleep(interval_sec)
        logger.info("Periodic flush triggered")
        flush_to_parquet(ws_url)


async def run():
    ws_url = build_streams_url(SYMBOL, BINANCE_SPOT_WS_URLS[-1])

    logger.info("Starting spot recorder")
    logger.info(f"Symbol={SYMBOL}")
    logger.info(f"WS URL={ws_url}")
    logger.info(f"Flush interval={FLUSH_INTERVAL_SEC}s")

    flush_task = asyncio.create_task(periodic_flush(ws_url, FLUSH_INTERVAL_SEC))
    ws_task = asyncio.create_task(connect_to_ws(ws_url, handle_ws_message))

    try:
        done, pending = await asyncio.wait(
            {ws_task}, timeout=RUN_DURATION_SEC, return_when=asyncio.FIRST_COMPLETED
        )
        if ws_task in done:
            logger.warning("WebSocket exited before runtime limit")
        else:
            logger.info("Runtime limit reached, shutting down recorder.")
    finally:
        ws_task.cancel()
        flush_task.cancel()
        logger.info("Final flush before shutdown")
        flush_to_parquet(ws_url)


def main():
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        logger.info("Interrupted by user, exiting")


if __name__ == "__main__":
    main()
