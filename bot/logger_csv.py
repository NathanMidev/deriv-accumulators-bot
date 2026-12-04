"""Logging & CSV persistence module for Deriv Accumulators Challenge Bot."""
from __future__ import annotations

import csv
import logging
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path


@dataclass
class TradeRecord:
    timestamp_utc: str
    symbol: str
    contract_id: str
    entry_spot: float
    high_barrier: float
    low_barrier: float
    ticks_held: int
    buy_price: float
    sell_price: float
    pnl_usd: float
    challenge_balance_usd: float
    status: str


CSV_HEADERS = [
    "timestamp_utc",
    "symbol",
    "contract_id",
    "entry_spot",
    "high_barrier",
    "low_barrier",
    "ticks_held",
    "buy_price",
    "sell_price",
    "pnl_usd",
    "challenge_balance_usd",
    "status",
]


def setup_logger(log_path: Path) -> logging.Logger:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("deriv_accu_bot")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()

    fmt = logging.Formatter(
        "%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    logger.addHandler(sh)

    fh = logging.FileHandler(log_path, encoding="utf-8")
    fh.setFormatter(fmt)
    logger.addHandler(fh)
    return logger


class TradeCSVLogger:
    """Appends every settled trade immediately to CSV with flush."""

    def __init__(self, csv_path: Path, reset: bool = True) -> None:
        self.csv_path = csv_path
        self.csv_path.parent.mkdir(parents=True, exist_ok=True)
        if reset or not self.csv_path.exists():
            with self.csv_path.open("w", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow(CSV_HEADERS)

    def log_trade(self, rec: TradeRecord) -> None:
        with self.csv_path.open("a", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow([
                rec.timestamp_utc,
                rec.symbol,
                rec.contract_id,
                f"{rec.entry_spot:.5f}",
                f"{rec.high_barrier:.5f}",
                f"{rec.low_barrier:.5f}",
                rec.ticks_held,
                f"{rec.buy_price:.4f}",
                f"{rec.sell_price:.4f}",
                f"{rec.pnl_usd:+.4f}",
                f"{rec.challenge_balance_usd:.4f}",
                rec.status,
            ])
            f.flush()


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
