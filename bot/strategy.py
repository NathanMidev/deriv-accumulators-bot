"""Strategy module for Deriv Accumulators (1HZ10V, 2% growth, 2 ticks).

Grounded in Phase 1-3 empirical findings:
- Synthetic Volatility indices are memoryless RNGs; no martingale or gambler's fallacy.
- Validates live tick stream freshness, post-trade cooldown, and proposal barrier symmetry.
"""
from __future__ import annotations

import time
from collections import deque
from dataclasses import dataclass, field
from typing import Optional

from config import BotConfig
from risk import RiskManager


@dataclass
class TickSnapshot:
    quote: float
    epoch: int
    received_mono: float


@dataclass
class AccumulatorStrategy:
    cfg: BotConfig
    ticks: deque[TickSnapshot] = field(default_factory=lambda: deque(maxlen=50))

    def on_tick(self, quote: float, epoch: int) -> None:
        self.ticks.append(TickSnapshot(quote=quote, epoch=epoch, received_mono=time.monotonic()))

    def last_tick_age(self) -> Optional[float]:
        if not self.ticks:
            return None
        return time.monotonic() - self.ticks[-1].received_mono

    def can_request_entry(self, risk: RiskManager) -> tuple[bool, str]:
        if not self.ticks:
            return False, "waiting_first_tick"

        age = self.last_tick_age()
        if age is None or age > self.cfg.max_tick_age_sec:
            return False, f"stale_tick_stream (age={age:.1f}s)"

        if risk.last_trade_end_monotonic > 0:
            elapsed = time.monotonic() - risk.last_trade_end_monotonic
            needed = (
                self.cfg.cooldown_after_ko_sec
                if risk.last_trade_was_loss
                else self.cfg.cooldown_after_win_sec
            )
            if elapsed < needed:
                return False, f"cooldown ({elapsed:.1f}s/{needed:.1f}s)"

        return True, "ready"

    def validate_proposal(self, proposal: dict) -> tuple[bool, str, dict]:
        """Validate ACCU proposal ask_price, spot, and barrier symmetry."""
        ask_price = float(proposal.get("ask_price", 0.0))
        if abs(ask_price - self.cfg.fixed_stake_usd) > 0.01:
            return False, f"unexpected_ask_price ({ask_price})", {}

        spot = float(proposal.get("spot", 0.0))
        cd = proposal.get("contract_details", {}) or {}
        high_b_raw = cd.get("high_barrier")
        low_b_raw = cd.get("low_barrier")
        if spot <= 0 or high_b_raw is None or low_b_raw is None:
            return False, "missing_spot_or_barriers", {}

        high_b = float(high_b_raw)
        low_b = float(low_b_raw)
        if not (low_b < spot < high_b):
            return False, f"invalid_barriers (low={low_b}, spot={spot}, high={high_b})", {}

        up_dist = high_b - spot
        dn_dist = spot - low_b
        asym = abs(up_dist - dn_dist) / max(up_dist, dn_dist)
        if asym > self.cfg.max_barrier_asymmetry_ratio:
            return False, f"barrier_asymmetry ({asym:.3f} > {self.cfg.max_barrier_asymmetry_ratio})", {}

        meta = {
            "proposal_id": proposal["id"],
            "spot": spot,
            "high_barrier": high_b,
            "low_barrier": low_b,
            "ask_price": ask_price,
        }
        return True, "ok", meta
