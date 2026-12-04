"""Risk management module enforcing Rules 2, 3, and 5."""
from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Optional

from config import BotConfig


@dataclass
class RiskManager:
    cfg: BotConfig
    challenge_balance: float = field(init=False)
    demo_account_balance: Optional[float] = None
    start_monotonic: float = field(default_factory=time.monotonic)
    total_trades: int = 0
    wins: int = 0
    losses: int = 0
    consecutive_api_errors: int = 0
    peak_balance: float = field(init=False)
    min_balance: float = field(init=False)
    last_trade_was_loss: bool = False
    last_trade_end_monotonic: float = 0.0

    def __post_init__(self) -> None:
        self.challenge_balance = round(self.cfg.initial_challenge_balance, 4)
        self.peak_balance = self.challenge_balance
        self.min_balance = self.challenge_balance

    def get_fixed_stake(self) -> float:
        """Rule 2: Stake is strictly fixed at $1.00 USD forever."""
        return self.cfg.fixed_stake_usd

    @property
    def cumulative_gain(self) -> float:
        return round(self.challenge_balance - self.cfg.initial_challenge_balance, 4)

    @property
    def elapsed_seconds(self) -> float:
        return time.monotonic() - self.start_monotonic

    @property
    def win_rate_pct(self) -> float:
        if self.total_trades == 0:
            return 0.0
        return (self.wins / self.total_trades) * 100.0

    @property
    def progress_pct(self) -> float:
        return (self.cumulative_gain / self.cfg.target_gain_usd) * 100.0

    def record_trade_result(self, pnl_usd: float) -> None:
        """Rule 3: Update internal challenge balance from real API P&L."""
        self.total_trades += 1
        self.challenge_balance = round(self.challenge_balance + pnl_usd, 4)
        if pnl_usd > 0:
            self.wins += 1
            self.last_trade_was_loss = False
        else:
            self.losses += 1
            self.last_trade_was_loss = True
        self.peak_balance = max(self.peak_balance, self.challenge_balance)
        self.min_balance = min(self.min_balance, self.challenge_balance)
        self.last_trade_end_monotonic = time.monotonic()
        self.consecutive_api_errors = 0

    def record_api_error(self) -> None:
        self.consecutive_api_errors += 1

    def reset_api_errors(self) -> None:
        self.consecutive_api_errors = 0

    def check_stop_condition(self) -> Optional[str]:
        """Rule 5: Check all mandatory automatic stop conditions."""
        if self.cumulative_gain >= self.cfg.target_gain_usd or self.challenge_balance >= self.cfg.target_balance_usd:
            return (
                f"OBJECTIF_ATTEINT (solde={self.challenge_balance:.2f} USD, "
                f"gain={self.cumulative_gain:+.2f} USD >= +{self.cfg.target_gain_usd:.2f} USD)"
            )
        if self.challenge_balance < self.cfg.min_balance_usd:
            return (
                f"CAPITAL_INSUFFISANT (solde={self.challenge_balance:.2f} USD "
                f"< {self.cfg.min_balance_usd:.2f} USD)"
            )
        if self.consecutive_api_errors >= self.cfg.max_consecutive_api_errors:
            return (
                f"ERREUR_API_REPETEE ({self.consecutive_api_errors} erreurs consecutives)"
            )
        if self.elapsed_seconds >= self.cfg.max_session_seconds:
            return (
                f"DUREE_MAXIMALE_ATTEINTE ({self.elapsed_seconds / 3600:.2f}h >= 3.00h)"
            )
        return None
