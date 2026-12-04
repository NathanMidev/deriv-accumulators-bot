"""Configuration module for Deriv Accumulators Bot.

Reads credentials and account IDs strictly from environment variables or a local `.env`
file at the project root. Never hardcodes or logs secrets.
Defaults strictly to DEMO mode.
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
LOGS_DIR = BASE_DIR / "logs"
LOGS_DIR.mkdir(parents=True, exist_ok=True)
ENV_FILE = BASE_DIR / ".env"


def _parse_env_file(path: Path) -> dict[str, str]:
    data: dict[str, str] = {}
    if not path.exists():
        return data
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        data[k.strip()] = v.strip().strip('"').strip("'")
    return data


@dataclass(frozen=True)
class BotConfig:
    # Credentials (never printed or logged)
    api_token: str
    app_id: str
    api_base_url: str
    credential_source: str

    # Account mode ("demo" by default; "real" requires explicit --mode real)
    mode: str = "demo"
    allowed_demo_account_id: str = ""
    allowed_real_account_id: str = ""

    # Trade parameters (fixed $1.00 stake, no martingale)
    symbol: str = "1HZ10V"
    contract_type: str = "ACCU"
    growth_rate: float = 0.03
    fixed_stake_usd: float = 1.00
    currency: str = "USD"
    target_ticks: int = 2

    # Balance & stop conditions
    initial_challenge_balance: float = 4.00
    target_gain_usd: float = 3.00
    min_balance_usd: float = 1.00
    max_consecutive_api_errors: int = 3
    max_session_seconds: int = 3 * 3600  # 3 hours

    # Execution & timing
    cooldown_after_win_sec: float = 1.0
    cooldown_after_ko_sec: float = 2.0
    max_tick_age_sec: float = 5.0
    ping_interval_sec: float = 20.0
    request_timeout_sec: float = 15.0
    contract_settle_timeout_sec: float = 30.0
    max_barrier_asymmetry_ratio: float = 0.15

    # Output paths (relative to repository root)
    csv_log_path: Path = LOGS_DIR / "trades.csv"
    bot_log_path: Path = LOGS_DIR / "bot.log"
    summary_json_path: Path = LOGS_DIR / "session_summary.json"

    @property
    def target_account_id(self) -> str:
        if self.mode == "real":
            if not self.allowed_real_account_id:
                raise RuntimeError("DERIV_REAL_ACCOUNT_ID is not set in environment or .env.")
            return self.allowed_real_account_id
        if not self.allowed_demo_account_id:
            raise RuntimeError("DERIV_DEMO_ACCOUNT_ID is not set in environment or .env.")
        return self.allowed_demo_account_id

    @property
    def target_balance_usd(self) -> float:
        return round(self.initial_challenge_balance + self.target_gain_usd, 4)


def load_config() -> BotConfig:
    """Load credentials and account IDs from OS environment variables or local `.env`."""
    env_map = _parse_env_file(ENV_FILE)

    def _get(*keys: str, default: str = "") -> str:
        for k in keys:
            val = os.environ.get(k)
            if val:
                return val.strip()
        for k in keys:
            val = env_map.get(k)
            if val:
                return val.strip()
        return default

    token = _get("DERIV_TOKEN", "DERIV_PAT_TOKEN")
    app_id = _get("DERIV_APP_ID")
    base_url = _get("DERIV_API_BASE_URL", default="https://api.derivws.com")
    demo_id = _get("DERIV_DEMO_ACCOUNT_ID")
    real_id = _get("DERIV_REAL_ACCOUNT_ID")

    if not token or not app_id:
        raise RuntimeError(
            "Missing DERIV_TOKEN or DERIV_APP_ID. Copy .env.example to .env and fill in your credentials."
        )

    source = "os.environ" if os.environ.get("DERIV_TOKEN") else ".env"
    return BotConfig(
        api_token=token,
        app_id=str(app_id),
        api_base_url=base_url.rstrip("/"),
        credential_source=source,
        allowed_demo_account_id=demo_id,
        allowed_real_account_id=real_id,
    )
