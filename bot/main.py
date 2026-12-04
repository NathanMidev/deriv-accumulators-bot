"""Main entrypoint for the Deriv Accumulators Challenge Bot (DEMO ONLY).

Usage:
  python main.py                # Full challenge run until stop condition
  python main.py --max-trades 1 # Smoke-test 1 single trade in DEMO to verify sell flow
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

# Ensure local bot modules resolve cleanly when invoked from any working directory
BOT_DIR = Path(__file__).resolve().parent
if str(BOT_DIR) not in sys.path:
    sys.path.insert(0, str(BOT_DIR))

from dataclasses import replace

from config import LOGS_DIR, load_config
from deriv_client import DerivAPIError, DerivDemoClient
from executor import TradeExecutor
from logger_csv import TradeCSVLogger, setup_logger
from risk import RiskManager
from strategy import AccumulatorStrategy


async def run_bot(
    mode: str = "demo",
    max_trades: int | None = None,
    reset_csv: bool = True,
    initial_balance: float | None = None,
    target_gain: float | None = None,
    target_ticks: int | None = None,
    growth_rate: float | None = None,
    csv_name: str | None = None,
    summary_name: str | None = None,
) -> dict:
    cfg = load_config()
    overrides: dict = {"mode": mode}
    if initial_balance is not None:
        overrides["initial_challenge_balance"] = float(initial_balance)
    if target_gain is not None:
        overrides["target_gain_usd"] = float(target_gain)
    if target_ticks is not None:
        overrides["target_ticks"] = int(target_ticks)
    if growth_rate is not None:
        overrides["growth_rate"] = float(growth_rate)
    if csv_name:
        overrides["csv_log_path"] = LOGS_DIR / csv_name
    elif mode == "real":
        overrides["csv_log_path"] = LOGS_DIR / "trades_real.csv"
    if summary_name:
        overrides["summary_json_path"] = LOGS_DIR / summary_name
    elif mode == "real":
        overrides["summary_json_path"] = LOGS_DIR / "session_summary_real.json"
    cfg = replace(cfg, **overrides)

    logger = setup_logger(cfg.bot_log_path)
    client = DerivDemoClient(cfg=cfg, logger=logger)

    # Verify target account BEFORE initializing balance or trading
    account_info = client.verify_account()
    live_account_balance = (
        float(account_info["balance"]) if account_info.get("balance") is not None else None
    )

    # In REAL mode, if no explicit initial_balance is passed, track the real account's actual USD balance
    if cfg.mode == "real" and initial_balance is None and live_account_balance is not None:
        cfg = replace(cfg, initial_challenge_balance=live_account_balance)

    csv_logger = TradeCSVLogger(cfg.csv_log_path, reset=reset_csv)
    risk = RiskManager(cfg=cfg)
    risk.demo_account_balance = live_account_balance
    strategy = AccumulatorStrategy(cfg=cfg)
    executor = TradeExecutor(
        cfg=cfg,
        client=client,
        strategy=strategy,
        risk=risk,
        csv_logger=csv_logger,
        logger=logger,
    )

    logger.info("=" * 72)
    logger.info("DERIV ACCUMULATORS BOT — MODE: %s (%s)", cfg.mode.upper(), cfg.target_account_id)
    logger.info(
        "Config: symbol=%s | growth=%.0f%% | stake=%.2f USD (FIXED) | target_ticks=%d",
        cfg.symbol,
        cfg.growth_rate * 100,
        cfg.fixed_stake_usd,
        cfg.target_ticks,
    )
    logger.info(
        "Session: start=%.2f USD | target=%.2f USD (+%.2f) | stop_below=%.2f USD | max_time=3h",
        cfg.initial_challenge_balance,
        cfg.target_balance_usd,
        cfg.target_gain_usd,
        cfg.min_balance_usd,
    )
    logger.info("Credentials loaded from: %s (secrets hidden)", cfg.credential_source)
    logger.info("=" * 72)

    stop_reason = "UNKNOWN"
    started_at_utc = datetime.now(timezone.utc).isoformat()

    async def _subscribe_market_streams() -> None:
        def _on_balance(msg: dict) -> None:
            bal = msg.get("balance")
            if isinstance(bal, dict) and bal.get("balance") is not None:
                risk.demo_account_balance = float(bal["balance"])

        def _on_tick(msg: dict) -> None:
            t = msg.get("tick")
            if isinstance(t, dict) and t.get("quote") is not None:
                strategy.on_tick(float(t["quote"]), int(t.get("epoch", 0)))

        await client.subscribe({"balance": 1}, _on_balance)
        await client.subscribe({"ticks": cfg.symbol}, _on_tick)
        logger.info("Subscribed to balance and live ticks for %s.", cfg.symbol)

    try:
        await client.connect()
        await _subscribe_market_streams()

        while True:
            # Rule 5: Check automatic stop conditions before every trade
            stop_reason_check = risk.check_stop_condition()
            if stop_reason_check:
                stop_reason = stop_reason_check
                break

            if max_trades is not None and risk.total_trades >= max_trades:
                stop_reason = f"SMOKE_TEST_COMPLETE ({max_trades} trade(s))"
                break

            # Auto-reconnect if WS dropped
            if not client.is_connected:
                reconnected = False
                for attempt in range(1, 4):
                    try:
                        await asyncio.sleep(attempt * 2)
                        await client.reconnect()
                        await _subscribe_market_streams()
                        executor.mark_reconnected()
                        await executor.reconcile_pending_contract()
                        # Point 3: In REAL mode, resync internal balance directly from live Deriv balance
                        if cfg.mode == "real" and risk.demo_account_balance is not None:
                            if abs(risk.challenge_balance - risk.demo_account_balance) > 0.005:
                                logger.info(
                                    "Resynced REAL balance after reconnect: %.2f -> %.2f USD",
                                    risk.challenge_balance,
                                    risk.demo_account_balance,
                                )
                                risk.challenge_balance = round(risk.demo_account_balance, 4)
                        reconnected = True
                        risk.reset_api_errors()
                        break
                    except Exception as exc:
                        logger.error("Reconnect attempt %d/3 failed: %s", attempt, exc)
                        risk.record_api_error()
                if not reconnected:
                    stop_reason = "CONNEXION_PERDUE_NON_RECUPEREE"
                    break

            can_enter, reason = strategy.can_request_entry(risk)
            if not can_enter:
                await asyncio.sleep(0.5)
                continue

            try:
                rec = await executor.execute_one_trade()
                if rec is None:
                    await asyncio.sleep(2.0)
                elif risk.total_trades % 5 == 0:
                    logger.info(
                        "--- PROGRESS | Trades=%d (W:%d / KO:%d, WR=%.1f%%) | "
                        "Challenge=%.2f USD (%+.2f / +%.2f USD) | DemoBal=%.2f USD | Elapsed=%.1f min ---",
                        risk.total_trades,
                        risk.wins,
                        risk.losses,
                        risk.win_rate_pct,
                        risk.challenge_balance,
                        risk.cumulative_gain,
                        cfg.target_gain_usd,
                        risk.demo_account_balance or 0.0,
                        risk.elapsed_seconds / 60.0,
                    )
            except (DerivAPIError, TimeoutError, ConnectionError) as exc:
                risk.record_api_error()
                logger.error(
                    "API/Connection error (%d/%d): %s",
                    risk.consecutive_api_errors,
                    cfg.max_consecutive_api_errors,
                    exc,
                )
                await asyncio.sleep(2.0)
            except Exception as exc:
                risk.record_api_error()
                logger.exception("Unexpected error during trade execution: %s", exc)
                await asyncio.sleep(2.0)

    except KeyboardInterrupt:
        stop_reason = "INTERRUPTION_UTILISATEUR"
    finally:
        await client.close()

    ended_at_utc = datetime.now(timezone.utc).isoformat()
    summary = {
        "mode": cfg.mode,
        "started_at_utc": started_at_utc,
        "ended_at_utc": ended_at_utc,
        "elapsed_seconds": round(risk.elapsed_seconds, 2),
        "account_id": cfg.target_account_id,
        "symbol": cfg.symbol,
        "growth_rate": cfg.growth_rate,
        "fixed_stake_usd": cfg.fixed_stake_usd,
        "target_ticks": cfg.target_ticks,
        "initial_challenge_balance_usd": cfg.initial_challenge_balance,
        "final_challenge_balance_usd": risk.challenge_balance,
        "cumulative_gain_usd": risk.cumulative_gain,
        "peak_balance_usd": risk.peak_balance,
        "min_balance_usd": risk.min_balance,
        "total_trades": risk.total_trades,
        "wins": risk.wins,
        "losses": risk.losses,
        "win_rate_pct": round(risk.win_rate_pct, 2),
        "final_demo_balance_usd": risk.demo_account_balance,
        "stop_reason": stop_reason,
        "csv_log_path": str(cfg.csv_log_path),
    }

    cfg.summary_json_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    logger.info("=" * 72)
    logger.info("SESSION TERMINEE — %s", stop_reason)
    logger.info(
        "Bilan: %d trades (%d W / %d KO, WR=%.2f%%) | Solde challenge: %.2f USD (%+.2f USD) | Peak=%.2f USD",
        risk.total_trades,
        risk.wins,
        risk.losses,
        risk.win_rate_pct,
        risk.challenge_balance,
        risk.cumulative_gain,
        risk.peak_balance,
    )
    logger.info("CSV log: %s", cfg.csv_log_path)
    logger.info("=" * 72)
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Deriv Accumulators Bot (demo default / real opt-in)")
    parser.add_argument("--mode", choices=["demo", "real"], default="demo", help="Account mode (default: demo)")
    parser.add_argument("--max-trades", type=int, default=None, help="Optional trade cap for smoke test")
    parser.add_argument("--append-csv", action="store_true", help="Append to existing CSV instead of resetting")
    parser.add_argument("--initial-balance", type=float, default=None, help="Starting balance USD (real mode auto-reads account balance)")
    parser.add_argument("--target-gain", type=float, default=None, help="Target net gain USD (default: 3.00)")
    parser.add_argument("--target-ticks", type=int, default=None, help="Target ticks per trade (default: 2)")
    parser.add_argument("--growth-rate", type=float, default=None, help="Accumulator growth rate (e.g. 0.02 or 0.04)")
    parser.add_argument("--csv-name", type=str, default=None, help="CSV filename under logs/")
    parser.add_argument("--summary-name", type=str, default=None, help="Summary JSON filename under logs/")
    args = parser.parse_args()
    asyncio.run(
        run_bot(
            mode=args.mode,
            max_trades=args.max_trades,
            reset_csv=not args.append_csv,
            initial_balance=args.initial_balance,
            target_gain=args.target_gain,
            target_ticks=args.target_ticks,
            growth_rate=args.growth_rate,
            csv_name=args.csv_name,
            summary_name=args.summary_name,
        )
    )


if __name__ == "__main__":
    main()
