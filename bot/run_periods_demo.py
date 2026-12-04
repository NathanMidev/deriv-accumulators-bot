"""Multi-period ('tranches') DEMO runner for Deriv Accumulators (2%, 2 ticks, $1 fixed).

Rules:
- DEMO ONLY (DEMO_ACCOUNT, /ws/demo)
- Starting global capital: 4.00 USD
- Each period starts with min(4.00 USD, global_capital) and targets +2.00 USD net gain.
- Before starting EVERY period (Period #1 and after every win/loss of a period),
  the bot waits for the entry signal on live 1HZ10V ticks:
    1) A virtual knock-out tick (|tick[t] - tick[t-1]| >= 0.00405% of spot, ~0.393 pt)
    2) Followed by 2 calm ticks (|delta| < 50% of barrier width)
- On period WIN (+2.00 USD reached): profit is locked into the global vault, then wait for next signal.
- On period LOSS (period_balance < 1.00 USD): remaining cents return to global capital;
  if global_capital >= 1.00 USD, wait for next signal and start a new period.
- Challenge stops automatically when global_capital < 1.00 USD, 3 consecutive API errors, or 3h max.
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import json
import sys
import time
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path

BOT_DIR = Path(__file__).resolve().parent
if str(BOT_DIR) not in sys.path:
    sys.path.insert(0, str(BOT_DIR))

from config import LOGS_DIR, load_config
from deriv_client import DerivAPIError, DerivDemoClient
from logger_csv import setup_logger, utc_now_iso
from strategy import AccumulatorStrategy

PERIOD_BASE_CAPITAL = 4.00
PERIOD_TARGET_GAIN = 2.00
FIXED_STAKE = 1.00
BARRIER_PCT_2PCT_1HZ10V = 0.0000405  # 0.00405% (~0.393 pt at 9700)
CALM_RATIO = 0.50
CALM_TICKS_REQUIRED = 2
SIGNAL_MAX_WAIT_SEC = 180.0  # Safety cap so bot never stalls forever if ticks are ultra-flat


async def wait_for_period_entry_signal(strategy: AccumulatorStrategy, logger, period_num: int) -> str:
    """Point 4: No artificial RNG signal wait; just ensure live tick stream is active (+2s pause between periods)."""
    if period_num > 1:
        await asyncio.sleep(2.0)
    waited = 0.0
    while not strategy.ticks and waited < 10.0:
        await asyncio.sleep(0.25)
        waited += 0.25
    logger.info("[PERIODE #%d] Demarrage direct (flux live actif, sans filtre RNG artificiel).", period_num)
    return "immediate_live_stream"


async def execute_single_accu_trade(
    cfg,
    client: DerivDemoClient,
    strategy: AccumulatorStrategy,
    logger,
    conn_state: dict,
) -> dict | None:
    """Execute one 2% 2-tick $1 fixed ACCU trade with server-side take_profit=0.04."""
    # Point 2: Only check portfolio at startup or right after reconnect
    if conn_state.get("need_portfolio_check", True):
        port = await client.request({"portfolio": 1})
        contracts = port.get("portfolio", {}).get("contracts", [])
        if contracts:
            for ct in contracts:
                cid = ct.get("contract_id")
                if cid is not None:
                    try:
                        await client.request({"sell": int(cid), "price": 0})
                    except Exception:
                        pass
            await asyncio.sleep(2.0)
            return None
        conn_state["need_portfolio_check"] = False

    tp_usd = round(FIXED_STAKE * ((1.0 + cfg.growth_rate) ** cfg.target_ticks - 1.0), 2)
    prop_resp = await client.request({
        "proposal": 1,
        "contract_type": "ACCU",
        "underlying_symbol": cfg.symbol,
        "currency": "USD",
        "amount": FIXED_STAKE,
        "basis": "stake",
        "growth_rate": cfg.growth_rate,
        "limit_order": {"take_profit": tp_usd},
    })
    proposal = prop_resp.get("proposal", {})
    ok, reason, meta = strategy.validate_proposal(proposal)
    if not ok:
        logger.info("Proposal skipped (%s).", reason)
        await asyncio.sleep(1.0)
        return None

    buy_resp = await client.request({"buy": meta["proposal_id"], "price": FIXED_STAKE})
    buy_data = buy_resp.get("buy", {})
    contract_id = str(buy_data["contract_id"])
    buy_price = float(buy_data.get("buy_price", FIXED_STAKE))
    conn_state["pending_contract"] = {"contract_id": contract_id, "meta": meta, "buy_price": buy_price}
    logger.info(
        "BUY  | id=%s | sym=%s | spot=%.5f | barriers=[%.5f, %.5f] | stake=%.2f USD | TP=+%.2f",
        contract_id,
        cfg.symbol,
        meta["spot"],
        meta["low_barrier"],
        meta["high_barrier"],
        buy_price,
        tp_usd,
    )

    settled_event = asyncio.Event()
    state: dict = {"poc": None, "sell_requested": False, "sell_resp": None, "max_ticks": 0}

    async def _trigger_sell() -> None:
        try:
            s = await client.request({"sell": int(contract_id), "price": 0})
            state["sell_resp"] = s.get("sell", {})
        except Exception:
            pass

    def _on_poc(msg: dict) -> None:
        poc = msg.get("proposal_open_contract")
        if not isinstance(poc, dict) or not poc:
            return
        state["poc"] = poc
        ts = poc.get("tick_stream")
        ticks_held = int(poc["tick_passed"]) if poc.get("tick_passed") is not None else (
            max(0, len(ts) - 1) if isinstance(ts, list) and len(ts) > 0 else int(poc.get("tick_count") or 0)
        )
        state["max_ticks"] = max(state["max_ticks"], ticks_held)
        is_sold = int(poc.get("is_sold", 0) or 0)
        status = str(poc.get("status", "open")).lower()
        if is_sold == 1 or status in ("won", "lost", "sold"):
            settled_event.set()
            return

    poc_sub_id = ""
    try:
        poc_sub_id, _ = await client.subscribe(
            {"proposal_open_contract": 1, "contract_id": int(contract_id)},
            _on_poc,
        )
        try:
            await asyncio.wait_for(settled_event.wait(), timeout=cfg.contract_settle_timeout_sec)
        except asyncio.TimeoutError:
            if not state["sell_requested"]:
                state["sell_requested"] = True
                await _trigger_sell()
            final = await client.request({"proposal_open_contract": 1, "contract_id": int(contract_id)})
            state["poc"] = final.get("proposal_open_contract", state["poc"])
    finally:
        if poc_sub_id:
            await client.forget(poc_sub_id)

    poc = state["poc"] or {}
    sell_info = state["sell_resp"] or {}
    final_buy = float(poc.get("buy_price") or buy_price)
    if poc.get("sell_price") is not None:
        sell_price = float(poc["sell_price"])
    elif sell_info.get("sold_for") is not None:
        sell_price = float(sell_info["sold_for"])
    else:
        sell_price = round(final_buy + float(poc.get("profit", 0.0) or 0.0), 4)
    pnl = round(float(poc["profit"]), 4) if poc.get("profit") is not None else round(sell_price - final_buy, 4)

    conn_state["pending_contract"] = None
    return {
        "timestamp_utc": utc_now_iso(),
        "contract_id": contract_id,
        "entry_spot": float(poc.get("entry_spot") or meta["spot"]),
        "high_barrier": float(poc.get("high_barrier") or meta["high_barrier"]),
        "low_barrier": float(poc.get("low_barrier") or meta["low_barrier"]),
        "ticks_held": max(state["max_ticks"], int(poc.get("tick_count") or 0)),
        "buy_price": final_buy,
        "sell_price": sell_price,
        "pnl_usd": pnl,
        "status": str(poc.get("status", "won" if pnl > 0 else "lost")).lower(),
    }


async def reconcile_pending_trade(client: DerivDemoClient, conn_state: dict, logger) -> dict | None:
    """Point 1: Fetch final settled state of a contract interrupted by WS disconnect."""
    pending = conn_state.get("pending_contract")
    if not pending:
        return None
    cid = pending["contract_id"]
    meta = pending["meta"]
    buy_price = pending["buy_price"]
    logger.info("Reconciling interrupted contract %s after reconnect...", cid)
    resp = await client.request({"proposal_open_contract": 1, "contract_id": int(cid)})
    poc = resp.get("proposal_open_contract", {}) or {}
    if int(poc.get("is_sold", 0) or 0) == 0 and str(poc.get("status", "open")).lower() == "open":
        try:
            await client.request({"sell": int(cid), "price": 0})
            await asyncio.sleep(0.5)
            resp = await client.request({"proposal_open_contract": 1, "contract_id": int(cid)})
            poc = resp.get("proposal_open_contract", poc) or poc
        except Exception as exc:
            logger.warning("Reconcile sell warning (%s): %s", cid, exc)
    final_buy = float(poc.get("buy_price") or buy_price)
    sell_price = float(poc.get("sell_price")) if poc.get("sell_price") is not None else round(final_buy + float(poc.get("profit", 0.0) or 0.0), 4)
    pnl = round(float(poc["profit"]), 4) if poc.get("profit") is not None else round(sell_price - final_buy, 4)
    conn_state["pending_contract"] = None
    return {
        "timestamp_utc": utc_now_iso(),
        "contract_id": cid,
        "entry_spot": float(poc.get("entry_spot") or meta["spot"]),
        "high_barrier": float(poc.get("high_barrier") or meta["high_barrier"]),
        "low_barrier": float(poc.get("low_barrier") or meta["low_barrier"]),
        "ticks_held": int(poc.get("tick_count") or 0),
        "buy_price": final_buy,
        "sell_price": sell_price,
        "pnl_usd": pnl,
        "status": str(poc.get("status", "won" if pnl > 0 else "lost")).lower(),
    }


async def main(
    base_capital: float = PERIOD_BASE_CAPITAL,
    target_gain: float = PERIOD_TARGET_GAIN,
    max_periods: int | None = None,
    win_cooldown: float = 2.0,
    ko_cooldown: float = 5.0,
    tag_name: str = "periods_2pct",
) -> None:
    cfg = load_config()
    cfg = replace(
        cfg,
        mode="demo",
        symbol="1HZ10V",
        growth_rate=0.02,
        target_ticks=2,
        cooldown_after_win_sec=win_cooldown,
        cooldown_after_ko_sec=ko_cooldown,
        csv_log_path=LOGS_DIR / f"trades_demo_{tag_name}.csv",
        summary_json_path=LOGS_DIR / f"session_summary_demo_{tag_name}.json",
        bot_log_path=LOGS_DIR / f"bot_{tag_name}.log",
    )

    logger = setup_logger(cfg.bot_log_path)
    client = DerivDemoClient(cfg=cfg, logger=logger)
    strategy = AccumulatorStrategy(cfg=cfg)

    acc = client.verify_demo_account()
    demo_balance = float(acc.get("balance", 0.0))

    # Init CSV
    with cfg.csv_log_path.open("w", newline="", encoding="utf-8") as f:
        csv.writer(f).writerow([
            "timestamp_utc", "period_id", "trade_in_period", "global_trade_num",
            "symbol", "contract_id", "entry_spot", "high_barrier", "low_barrier",
            "ticks_held", "buy_price", "sell_price", "pnl_usd",
            "period_balance_usd", "vault_usd", "global_balance_usd", "status",
        ])

    global_capital = base_capital
    peak_global_capital = global_capital
    period_num = 0
    periods_won = 0
    periods_lost = 0
    period_history = []
    total_trades = 0
    total_wins = 0
    total_kos = 0
    consecutive_errors = 0
    start_mono = time.monotonic()
    started_at_utc = datetime.now(timezone.utc).isoformat()
    stop_reason = "UNKNOWN"

    logger.info("=" * 74)
    logger.info("DERIV ACCUMULATORS — TEST DEMO PAR TRANCHES (DEMO)")
    logger.info("Config: 1HZ10V | 2%% | 2 ticks (+0.04 / -1.00) | mise fixe 1.00 USD")
    logger.info("Capital global depart: %.2f USD | Tranche: %.2f USD | Objectif/tranche: +%.2f USD | Max periodes: %s",
                global_capital, base_capital, target_gain, max_periods or "illimite")
    logger.info("=" * 74)

    async def _subscribe_streams() -> None:
        nonlocal demo_balance
        def _on_bal(msg: dict) -> None:
            nonlocal demo_balance
            b = msg.get("balance")
            if isinstance(b, dict) and b.get("balance") is not None:
                demo_balance = float(b["balance"])

        def _on_tick(msg: dict) -> None:
            t = msg.get("tick")
            if isinstance(t, dict) and t.get("quote") is not None:
                strategy.on_tick(float(t["quote"]), int(t.get("epoch", 0)))

        await client.subscribe({"balance": 1}, _on_bal)
        await client.subscribe({"ticks": cfg.symbol}, _on_tick)

    try:
        conn_state: dict = {"need_portfolio_check": True, "pending_contract": None}
        await client.connect()
        await _subscribe_streams()

        while True:
            # Check global stop conditions
            if global_capital < FIXED_STAKE - 1e-9:
                stop_reason = f"CAPITAL_GLOBAL_INSUFFISANT ({global_capital:.2f} USD < 1.00 USD)"
                break
            if consecutive_errors >= cfg.max_consecutive_api_errors:
                stop_reason = f"ERREUR_API_REPETEE ({consecutive_errors})"
                break
            if time.monotonic() - start_mono >= cfg.max_session_seconds:
                stop_reason = "DUREE_MAXIMALE_3H_ATTEINTE"
                break

            if max_periods is not None and period_num >= max_periods:
                stop_reason = f"PERIODE_TERMINEE_ATTENTE_FEU_VERT ({period_num}/{max_periods})"
                break

            period_num += 1
            # Wait for the right entry moment BEFORE starting this period
            signal_info = await wait_for_period_entry_signal(strategy, logger, period_num)

            # Allocate up to base_capital for this period; keep the rest safely in the vault
            period_start = round(min(base_capital, global_capital), 4)
            vault = round(global_capital - period_start, 4)
            period_balance = period_start
            period_target = round(period_start + target_gain, 4)
            trade_in_period = 0
            p_wins = 0
            p_kos = 0

            logger.info(
                "=== DEBUT PERIODE #%d | Capital tranche=%.2f USD | Cible=%.2f USD (+%.2f) | Coffre=%.2f USD | Global=%.2f USD ===",
                period_num, period_balance, period_target, target_gain, vault, global_capital,
            )

            period_outcome = "INTERRUPTED"
            while True:
                if time.monotonic() - start_mono >= cfg.max_session_seconds:
                    stop_reason = "DUREE_MAXIMALE_3H_ATTEINTE"
                    period_outcome = "TIMEOUT_3H"
                    break
                if consecutive_errors >= cfg.max_consecutive_api_errors:
                    stop_reason = f"ERREUR_API_REPETEE ({consecutive_errors})"
                    period_outcome = "API_ERROR"
                    break

                # Reconnect if needed
                reconciled_res = None
                if not client.is_connected:
                    ok_rec = False
                    for att in range(1, 4):
                        try:
                            await asyncio.sleep(att * 2)
                            await client.reconnect()
                            await _subscribe_streams()
                            conn_state["need_portfolio_check"] = True
                            reconciled_res = await reconcile_pending_trade(client, conn_state, logger)
                            ok_rec = True
                            consecutive_errors = 0
                            break
                        except Exception as exc:
                            logger.error("Reconnect %d/3 failed: %s", att, exc)
                            consecutive_errors += 1
                    if not ok_rec:
                        stop_reason = "CONNEXION_PERDUE"
                        period_outcome = "DISCONNECTED"
                        break

                try:
                    res = reconciled_res if reconciled_res is not None else await execute_single_accu_trade(cfg, client, strategy, logger, conn_state)
                    if res is None:
                        continue
                    consecutive_errors = 0
                    total_trades += 1
                    trade_in_period += 1
                    pnl = res["pnl_usd"]
                    period_balance = round(period_balance + pnl, 4)
                    global_capital = round(vault + period_balance, 4)
                    peak_global_capital = max(peak_global_capital, global_capital)

                    if pnl > 0:
                        total_wins += 1
                        p_wins += 1
                    else:
                        total_kos += 1
                        p_kos += 1

                    with cfg.csv_log_path.open("a", newline="", encoding="utf-8") as f:
                        csv.writer(f).writerow([
                            res["timestamp_utc"], period_num, trade_in_period, total_trades,
                            cfg.symbol, res["contract_id"], f"{res['entry_spot']:.5f}",
                            f"{res['high_barrier']:.5f}", f"{res['low_barrier']:.5f}",
                            res["ticks_held"], f"{res['buy_price']:.4f}", f"{res['sell_price']:.4f}",
                            f"{pnl:+.4f}", f"{period_balance:.4f}", f"{vault:.4f}",
                            f"{global_capital:.4f}", res["status"],
                        ])
                        f.flush()

                    tag = "WIN" if pnl > 0 else "KO "
                    logger.info(
                        "[P#%d T#%d | Global#%d] %s | id=%s | buy=%.2f | sell=%.2f | PnL=%+.2f | Tranche=%.2f/%.2f | Coffre=%.2f | Global=%.2f USD (Peak=%.2f)",
                        period_num, trade_in_period, total_trades, tag, res["contract_id"],
                        res["buy_price"], res["sell_price"], pnl,
                        period_balance, period_target, vault, global_capital, peak_global_capital,
                    )

                    # Check period exit conditions
                    if period_balance >= period_target - 1e-9:
                        periods_won += 1
                        period_outcome = "WIN"
                        logger.info(
                            "*** PERIODE #%d REUSSIE (+%.2f USD) | Trades=%d (%dW/%dKO) | Nouveau Global=%.2f USD (Coffre=%.2f) ***",
                            period_num, period_balance - period_start, trade_in_period, p_wins, p_kos,
                            global_capital, round(global_capital - min(PERIOD_BASE_CAPITAL, global_capital), 2),
                        )
                        break

                    if period_balance < FIXED_STAKE - 1e-9:
                        periods_lost += 1
                        period_outcome = "LOSS"
                        logger.info(
                            "xxx PERIODE #%d PERDUE (Tranche=%.2f < 1.00) | Trades=%d (%dW/%dKO) | Nouveau Global=%.2f USD xxx",
                            period_num, period_balance, trade_in_period, p_wins, p_kos, global_capital,
                        )
                        break

                    await asyncio.sleep(cfg.cooldown_after_ko_sec if pnl < 0 else cfg.cooldown_after_win_sec)

                except (DerivAPIError, TimeoutError, ConnectionError) as exc:
                    consecutive_errors += 1
                    logger.error("API error (%d/3): %s", consecutive_errors, exc)
                    await asyncio.sleep(2.0)

            period_history.append({
                "period_id": period_num,
                "signal": signal_info,
                "start_usd": period_start,
                "end_usd": period_balance,
                "pnl_usd": round(period_balance - period_start, 4),
                "trades": trade_in_period,
                "wins": p_wins,
                "kos": p_kos,
                "outcome": period_outcome,
                "global_after_usd": global_capital,
            })

            if period_outcome in ("TIMEOUT_3H", "API_ERROR", "DISCONNECTED"):
                break

    finally:
        await client.close()

    summary = {
        "started_at_utc": started_at_utc,
        "ended_at_utc": datetime.now(timezone.utc).isoformat(),
        "elapsed_seconds": round(time.monotonic() - start_mono, 2),
        "account_id": cfg.allowed_demo_account_id,
        "symbol": cfg.symbol,
        "growth_rate": cfg.growth_rate,
        "target_ticks": cfg.target_ticks,
        "fixed_stake_usd": FIXED_STAKE,
        "initial_global_capital_usd": PERIOD_BASE_CAPITAL,
        "final_global_capital_usd": global_capital,
        "peak_global_capital_usd": peak_global_capital,
        "periods_total": len(period_history),
        "periods_won": periods_won,
        "periods_lost": periods_lost,
        "total_trades": total_trades,
        "total_wins": total_wins,
        "total_kos": total_kos,
        "win_rate_pct": round(total_wins / total_trades * 100, 2) if total_trades else 0.0,
        "final_demo_balance_usd": demo_balance,
        "stop_reason": stop_reason,
        "periods": period_history,
    }
    cfg.summary_json_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    logger.info("=" * 74)
    logger.info("DEFI PAR TRANCHES TERMINE — %s", stop_reason)
    logger.info(
        "Periodes: %d (%d gagnees / %d perdues) | Trades: %d (%dW/%dKO, WR=%.2f%%) | Global: %.2f USD (Peak=%.2f USD)",
        len(period_history), periods_won, periods_lost, total_trades, total_wins, total_kos,
        summary["win_rate_pct"], global_capital, peak_global_capital,
    )
    logger.info("=" * 74)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Multi-period DEMO runner")
    parser.add_argument("--base-capital", type=float, default=4.00)
    parser.add_argument("--target-gain", type=float, default=2.00)
    parser.add_argument("--max-periods", type=int, default=None)
    parser.add_argument("--win-cooldown", type=float, default=0.8)
    parser.add_argument("--ko-cooldown", type=float, default=1.2)
    parser.add_argument("--tag", type=str, default="periods_2pct")
    args = parser.parse_args()
    asyncio.run(
        main(
            base_capital=args.base_capital,
            target_gain=args.target_gain,
            max_periods=args.max_periods,
            win_cooldown=args.win_cooldown,
            ko_cooldown=args.ko_cooldown,
            tag_name=args.tag,
        )
    )
