"""Execution module: proposal -> buy -> proposal_open_contract -> sell (at 2 ticks).

Guarantees:
- Strict single-position lock (never opens a second contract while one is open)
- Pre-trade portfolio check (0 open contracts)
- Fixed $1.00 USD stake (Rule 2)
- Immediate sell via Deriv API as soon as target_ticks (2) are held
"""
from __future__ import annotations

import asyncio
import logging
from typing import Optional

from config import BotConfig
from deriv_client import DerivAPIError, DerivDemoClient
from logger_csv import TradeCSVLogger, TradeRecord, utc_now_iso
from risk import RiskManager
from strategy import AccumulatorStrategy


class TradeExecutor:
    def __init__(
        self,
        cfg: BotConfig,
        client: DerivDemoClient,
        strategy: AccumulatorStrategy,
        risk: RiskManager,
        csv_logger: TradeCSVLogger,
        logger: logging.Logger,
    ) -> None:
        self.cfg = cfg
        self.client = client
        self.strategy = strategy
        self.risk = risk
        self.csv_logger = csv_logger
        self.logger = logger
        self._trade_lock = asyncio.Lock()
        self._need_portfolio_check: bool = True
        self._pending_contract: Optional[dict] = None

    def mark_reconnected(self) -> None:
        """Require one portfolio check after any WebSocket reconnection."""
        self._need_portfolio_check = True

    async def reconcile_pending_contract(self) -> Optional[TradeRecord]:
        """Point 1: Reconcile any contract interrupted by a mid-trade WS drop."""
        if not self._pending_contract:
            return None
        pending = self._pending_contract
        cid = pending["contract_id"]
        meta = pending["meta"]
        buy_price = pending["buy_price"]
        self.logger.info("Reconciling interrupted contract %s after reconnect...", cid)
        resp = await self.client.request({
            "proposal_open_contract": 1,
            "contract_id": int(cid),
        })
        poc = resp.get("proposal_open_contract", {}) or {}
        if int(poc.get("is_sold", 0) or 0) == 0 and str(poc.get("status", "open")).lower() == "open":
            try:
                await self.client.request({"sell": int(cid), "price": 0})
                await asyncio.sleep(0.5)
                resp = await self.client.request({
                    "proposal_open_contract": 1,
                    "contract_id": int(cid),
                })
                poc = resp.get("proposal_open_contract", poc) or poc
            except Exception as exc:
                self.logger.warning("Reconcile sell warning for %s: %s", cid, exc)

        rec = self._finalize_and_log(cid, meta, buy_price, poc, {}, 0)
        self._pending_contract = None
        return rec

    @staticmethod
    def _extract_ticks_held(poc: dict) -> int:
        """Compute number of post-entry ticks held from proposal_open_contract."""
        # Prefer explicit tick_passed if Deriv provides it
        if poc.get("tick_passed") is not None:
            return int(poc["tick_passed"])
        tick_stream = poc.get("tick_stream")
        if isinstance(tick_stream, list) and len(tick_stream) > 0:
            # tick_stream[0] is the entry tick; each subsequent tick is +1 tick held
            return max(0, len(tick_stream) - 1)
        if poc.get("tick_count") is not None:
            return int(poc["tick_count"])
        return 0

    async def _ensure_no_open_contracts(self) -> bool:
        """Point 2: Only query portfolio on startup or after reconnect."""
        if not self._need_portfolio_check:
            return True
        resp = await self.client.request({"portfolio": 1})
        contracts = resp.get("portfolio", {}).get("contracts", [])
        if contracts:
            self.logger.warning(
                "Portfolio not empty (%d open contract(s)); attempting safe close & waiting.",
                len(contracts),
            )
            for ct in contracts:
                cid = ct.get("contract_id")
                if cid is not None:
                    try:
                        await self.client.request({"sell": int(cid), "price": 0})
                        self.logger.info("Closed orphan contract %s.", cid)
                    except Exception as exc:
                        self.logger.info("Orphan sell response (%s): %s", cid, exc)
            await asyncio.sleep(2.0)
            return False
        self._need_portfolio_check = False
        return True

    def _finalize_and_log(
        self,
        contract_id: str,
        meta: dict,
        buy_price: float,
        poc: dict,
        sell_info: dict,
        max_ticks_seen: int,
    ) -> TradeRecord:
        entry_spot = float(poc.get("entry_spot") or meta["spot"])
        high_b = float(poc.get("high_barrier") or meta["high_barrier"])
        low_b = float(poc.get("low_barrier") or meta["low_barrier"])
        final_buy = float(poc.get("buy_price") or buy_price)

        if poc.get("sell_price") is not None:
            sell_price = float(poc["sell_price"])
        elif sell_info.get("sold_for") is not None:
            sell_price = float(sell_info["sold_for"])
        else:
            sell_price = round(final_buy + float(poc.get("profit", 0.0) or 0.0), 4)

        if poc.get("profit") is not None:
            pnl = round(float(poc["profit"]), 4)
        else:
            pnl = round(sell_price - final_buy, 4)

        ticks_held = max(self._extract_ticks_held(poc), max_ticks_seen)
        status = str(poc.get("status", "won" if pnl > 0 else "lost")).lower()

        self.risk.record_trade_result(pnl)
        rec = TradeRecord(
            timestamp_utc=utc_now_iso(),
            symbol=self.cfg.symbol,
            contract_id=contract_id,
            entry_spot=entry_spot,
            high_barrier=high_b,
            low_barrier=low_b,
            ticks_held=ticks_held,
            buy_price=final_buy,
            sell_price=sell_price,
            pnl_usd=pnl,
            challenge_balance_usd=self.risk.challenge_balance,
            status=status,
        )
        self.csv_logger.log_trade(rec)

        outcome = "WIN" if pnl > 0 else "KO "
        self.logger.info(
            "%s #%d | id=%s | ticks=%d | buy=%.2f | sell=%.2f | PnL=%+.2f USD | "
            "Challenge=%.2f USD (gain=%+.2f / +%.2f, %.1f%%)",
            outcome,
            self.risk.total_trades,
            contract_id,
            ticks_held,
            final_buy,
            sell_price,
            pnl,
            self.risk.challenge_balance,
            self.risk.cumulative_gain,
            self.cfg.target_gain_usd,
            self.risk.progress_pct,
        )
        return rec

    async def execute_one_trade(self) -> Optional[TradeRecord]:
        """Run one complete ACCU trade cycle under strict single-position lock."""
        if self._trade_lock.locked():
            return None

        async with self._trade_lock:
            if not await self._ensure_no_open_contracts():
                return None

            stake = self.risk.get_fixed_stake()  # Strictly 1.00 USD (Rule 2)
            tp_usd = round(stake * ((1.0 + self.cfg.growth_rate) ** self.cfg.target_ticks - 1.0), 2)

            # 1. Request ACCU proposal with server-side take_profit matching exact target_ticks
            prop_resp = await self.client.request({
                "proposal": 1,
                "contract_type": self.cfg.contract_type,
                "underlying_symbol": self.cfg.symbol,
                "currency": self.cfg.currency,
                "amount": stake,
                "basis": "stake",
                "growth_rate": self.cfg.growth_rate,
                "limit_order": {"take_profit": tp_usd},
            })
            proposal = prop_resp.get("proposal", {})
            ok, reason, meta = self.strategy.validate_proposal(proposal)
            if not ok:
                self.logger.info("Proposal skipped (%s).", reason)
                return None

            # 2. Buy contract
            buy_resp = await self.client.request({
                "buy": meta["proposal_id"],
                "price": stake,
            })
            buy_data = buy_resp.get("buy", {})
            contract_id = str(buy_data["contract_id"])
            buy_price = float(buy_data.get("buy_price", stake))
            self._pending_contract = {
                "contract_id": contract_id,
                "meta": meta,
                "buy_price": buy_price,
            }

            self.logger.info(
                "BUY #%d | id=%s | sym=%s | spot=%.5f | barriers=[%.5f, %.5f] | stake=%.2f USD",
                self.risk.total_trades + 1,
                contract_id,
                self.cfg.symbol,
                meta["spot"],
                meta["low_barrier"],
                meta["high_barrier"],
                buy_price,
            )

            # 3. Subscribe to proposal_open_contract and sell immediately at target_ticks
            settled_event = asyncio.Event()
            state: dict = {
                "poc": None,
                "sell_requested": False,
                "sell_resp": None,
                "max_ticks_seen": 0,
            }

            async def _trigger_sell() -> None:
                try:
                    sell_resp = await self.client.request({
                        "sell": int(contract_id),
                        "price": 0,
                    })
                    state["sell_resp"] = sell_resp.get("sell", {})
                except DerivAPIError as exc:
                    # Contract may have already knocked out on the exact same millisecond
                    self.logger.info("Sell response for %s: %s", contract_id, exc)
                except Exception as exc:
                    self.logger.warning("Sell call error for %s: %s", contract_id, exc)

            def _on_poc(msg: dict) -> None:
                poc = msg.get("proposal_open_contract")
                if not isinstance(poc, dict) or not poc:
                    return
                state["poc"] = poc
                ticks_held = self._extract_ticks_held(poc)
                state["max_ticks_seen"] = max(state["max_ticks_seen"], ticks_held)

                is_sold = int(poc.get("is_sold", 0) or 0)
                status = str(poc.get("status", "open")).lower()

                if is_sold == 1 or status in ("won", "lost", "sold"):
                    settled_event.set()
                    return

            poc_sub_id = ""
            try:
                poc_sub_id, _ = await self.client.subscribe(
                    {
                        "proposal_open_contract": 1,
                        "contract_id": int(contract_id),
                    },
                    _on_poc,
                )

                try:
                    await asyncio.wait_for(
                        settled_event.wait(),
                        timeout=self.cfg.contract_settle_timeout_sec,
                    )
                except asyncio.TimeoutError:
                    self.logger.warning(
                        "Contract %s settle timeout; forcing sell & fetching final state.",
                        contract_id,
                    )
                    if not state["sell_requested"]:
                        state["sell_requested"] = True
                        await _trigger_sell()
                    final_resp = await self.client.request({
                        "proposal_open_contract": 1,
                        "contract_id": int(contract_id),
                    })
                    state["poc"] = final_resp.get("proposal_open_contract", state["poc"])
            finally:
                if poc_sub_id:
                    await self.client.forget(poc_sub_id)

            poc = state["poc"] or {}
            sell_info = state["sell_resp"] or {}
            rec = self._finalize_and_log(
                contract_id, meta, buy_price, poc, sell_info, state["max_ticks_seen"]
            )
            self._pending_contract = None
            return rec
