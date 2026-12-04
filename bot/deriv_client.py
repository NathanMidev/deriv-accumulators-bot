"""Async Deriv Options API WebSocket client (DEMO ONLY).

Features:
- Strict Rule 1 DEMO verification via REST accounts + /ws/demo OTP path check
- Request/response multiplexing with req_id
- Subscription routing (ticks, balance, proposal_open_contract)
- Periodic ping keepalive
- Automatic reconnection with fresh OTP URL
- Clean forget / forget_all shutdown
- Never logs API tokens or secrets
"""
from __future__ import annotations

import asyncio
import json
import logging
from typing import Any, Callable, Optional
from urllib.parse import urlparse

import requests
import websockets

from config import BotConfig


class DerivAPIError(Exception):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message


class DerivDemoClient:
    def __init__(self, cfg: BotConfig, logger: logging.Logger) -> None:
        self.cfg = cfg
        self.logger = logger
        self._ws: Optional[Any] = None
        self._req_id: int = 0
        self._pending: dict[int, asyncio.Future] = {}
        self._sub_callbacks: dict[str, Callable[[dict], Any]] = {}
        self._reader_task: Optional[asyncio.Task] = None
        self._ping_task: Optional[asyncio.Task] = None
        self._connected = asyncio.Event()
        self._closing = False
        self._account_verified = False

    def _rest_headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self.cfg.api_token}",
            "Deriv-App-ID": self.cfg.app_id,
            "Accept": "application/json",
        }

    def verify_account(self) -> dict:
        """Verify target account exists and matches configured mode (demo or real)."""
        url = f"{self.cfg.api_base_url}/trading/v1/options/accounts"
        resp = requests.get(url, headers=self._rest_headers(), timeout=15)
        resp.raise_for_status()
        payload = resp.json()
        accounts = payload.get("data", []) if isinstance(payload, dict) else []

        target_id = self.cfg.target_account_id
        target = None
        for acc in accounts:
            acc_id = str(acc.get("account_id") or acc.get("loginid") or "")
            if acc_id == target_id:
                target = acc
                break

        if not target:
            raise RuntimeError(
                f"ACCOUNT VERIFY ABORT: Target {self.cfg.mode.upper()} account {target_id} not found."
            )

        acc_type = str(target.get("account_type", "")).lower()
        is_virtual = target.get("is_virtual")

        if self.cfg.mode == "demo":
            if acc_type != "demo" and is_virtual != 1:
                raise RuntimeError(
                    f"DEMO GUARDRAIL ABORT: Account {target_id} is NOT demo "
                    f"(account_type={acc_type}, is_virtual={is_virtual})."
                )
        elif self.cfg.mode == "real":
            if acc_type == "demo" or is_virtual == 1:
                raise RuntimeError(
                    f"REAL MODE ABORT: Account {target_id} is virtual/demo, expected REAL."
                )
        else:
            raise RuntimeError(f"Unsupported mode: {self.cfg.mode}")

        self._account_verified = True
        self.logger.info(
            "ACCOUNT VERIFIED [%s]: %s (type=%s, currency=%s, balance=%s)",
            self.cfg.mode.upper(),
            target_id,
            acc_type or self.cfg.mode,
            target.get("currency", "USD"),
            target.get("balance", "N/A"),
        )
        return target

    def verify_demo_account(self) -> dict:
        """Backwards-compatible alias."""
        return self.verify_account()

    def _request_ws_url(self) -> str:
        """Obtain single-use OTP WS URL and validate path matches mode."""
        if not self._account_verified:
            self.verify_account()

        target_id = self.cfg.target_account_id
        url = (
            f"{self.cfg.api_base_url}/trading/v1/options/accounts/"
            f"{target_id}/otp"
        )
        resp = requests.post(url, headers=self._rest_headers(), timeout=15)
        resp.raise_for_status()
        ws_url = str(resp.json()["data"]["url"]).strip()
        parsed_path = urlparse(ws_url).path.lower()

        if self.cfg.mode == "demo" and "/ws/demo" not in parsed_path:
            raise RuntimeError(
                f"DEMO GUARDRAIL ABORT: Non-demo WebSocket path rejected: {parsed_path}"
            )
        if self.cfg.mode == "real" and "/ws/demo" in parsed_path:
            raise RuntimeError(
                f"REAL MODE ABORT: Received demo WebSocket path in real mode: {parsed_path}"
            )
        return ws_url

    async def connect(self) -> None:
        self._closing = False
        ws_url = await asyncio.to_thread(self._request_ws_url)
        self._ws = await websockets.connect(
            ws_url,
            open_timeout=15,
            ping_interval=10,
            ping_timeout=10,
            close_timeout=5,
        )
        self._connected.set()
        self._reader_task = asyncio.create_task(self._reader_loop(), name="ws_reader")
        self._ping_task = asyncio.create_task(self._ping_loop(), name="ws_ping")
        self.logger.info("Connected to Deriv %s WebSocket.", self.cfg.mode.upper())

    async def reconnect(self) -> None:
        self.logger.warning("Reconnecting to Deriv DEMO WebSocket...")
        await self._teardown_socket()
        self._sub_callbacks.clear()
        await self.connect()

    async def _teardown_socket(self) -> None:
        self._connected.clear()
        for task in (self._ping_task, self._reader_task):
            if task and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        self._ping_task = None
        self._reader_task = None

        if self._ws is not None:
            try:
                await self._ws.close()
            except Exception:
                pass
            self._ws = None

        # Fail any pending requests cleanly
        for fut in list(self._pending.values()):
            if not fut.done():
                fut.set_exception(ConnectionError("WebSocket disconnected"))
        self._pending.clear()

    async def _reader_loop(self) -> None:
        assert self._ws is not None
        try:
            async for raw in self._ws:
                try:
                    msg = json.loads(raw)
                except json.JSONDecodeError:
                    self.logger.warning("Ignoring malformed JSON message from WS.")
                    continue

                req_id = msg.get("req_id")
                if req_id is not None and req_id in self._pending:
                    fut = self._pending.pop(req_id)
                    if not fut.done():
                        fut.set_result(msg)

                sub = msg.get("subscription")
                if isinstance(sub, dict) and sub.get("id"):
                    sub_id = str(sub["id"])
                    cb = self._sub_callbacks.get(sub_id)
                    if cb is not None:
                        try:
                            res = cb(msg)
                            if asyncio.iscoroutine(res):
                                asyncio.create_task(res)
                        except Exception as exc:
                            self.logger.error("Subscription callback error (%s): %s", sub_id, exc)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if not self._closing:
                self.logger.warning("WS reader loop ended: %s", exc)
            self._connected.clear()
            for fut in list(self._pending.values()):
                if not fut.done():
                    fut.set_exception(ConnectionError(f"WS closed: {exc}"))
            self._pending.clear()

    async def _ping_loop(self) -> None:
        try:
            while not self._closing:
                await asyncio.sleep(self.cfg.ping_interval_sec)
                if not self.is_connected:
                    continue
                try:
                    await self.request({"ping": 1}, timeout=10.0)
                except Exception as exc:
                    self.logger.warning("Ping failed: %s", exc)
        except asyncio.CancelledError:
            raise

    @property
    def is_connected(self) -> bool:
        return self._connected.is_set() and self._ws is not None

    async def request(self, payload: dict, timeout: Optional[float] = None) -> dict:
        if not self.is_connected or self._ws is None:
            raise ConnectionError("WebSocket not connected")

        self._req_id += 1
        rid = self._req_id
        body = dict(payload)
        body["req_id"] = rid

        loop = asyncio.get_running_loop()
        fut: asyncio.Future = loop.create_future()
        self._pending[rid] = fut

        await self._ws.send(json.dumps(body))
        try:
            resp = await asyncio.wait_for(fut, timeout=timeout or self.cfg.request_timeout_sec)
        except asyncio.TimeoutError:
            self._pending.pop(rid, None)
            raise TimeoutError(f"API timeout for req_id={rid} ({list(payload.keys())})")

        if "error" in resp and resp["error"]:
            err = resp["error"]
            raise DerivAPIError(str(err.get("code", "APIError")), str(err.get("message", err)))
        return resp

    async def subscribe(self, payload: dict, callback: Callable[[dict], Any]) -> tuple[str, dict]:
        body = dict(payload)
        body["subscribe"] = 1
        resp = await self.request(body)
        sub_id = str(resp.get("subscription", {}).get("id", ""))
        if sub_id:
            self._sub_callbacks[sub_id] = callback
        # Deliver initial snapshot to callback immediately
        res = callback(resp)
        if asyncio.iscoroutine(res):
            await res
        return sub_id, resp

    async def forget(self, sub_id: str) -> None:
        if not sub_id:
            return
        self._sub_callbacks.pop(sub_id, None)
        if self.is_connected:
            try:
                await self.request({"forget": sub_id}, timeout=8.0)
            except Exception:
                pass

    async def forget_all(self, streams: list[str]) -> None:
        self._sub_callbacks.clear()
        if self.is_connected:
            try:
                await self.request({"forget_all": streams}, timeout=8.0)
            except Exception as exc:
                self.logger.warning("forget_all warning: %s", exc)

    async def close(self) -> None:
        self._closing = True
        await self.forget_all(["ticks", "balance", "proposal_open_contract", "proposal"])
        await self._teardown_socket()
        self.logger.info("Deriv DEMO WebSocket closed cleanly.")
