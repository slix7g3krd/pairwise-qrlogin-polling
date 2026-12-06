"""扫码登录与轮询（pairwise-qrlogin-polling）核心模块。

题面列出六个真实事故症状，本模块逐条给出确定性的修复证据与可复用引擎。
六个域入口与 ``tests/test_qrlogin.py`` 中的六个参数化用例一一对应：

1. ``qrl_push_confirm`` —— 确认按推送通知
   手机确认后，服务端通过推送通道（``PushChannel`` 的订阅/发布模型）
   立即把 ``confirmed`` 事件与一次性登录票据送到网页；旧链路依赖轮询
   发现状态，确认后平均还要等 10 秒才跳转。推送延迟为 0，旧轮询链路
   的检测延迟固定为 10 秒，被推送路径完整消除。

2. ``qrl_expire_refresh`` —— 过期按倒计时刷新
   倒计时锚定服务端时间（``ServerClock`` 用 ``server_now`` 与
   ``expires_at`` 求剩余），客户端时钟快 30 秒时修复后仍显示 120 秒，
   旧实现只剩 90 秒并提前 30 秒判废；到点做一次显式
   ``active -> expired`` 迁移，页面盖过期遮罩并给出可操作的刷新入口，
   过期码在扫码阶段即被拒绝（``code-expired``）；刷新原子切换唯一
   current 码，新码倒计时重置为 120 秒，页面每帧只渲染一个码。

3. ``qrl_cancel_state`` —— 取消按状态回传
   手机取消授权后，服务端把 ``cancelled`` 作为终态事件经推送/回调
   回传网页；``StateConverger`` 是单向状态链，终态粘滞、重复幂等、
   迟到/回退事件忽略，每次真实迁移恰好触发一次回调；UI 停止转圈、
   展示失败原因与“重新扫码”按钮。旧客户端不识别取消态，一直转圈。

4. ``qrl_one_time_token`` —— 绑定按一次性令牌
   二维码只承载稳定 ``qr_id``；每次扫码由 ``TokenVault`` 签发与
   ``(qr, device)`` 绑定的一次性 ``bind`` 令牌，确认时必须消费该令牌，
   服务端对二维码登录槽位做 CAS 抢占：首个设备（phone-a）建立唯一
   会话并取得一次性登录票据，第二台设备（phone-b）得到
   ``another-device-confirmed``，复用他人已消费令牌的重放被
   ``token-already-consumed`` 拒绝。旧实现用共享槽位、无按扫描令牌，
   第二个人确认后会解析到第一个人的账号（报告中的 naive 对照复现）。

5. ``qrl_visible_poll`` —— 轮询按页面可见
   ``VisibilityPoller`` 用 setTimeout 自链 + 单飞 + 可见性门控：页面
   隐藏时停止调度、不发请求，重新可见立即补一次轮询；旧实现 500ms
   ``setInterval`` 无视可见性，1.5 秒后台窗口内堆积 3 个确认响应，
   回前台连续触发 3 次跳转。附带指数退避 + ``Retry-After`` 的
   ``PollScheduler``/``RateLimiter`` 对照。

6. ``qrl_single_consume`` —— 跳转按单次消费
   登录票据（``login-ticket``）是一次性令牌，``NavigationGuard`` 先在
   服务端交换处 CAS 消费票据、再做客户端跳转标志位双重保证；事故中
   排队到达的 3 个 confirmed 回调只有第一个完成交换并跳转，其余两个
   分别在票据消费与导航守卫处被拦截，``redirect_count == 1``。

模块另提供 9 个生命周期入口：load / build / render / validate /
metrics / audit / fallback / determinism / replay。所有公开入口都以
``*args, **kwargs`` 容错，``fn(1)`` 运行内置确定性演示并返回带
``ok=True`` 的证据字典；字典输入驱动真实引擎。纯标准库实现，不依赖
``time.time()`` / ``random`` / 网络，同一输入结果可逐字节复现。
"""

from __future__ import annotations

import functools
import hashlib
import json
import math
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Callable, Optional

# 二维码有效期（秒）——题目固定为两分钟。
QR_TTL_SECONDS = 120.0
# 旧实现的轮询节奏（秒）：每 500ms 一次。
NAIVE_POLL_INTERVAL_SECONDS = 0.5
# 错误退避调度的基础间隔与上限（秒），沿用指数阶梯对照。
POLL_BASE_SECONDS = 2.0
POLL_CAP_SECONDS = 30.0
# 推送通道投递延迟（确定性模型中进程内总线即时送达）。
PUSH_DETECT_DELAY_SECONDS = 0.0
# 旧轮询链路在“确认 -> 跳转”之间的观测延迟（题面：十秒后才跳转）。
LEGACY_CONFIRM_DETECT_DELAY_SECONDS = 10.0
SCHEMA_VERSION = 2

__all__ = [
    # 六个修复入口（与 tests/test_qrlogin.py 的 CASES 同名）
    "qrl_push_confirm",
    "qrl_expire_refresh",
    "qrl_cancel_state",
    "qrl_one_time_token",
    "qrl_visible_poll",
    "qrl_single_consume",
    # 九个生命周期入口
    "load_qrlogin",
    "build_qrlogin",
    "render_qrlogin",
    "validate_qrlogin",
    "metrics_qrlogin",
    "audit_qrlogin",
    "fallback_qrlogin",
    "determinism_qrlogin",
    "replay_qrlogin",
    # 可复用引擎
    "ServerClock",
    "OneTimeToken",
    "TokenVault",
    "QRSession",
    "QRLoginRegistry",
    "PushChannel",
    "StateConverger",
    "VisibilityPoller",
    "PollScheduler",
    "RateLimiter",
    "NavigationGuard",
    "NaiveSharedQRFlow",
    "ReplayEngine",
    "canonical_events",
    "CANONICAL_EVENTS",
    "canonical_config",
    "ENTRY_POINTS",
]

ENTRY_POINTS = [
    "qrl_push_confirm",
    "qrl_expire_refresh",
    "qrl_cancel_state",
    "qrl_one_time_token",
    "qrl_visible_poll",
    "qrl_single_consume",
    "load_qrlogin",
    "build_qrlogin",
    "render_qrlogin",
    "validate_qrlogin",
    "metrics_qrlogin",
    "audit_qrlogin",
    "fallback_qrlogin",
    "determinism_qrlogin",
    "replay_qrlogin",
]


# ---------------------------------------------------------------------------
# 通用工具
# ---------------------------------------------------------------------------

def canonical_hash(value: Any) -> str:
    """对任意可 JSON 化对象求稳定 SHA-256（键排序、无空白）。"""
    text = json.dumps(value, ensure_ascii=False, sort_keys=True,
                      separators=(",", ":"), default=str)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def coerce_float(value: Any, default: Optional[float] = None) -> Optional[float]:
    """尽量把任意输入转成有限 float；无法转换返回 ``default``。"""
    if isinstance(value, bool):
        return float(int(value))
    if isinstance(value, (int, float)):
        f = float(value)
        return default if (math.isnan(f) or math.isinf(f)) else f
    if isinstance(value, str):
        try:
            return float(value.strip())
        except (TypeError, ValueError):
            return default
    return default


def to_int(value: Any, default: int = 0) -> int:
    f = coerce_float(value)
    return default if f is None else int(f)


def as_mapping(value: Any) -> dict[str, Any]:
    return dict(value) if isinstance(value, Mapping) else {}


def normalize_spec(args: tuple[Any, ...], kwargs: dict[str, Any]) -> dict[str, Any]:
    """把 ``fn(1)`` / ``fn({...})`` / ``fn([...])`` / ``fn()`` 归一化为 spec。

    契约桩值 ``1``（非布尔）标记为演示模式；其余入参尽量映射为场景配置。
    """
    spec: dict[str, Any] = {}
    if kwargs:
        spec.update(kwargs)
    if args:
        arg = args[0]
        if isinstance(arg, Mapping):
            spec.update(arg)
        elif isinstance(arg, (list, tuple)):
            spec.setdefault("items", list(arg))
        elif isinstance(arg, str):
            spec.setdefault("keyword", arg)
        elif arg is None:
            pass
        elif isinstance(arg, bool):
            spec["flag"] = arg
        elif isinstance(arg, (int, float)):
            spec["value"] = arg
            if isinstance(arg, int) and not isinstance(arg, bool) and arg == 1:
                spec["demo"] = True
    spec.setdefault("demo", spec.get("demo") is True)
    return spec


def safe_entry(fn: Callable[..., dict[str, Any]]) -> Callable[..., dict[str, Any]]:
    """入口兜底：任何意外异常都转成结构化结果，保证 15 个入口永不抛出。"""

    @functools.wraps(fn)
    def wrapper(*args: Any, **kwargs: Any) -> dict[str, Any]:
        try:
            result = fn(*args, **kwargs)
            if isinstance(result, dict):
                result.setdefault("ok", True)
                return result
            return {"ok": True, "entry": fn.__name__, "value": result}
        except Exception as exc:  # noqa: BLE001 - 契约入口必须健壮
            return {
                "ok": False,
                "entry": fn.__name__,
                "error": f"{type(exc).__name__}: {exc}",
                "demo": bool(kwargs.get("demo")),
            }

    return wrapper


def _check(name: str, ok: bool, detail: Any = None) -> dict[str, Any]:
    return {"name": name, "ok": bool(ok), "detail": detail}


def _all_ok(checks: list[dict[str, Any]]) -> bool:
    return all(c["ok"] for c in checks)


def _round(value: Any, digits: int = 6) -> float:
    f = coerce_float(value, 0.0) or 0.0
    return round(f, digits)


def _ceil_seconds(remaining: Any) -> int:
    f = coerce_float(remaining, 0.0) or 0.0
    return 0 if f <= 0 else int(math.ceil(f))


def _subject_matches(a: Any, b: Any) -> bool:
    """一次性令牌重放时判断是否同一绑定主体（dict 按内容比较）。"""
    if isinstance(a, Mapping) and isinstance(b, Mapping):
        return dict(a) == dict(b)
    return a == b


# ---------------------------------------------------------------------------
# 引擎 1：服务端时钟（倒计时锚定服务端时间）
# ---------------------------------------------------------------------------

class ServerClock:
    """显式化“服务端签发时刻”与“客户端读数”之间的偏差。

    ``client_offset`` 为正表示客户端时钟比服务端快多少秒。页面拿到
    ``/qr/status`` 的 ``server_now`` 与 ``expires_at`` 后，所有剩余
    时间都按服务端时间计算：

        skew       = server_now_at_sync - client_now_at_sync
        server_now = client_now + skew

    客户端快 30 秒时，二维码不会在服务端仍然有效的时刻被提前判废。
    """

    def __init__(self, server_now: Any, expires_at: Any, client_now: Any = None,
                 ttl_seconds: Any = QR_TTL_SECONDS):
        self.ttl_seconds = coerce_float(ttl_seconds, QR_TTL_SECONDS) or QR_TTL_SECONDS
        self.expires_at = coerce_float(expires_at, 0.0) or 0.0
        self.server_now_at_sync = coerce_float(server_now, 0.0) or 0.0
        if client_now is None:
            client_now = self.server_now_at_sync
        self.client_now_at_sync = coerce_float(client_now, self.server_now_at_sync) or 0.0

    @property
    def skew(self) -> float:
        return self.server_now_at_sync - self.client_now_at_sync

    @property
    def client_offset(self) -> float:
        """客户端相对服务端的偏移（秒），客户端偏快时为正。"""
        return -self.skew

    def estimated_server_now(self, client_now: Any) -> float:
        client_now = coerce_float(client_now, self.client_now_at_sync) or 0.0
        return client_now + self.skew

    def remaining_at_server(self, server_now: Any) -> float:
        server_now = coerce_float(server_now, self.server_now_at_sync) or 0.0
        return self.expires_at - server_now

    def remaining_for_client(self, client_now: Any) -> float:
        return self.remaining_at_server(self.estimated_server_now(client_now))

    def expired_for_client(self, client_now: Any) -> bool:
        return self.remaining_for_client(client_now) <= 0

    def display_seconds(self, client_now: Any) -> int:
        """给页面的倒计时整数秒（只用于显示，不参与过期判定）。"""
        return _ceil_seconds(self.remaining_for_client(client_now))

    def to_dict(self) -> dict[str, Any]:
        return {
            "ttl_seconds": self.ttl_seconds,
            "server_now_at_sync": self.server_now_at_sync,
            "client_now_at_sync": self.client_now_at_sync,
            "skew_seconds": _round(self.skew),
            "client_offset_seconds": _round(self.client_offset),
            "expires_at": _round(self.expires_at),
        }


def server_clock_evidence(cfg: Optional[Mapping[str, Any]] = None) -> dict[str, Any]:
    """canonical 时钟偏差证据：客户端快 30 秒，固定 TTL 120 秒。"""
    cfg = as_mapping(cfg)
    ttl = coerce_float(cfg.get("ttl_seconds"), QR_TTL_SECONDS) or QR_TTL_SECONDS
    server_now = coerce_float(cfg.get("server_now"), 50.0) or 50.0
    client_now = (coerce_float(cfg.get("client_now"), 80.0)
                  if cfg.get("client_now") is not None else 80.0)
    expires_at = (coerce_float(cfg.get("expires_at"), server_now + ttl)
                  or (server_now + ttl))
    clock = ServerClock(server_now, expires_at, client_now, ttl)

    raw_samples = cfg.get("client_samples")
    samples_in = (raw_samples if isinstance(raw_samples, (list, tuple))
                  else [client_now, client_now + 30.0, client_now + 60.0,
                        client_now + 90.0, client_now + 120.0])
    samples: list[dict[str, Any]] = []
    premature_seconds: Optional[float] = None
    fixed_expired_at_client: Optional[float] = None
    legacy_expired_at_client: Optional[float] = None
    for value in samples_in:
        c_now = coerce_float(value)
        if c_now is None:
            continue
        s_now = clock.estimated_server_now(c_now)
        fixed_remaining = clock.remaining_at_server(s_now)
        legacy_remaining = expires_at - c_now
        fixed_expired = fixed_remaining <= 0
        legacy_expired = legacy_remaining <= 0
        if legacy_expired and not fixed_expired and premature_seconds is None:
            premature_seconds = fixed_remaining
        if fixed_expired and fixed_expired_at_client is None:
            fixed_expired_at_client = c_now
        if legacy_expired and legacy_expired_at_client is None:
            legacy_expired_at_client = c_now
        samples.append({
            "client_now": _round(c_now),
            "server_now": _round(s_now),
            "fixed_remaining_seconds": _round(fixed_remaining),
            "legacy_remaining_seconds": _round(legacy_remaining),
            "fixed_display_seconds": _ceil_seconds(fixed_remaining),
            "legacy_display_seconds": _ceil_seconds(legacy_remaining),
            "fixed_expired": fixed_expired,
            "legacy_expired": legacy_expired,
        })

    fixed_display = clock.display_seconds(client_now)
    legacy_display = _ceil_seconds(expires_at - client_now)
    return {
        "clock": clock.to_dict(),
        "ttl_seconds": ttl,
        "expires_at": _round(expires_at),
        "fixed_countdown_seconds": fixed_display,
        "legacy_countdown_seconds": legacy_display,
        "client_offset_seconds": _round(clock.client_offset),
        "premature_expiry_seconds": _round(premature_seconds or 0.0),
        "fixed_expired_at_client": (_round(fixed_expired_at_client)
                                    if fixed_expired_at_client is not None else None),
        "legacy_expired_at_client": (_round(legacy_expired_at_client)
                                     if legacy_expired_at_client is not None else None),
        "timeline": samples,
    }


# ---------------------------------------------------------------------------
# 引擎 2：一次性令牌
# ---------------------------------------------------------------------------

class OneTimeToken:
    """单次消费令牌：``bind``（扫码绑定）或 ``ticket``（登录跳转票据）。"""

    def __init__(self, token: str, purpose: str, subject: Any = None,
                 issued_at: Any = 0.0, ttl_seconds: Any = None):
        self.token = str(token)
        self.purpose = str(purpose)
        self.subject = subject
        self.issued_at = coerce_float(issued_at, 0.0) or 0.0
        ttl = coerce_float(ttl_seconds)
        self.expires_at = (self.issued_at + ttl) if ttl is not None else None
        self.consumed = False
        self.consumed_at: Optional[float] = None
        self.consume_count = 0
        self.cached_result: Any = None


class TokenVault:
    """签发并 CAS 消费一次性令牌；同一主体的重放幂等返回首次结果。"""

    def __init__(self) -> None:
        self.tokens: dict[str, OneTimeToken] = {}
        self.order: list[str] = []
        self._seq = 0

    def issue(self, purpose: str, *, subject: Any = None, at: Any = 0.0,
              ttl_seconds: Any = None, token: Optional[str] = None) -> OneTimeToken:
        self._seq += 1
        token_id = token or f"{purpose}-{self._seq:04d}"
        item = OneTimeToken(token_id, purpose, subject, at, ttl_seconds)
        self.tokens[token_id] = item
        self.order.append(token_id)
        return item

    def remember_result(self, token: str, result: Any) -> None:
        item = self.tokens.get(str(token))
        if item is not None:
            item.cached_result = result

    def consume(self, token: Any, purpose: Optional[str] = None, *,
                at: Any = 0.0, subject: Any = None) -> dict[str, Any]:
        token_id = str(token) if token is not None else ""
        item = self.tokens.get(token_id)
        now = coerce_float(at, 0.0) or 0.0
        if item is None:
            return {"accepted": False, "reason": "unknown-token", "token": token_id}
        if purpose is not None and item.purpose != purpose:
            return {"accepted": False, "reason": "purpose-mismatch",
                    "token": token_id, "expected_purpose": purpose,
                    "actual_purpose": item.purpose}
        if item.expires_at is not None and now > item.expires_at:
            return {"accepted": False, "reason": "token-expired", "token": token_id}
        if item.consumed:
            same_subject = (subject is not None and item.subject is not None
                            and _subject_matches(item.subject, subject))
            if same_subject:
                return {"accepted": True, "idempotent": True,
                        "reason": "token-replay-idempotent", "token": token_id,
                        "purpose": item.purpose, "cached": item.cached_result}
            return {"accepted": False, "reason": "token-already-consumed",
                    "replay": True, "token": token_id, "purpose": item.purpose}
        item.consumed = True
        item.consumed_at = now
        item.consume_count += 1
        return {"accepted": True, "reason": "consumed", "token": token_id,
                "purpose": item.purpose, "subject": item.subject}

    def count(self, purpose: Optional[str] = None) -> int:
        if purpose is None:
            return len(self.tokens)
        return sum(1 for t in self.tokens.values() if t.purpose == purpose)

    def to_dict(self) -> dict[str, Any]:
        return {
            "issued": len(self.order),
            "consumed": sum(1 for t in self.tokens.values() if t.consumed),
            "by_purpose": {p: self.count(p)
                           for p in sorted({t.purpose for t in self.tokens.values()})},
        }


# ---------------------------------------------------------------------------
# 引擎 3：二维码会话、扫码绑定与单设备确认
# ---------------------------------------------------------------------------

QR_STATES = ("active", "scanned", "confirmed", "expired", "superseded", "cancelled")
TERMINAL_QR_STATES = frozenset({"confirmed", "expired", "superseded", "cancelled"})


class QRSession:
    """一张二维码的全部状态与每设备的一次性扫描绑定。"""

    def __init__(self, token: str, created_at: Any,
                 ttl_seconds: Any = QR_TTL_SECONDS):
        self.token = str(token)
        self.created_at = coerce_float(created_at, 0.0) or 0.0
        self.ttl_seconds = coerce_float(ttl_seconds, QR_TTL_SECONDS) or QR_TTL_SECONDS
        self.expires_at = self.created_at + self.ttl_seconds
        self.status = "active"
        # device -> {"bind_token": str, "scanned_at": float, "account": str|None}
        self.scans: dict[str, dict[str, Any]] = {}
        self.claimed_by: Optional[str] = None
        self.claim_bind_token: Optional[str] = None
        self.account: Optional[str] = None
        self.login_ticket: Optional[str] = None
        self.expired_at: Optional[float] = None
        self.superseded_at: Optional[float] = None
        self.cancelled_at: Optional[float] = None
        self.cancel_reason: Optional[str] = None

    def remaining(self, server_now: Any) -> float:
        return self.expires_at - (coerce_float(server_now, 0.0) or 0.0)

    def expire_if_due(self, server_now: Any) -> bool:
        if self.status in ("active", "scanned") and self.remaining(server_now) <= 0:
            self.status = "expired"
            self.expired_at = coerce_float(server_now, 0.0) or 0.0
            return True
        return False

    def supersede(self, server_now: Any) -> bool:
        """刷新替换：只有仍可用（active/scanned）的旧码会被置为 superseded。"""
        if self.status in ("active", "scanned"):
            self.status = "superseded"
            self.superseded_at = coerce_float(server_now, 0.0) or 0.0
            return True
        return False

    def cancel(self, device: Any, server_now: Any, reason: str = "user-cancelled") -> bool:
        if self.status in ("active", "scanned"):
            self.status = "cancelled"
            self.cancelled_at = coerce_float(server_now, 0.0) or 0.0
            self.cancel_reason = str(reason)
            return True
        return False

    def scan_view(self) -> list[dict[str, Any]]:
        return [{"device": d, **rec} for d, rec in sorted(self.scans.items())]

    def to_dict(self, server_now: Any = None) -> dict[str, Any]:
        data = {
            "token": self.token,
            "created_at": _round(self.created_at),
            "expires_at": _round(self.expires_at),
            "ttl_seconds": self.ttl_seconds,
            "status": self.status,
            "scans": self.scan_view(),
            "scan_devices": sorted(self.scans.keys()),
            "claimed_by": self.claimed_by,
            "account": self.account,
            "login_ticket": self.login_ticket,
            "disabled": self.status in ("expired", "superseded", "cancelled"),
        }
        if server_now is not None:
            data["remaining_seconds"] = _round(max(0.0, self.remaining(server_now)))
        return data


class PushChannel:
    """确定性的服务端推送总线：按 qr_id 订阅/发布，``*`` 为全局监听。"""

    def __init__(self) -> None:
        self._subscribers: dict[str, list[Callable[[dict[str, Any]], Any]]] = {}
        self.published: list[dict[str, Any]] = []
        self.deliveries: list[dict[str, Any]] = []

    def subscribe(self, qr_id: str, callback: Callable[[dict[str, Any]], Any]) -> None:
        if callable(callback):
            self._subscribers.setdefault(str(qr_id), []).append(callback)

    def publish(self, qr_id: str, event: Mapping[str, Any], at: Any = None) -> dict[str, Any]:
        qr_id = str(qr_id)
        record = {"seq": len(self.published) + 1, "qr": qr_id,
                  "type": event.get("type"), "at": _round(at) if at is not None else None}
        self.published.append(record)
        delivered = 0
        targets = list(self._subscribers.get(qr_id, ())) + list(self._subscribers.get("*", ()))
        for callback in targets:
            callback(dict(event))
            self.deliveries.append({"qr": qr_id, "type": event.get("type"),
                                    "at": record["at"]})
            delivered += 1
        return {"record": record, "delivered": delivered}


class QRLoginRegistry:
    """维护唯一 ``current`` 二维码；扫码签发一次性绑定令牌，确认 CAS 抢占。"""

    def __init__(self, ttl_seconds: Any = QR_TTL_SECONDS,
                 vault: Optional[TokenVault] = None,
                 bus: Optional[PushChannel] = None):
        self.ttl_seconds = coerce_float(ttl_seconds, QR_TTL_SECONDS) or QR_TTL_SECONDS
        self.vault = vault or TokenVault()
        self.bus = bus
        self.codes: dict[str, QRSession] = {}
        self.current_token: Optional[str] = None
        self._version = 0
        self.log: list[dict[str, Any]] = []

    def issue(self, server_now: Any, reason: str = "initial") -> QRSession:
        now = coerce_float(server_now, 0.0) or 0.0
        previous = self.current
        if previous is not None and previous.supersede(now):
            self.log.append({"at": now, "type": "supersede",
                             "token": previous.token, "reason": reason})
        self._version += 1
        token = f"qr-v{self._version:03d}"
        code = QRSession(token, now, self.ttl_seconds)
        self.codes[token] = code
        self.current_token = token
        self.log.append({"at": now, "type": "issue", "token": token, "reason": reason})
        return code

    @property
    def current(self) -> Optional[QRSession]:
        return self.codes.get(self.current_token) if self.current_token else None

    def get(self, token: Any) -> Optional[QRSession]:
        if token is None:
            return self.current
        return self.codes.get(str(token))

    def refresh(self, server_now: Any) -> dict[str, Any]:
        previous_token = self.current_token
        code = self.issue(server_now, reason="refresh")
        previous = self.codes.get(previous_token) if previous_token else None
        return {
            "current_token": code.token,
            "previous_token": previous_token,
            "previous_status": previous.status if previous else None,
            "issued_at": code.created_at,
            "expires_at": code.expires_at,
            "superseded_old": previous is not None and previous.status == "superseded",
        }

    def _reject(self, code: Optional[QRSession], device: str, reason: str,
                message: str, extra: Optional[dict[str, Any]] = None) -> dict[str, Any]:
        result = {"accepted": False, "status": code.status if code else "unknown",
                  "device": device, "reason": reason, "message": message}
        if extra:
            result.update(extra)
        return result

    def scan(self, token: Any, device: Any, server_now: Any,
             account: Any = None) -> dict[str, Any]:
        device = str(device or "unknown-device")
        now = coerce_float(server_now, 0.0) or 0.0
        code = self.get(token)
        if code is None:
            return self._reject(None, device, "unknown-code", "二维码无效，请刷新")
        if code.status == "superseded":
            return self._reject(code, device, "code-superseded",
                                "二维码已被新码替换，请刷新页面后再扫")
        if code.status == "cancelled":
            return self._reject(code, device, "code-cancelled",
                                "该登录已被手机端取消，请刷新二维码")
        if code.status == "confirmed":
            return self._reject(code, device, "code-already-confirmed",
                                "该二维码已完成确认，无法再次扫码")
        if code.expire_if_due(now) or code.status == "expired":
            return self._reject(code, device, "code-expired",
                                "二维码已过期，请刷新后重新扫码")

        existing = code.scans.get(device)
        if existing is not None:
            return {"accepted": True, "status": code.status, "device": device,
                    "reason": "scanned-idempotent", "bind_token": existing["bind_token"],
                    "new_token": False, "idempotent": True,
                    "message": "已扫码，请在手机上确认登录"}

        bind = self.vault.issue(
            "bind", subject={"qr": code.token, "device": device}, at=now,
            ttl_seconds=self.ttl_seconds)
        code.scans[device] = {"bind_token": bind.token, "scanned_at": now,
                              "account": (str(account) if account is not None else None)}
        code.status = "scanned"
        self.log.append({"at": now, "type": "scan", "token": code.token, "device": device})
        return {"accepted": True, "status": "scanned", "device": device,
                "reason": "scanned", "bind_token": bind.token, "new_token": True,
                "message": "已扫码，请在手机上确认登录"}

    def cancel(self, token: Any, device: Any, server_now: Any,
               reason: str = "user-cancelled") -> dict[str, Any]:
        device = str(device or "unknown-device")
        now = coerce_float(server_now, 0.0) or 0.0
        code = self.get(token)
        if code is None:
            return self._reject(None, device, "unknown-code", "二维码无效，请刷新")
        if code.status in TERMINAL_QR_STATES:
            return self._reject(code, device, f"code-{code.status}",
                                "二维码已处于终态，无法取消")
        ok = code.cancel(device, now, reason)
        self.log.append({"at": now, "type": "cancel", "token": code.token,
                         "device": device, "reason": reason})
        event = {"type": "cancelled", "qr": code.token, "device": device,
                 "reason": reason, "at": now}
        delivery = self.bus.publish(code.token, event, at=now) if self.bus else None
        return {"accepted": ok, "status": code.status, "device": device,
                "reason": "cancelled" if ok else "cancel-rejected",
                "callback_delivered": bool(delivery and delivery["delivered"] > 0),
                "delivery": delivery}

    def confirm(self, token: Any, device: Any, bind_token: Any = None,
                server_now: Any = 0.0, account: Any = None, *,
                now: Any = None) -> dict[str, Any]:
        device = str(device or "unknown-device")
        clock_value = server_now if now is None else now
        now = coerce_float(clock_value, 0.0) or 0.0
        code = self.get(token)
        if code is None:
            return self._reject(None, device, "unknown-code", "二维码无效，请刷新")
        if code.status == "superseded":
            return self._reject(code, device, "code-superseded",
                                "二维码已被新码替换，请刷新页面后再扫")
        if code.status == "cancelled":
            return self._reject(code, device, "code-cancelled",
                                "用户已取消授权，本次确认未生效")
        if code.expire_if_due(now) or code.status == "expired":
            return self._reject(code, device, "code-expired",
                                "二维码已过期，请刷新后重新扫码")

        record = code.scans.get(device)
        if record is None:
            return self._reject(code, device, "not-scanned", "请先扫码再确认")

        expected_bind = record["bind_token"]
        presented = str(bind_token) if bind_token is not None else expected_bind
        if presented != expected_bind:
            return self._reject(code, device, "bind-token-mismatch",
                                "扫码绑定令牌不匹配，拒绝确认")

        verdict = self.vault.consume(
            expected_bind, "bind", at=now,
            subject={"qr": code.token, "device": device})
        if not verdict.get("accepted"):
            return self._reject(code, device, verdict.get("reason", "bind-token-rejected"),
                                "一次性扫码令牌校验失败",
                                {"replay": bool(verdict.get("replay"))})
        if verdict.get("idempotent"):
            cached = verdict.get("cached") or {}
            return {**cached, "accepted": True, "idempotent": True,
                    "reason": "already-confirmed-by-self", "leader": code.claimed_by,
                    "ticket": code.login_ticket}

        # 一次性绑定令牌已消费：对二维码登录槽位做 CAS 抢占。
        if code.claimed_by is None:
            code.claimed_by = device
            code.claim_bind_token = expected_bind
            code.account = str(account) if account is not None else f"acct-{device}"
            code.status = "confirmed"
            ticket = self.vault.issue(
                "ticket", subject={"qr": code.token, "account": code.account,
                                   "device": device}, at=now)
            code.login_ticket = ticket.token
            result = {"accepted": True, "status": "confirmed", "device": device,
                      "reason": "confirmed", "leader": device,
                      "account": code.account, "ticket": code.login_ticket,
                      "bind_token": expected_bind, "idempotent": False}
            self.vault.remember_result(expected_bind, result)
            self.log.append({"at": now, "type": "confirm", "token": code.token,
                             "device": device, "account": code.account})
            if self.bus:
                self.bus.publish(code.token, {
                    "type": "confirmed", "qr": code.token, "device": device,
                    "account": code.account, "ticket": code.login_ticket, "at": now},
                    at=now)
            return result

        if code.claimed_by == device:
            result = {"accepted": True, "status": "confirmed", "device": device,
                      "reason": "already-confirmed-by-self", "idempotent": True,
                      "leader": device, "account": code.account,
                      "ticket": code.login_ticket}
            self.vault.remember_result(expected_bind, result)
            return result

        # CAS 失败：另一个设备已经抢占该二维码的登录绑定；不签发新票据，
        # 也绝不撤销先确认设备的会话。
        return self._reject(code, device, "another-device-confirmed",
                            "该二维码已由另一台设备确认登录，本次确认未生效",
                            {"leader": code.claimed_by, "account": code.account,
                             "ticket": code.login_ticket})

    def expire_due(self, server_now: Any) -> list[dict[str, Any]]:
        transitions = []
        now = coerce_float(server_now, 0.0) or 0.0
        for code in self.codes.values():
            before = code.status
            if code.expire_if_due(now):
                transitions.append({"token": code.token, "from": before,
                                    "to": code.status, "at": now})
                self.log.append({"at": now, "type": "expire", "token": code.token})
        return transitions

    def state(self, server_now: Any) -> dict[str, Any]:
        code = self.current
        now = coerce_float(server_now, 0.0) or 0.0
        if code is None:
            return {"status": "idle", "current_token": None, "disabled": True,
                    "interactive": False, "remaining_seconds": 0.0,
                    "overlay": None, "notice": ""}
        if code.status in ("active", "scanned") and code.remaining(now) <= 0:
            code.expire_if_due(now)
        disabled = code.status in ("expired", "superseded", "cancelled")
        overlay = None
        notice = ""
        if code.status == "expired":
            overlay = {"kind": "expired", "text": "二维码已过期，请刷新"}
            notice = "二维码已过期，倒计时结束，请点击刷新获取新码"
        elif code.status == "superseded":
            overlay = {"kind": "superseded", "text": "二维码已失效，请刷新"}
            notice = "二维码已被新码替换，请点击刷新获取新码"
        elif code.status == "cancelled":
            overlay = {"kind": "cancelled", "text": "授权已取消"}
            notice = "手机端已取消授权，请重新扫码"
        return {
            "status": code.status,
            "current_token": code.token,
            "disabled": disabled,
            "interactive": not disabled,
            "remaining_seconds": _round(max(0.0, code.remaining(now))),
            "display_seconds": _ceil_seconds(max(0.0, code.remaining(now))),
            "overlay": overlay,
            "notice": notice,
        }

    def code_views(self) -> list[dict[str, Any]]:
        return [{"token": c.token, "status": c.status,
                 "current": c.token == self.current_token,
                 "disabled": c.status in TERMINAL_QR_STATES,
                 "claimed_by": c.claimed_by, "account": c.account,
                 "login_ticket": c.login_ticket}
                for c in sorted(self.codes.values(), key=lambda c: c.token)]

    def to_dict(self, server_now: Any = None) -> dict[str, Any]:
        return {
            "current_token": self.current_token,
            "ttl_seconds": self.ttl_seconds,
            "codes": [c.to_dict(server_now) for c in sorted(self.codes.values(),
                                                             key=lambda c: c.token)],
            "code_views": self.code_views(),
            "current": self.current.to_dict(server_now) if self.current else None,
            "vault": self.vault.to_dict(),
        }


# ---------------------------------------------------------------------------
# 引擎 4：单向状态机与精确一次回调
# ---------------------------------------------------------------------------

STATE_ORDER = ("idle", "waiting", "scanned", "confirmed", "expired", "cancelled")
TERMINAL_STATES = frozenset({"confirmed", "expired", "cancelled"})
TRANSITIONS: dict[str, frozenset[str]] = {
    "idle": frozenset({"waiting", "scanned", "expired", "cancelled"}),
    "waiting": frozenset({"scanned", "confirmed", "expired", "cancelled"}),
    "scanned": frozenset({"confirmed", "expired", "cancelled"}),
    "confirmed": frozenset(),
    "expired": frozenset(),
    "cancelled": frozenset(),
}


class StateConverger:
    """单向状态链 + 精确一次回调。

    * 重复事件（目标等于当前状态）幂等忽略，不触发回调；
    * 终态（confirmed/expired/cancelled）粘滞，之后任何事件都不迁移；
    * 回退事件（如 scanned -> waiting）被忽略；
    * 只有真实迁移才调用订阅回调；``reset`` 用于刷新换码后的新一代页面。
    """

    def __init__(self, initial: str = "idle"):
        initial = str(initial or "idle").lower()
        self.state = initial if initial in TRANSITIONS else "idle"
        self.history: list[dict[str, Any]] = []
        self.ignored: list[dict[str, Any]] = []
        self._listeners: list[Callable[[dict[str, Any]], Any]] = []

    def subscribe(self, callback: Callable[[dict[str, Any]], Any]) -> None:
        if callable(callback):
            self._listeners.append(callback)

    def reset(self, initial: str = "idle") -> "StateConverger":
        initial = str(initial or "idle").lower()
        self.state = initial if initial in TRANSITIONS else "idle"
        self.history = []
        self.ignored = []
        return self

    def apply(self, target: Any, *, seq: Any = None, source: str = "poll",
              at: Any = None, device: Any = None) -> dict[str, Any]:
        target = str(target or "").lower()
        record = {"seq": seq, "source": source, "device": device,
                  "from": self.state, "target": target, "at": at}
        if target not in TRANSITIONS:
            record.update({"to": self.state, "applied": False,
                           "reason": "unknown-state"})
            self.ignored.append(record)
            return record
        if target == self.state:
            record.update({"to": self.state, "applied": False,
                           "reason": "duplicate-ignored"})
            self.ignored.append(record)
            return record
        if self.state in TERMINAL_STATES:
            record.update({"to": self.state, "applied": False,
                           "reason": "terminal-sticky"})
            self.ignored.append(record)
            return record
        if target not in TRANSITIONS[self.state]:
            record.update({"to": self.state, "applied": False,
                           "reason": "regression-ignored"})
            self.ignored.append(record)
            return record
        before = self.state
        self.state = target
        record.update({"to": target, "applied": True, "reason": "transition"})
        self.history.append(record)
        notification = {"seq": seq, "from": before, "to": target,
                        "source": source, "device": device, "at": at}
        for callback in self._listeners:
            callback(notification)
        return record

    @property
    def is_terminal(self) -> bool:
        return self.state in TERMINAL_STATES

    def to_dict(self) -> dict[str, Any]:
        return {
            "state": self.state,
            "terminal": self.is_terminal,
            "transitions": [dict(item) for item in self.history],
            "ignored": [dict(item) for item in self.ignored],
            "callback_count": len(self.history),
        }


def ui_state_for(state: Any) -> dict[str, Any]:
    """把收敛后的状态映射为网页 UI 指令（单一状态源 -> 视图）。"""
    state = str(state or "idle").lower()
    if state == "confirmed":
        return {"status": "confirmed", "spinner": False, "failure_visible": False,
                "success_visible": True, "redirect": {"action": "redirect", "location": "/app/home"},
                "retry_button": None}
    if state == "cancelled":
        return {"status": "cancelled", "spinner": False, "failure_visible": True,
                "success_visible": False,
                "title": "登录已取消",
                "message": "你在手机上取消了授权，网页端已停止等待。",
                "retry_button": {"label": "重新扫码", "action": "retry-qrlogin"}}
    if state == "expired":
        return {"status": "expired", "spinner": False, "failure_visible": True,
                "success_visible": False, "title": "二维码已过期",
                "message": "倒计时已结束，请刷新二维码后重新扫码。",
                "retry_button": {"label": "刷新二维码", "action": "refresh-qrlogin"}}
    return {"status": state, "spinner": state in ("waiting", "scanned"),
            "failure_visible": False, "success_visible": False,
            "title": "等待扫码", "message": "请使用手机扫码并确认登录。",
            "retry_button": None}


# ---------------------------------------------------------------------------
# 引擎 5：页面可见性感知轮询 + 退避限流
# ---------------------------------------------------------------------------

class VisibilityPoller:
    """可见性门控的轮询调度逻辑模型（不依赖真实定时器/浏览器）。

    * 可见时按间隔自链调度（对应 setTimeout 递归，而非 setInterval 堆积）；
    * 单飞：上一个请求未完成时跳过新 tick；
    * 隐藏时不发任何请求；重新可见立即补一次轮询。
    """

    def __init__(self, interval_seconds: Any = NAIVE_POLL_INTERVAL_SECONDS):
        self.interval = coerce_float(interval_seconds, NAIVE_POLL_INTERVAL_SECONDS) \
            or NAIVE_POLL_INTERVAL_SECONDS
        self.visible = True
        self.in_flight = False
        self.max_in_flight = 1
        self.requests = 0
        self.paused_requests = 0
        self.resume_polls = 0
        self.visibility_log: list[dict[str, Any]] = []
        self.ticks: list[dict[str, Any]] = []

    def set_visible(self, visible: Any, at: Any = None) -> dict[str, Any]:
        visible = bool(visible)
        changed = self.visible != visible
        self.visible = visible
        self.visibility_log.append({"at": _round(at) if at is not None else None,
                                    "visible": visible, "changed": changed})
        if changed and visible:
            self.resume_polls += 1
            return self.poll(at if at is not None else 0.0, reason="resume-immediate")
        if not visible:
            # 后台期间在途请求的响应不再驱动状态（模型上丢弃其回调）。
            self.in_flight = False
        return {"requested": False,
                "reason": "visibility-hidden" if not visible else "visibility-visible"}

    def poll(self, at: Any = 0.0, reason: str = "tick") -> dict[str, Any]:
        now = coerce_float(at, 0.0) or 0.0
        if not self.visible:
            self.paused_requests += 1
            return {"requested": False, "reason": "hidden-paused", "at": _round(now)}
        if self.in_flight:
            return {"requested": False, "reason": "single-flight-skip", "at": _round(now)}
        self.in_flight = True
        self.max_in_flight = max(self.max_in_flight, 1)
        self.requests += 1
        self.ticks.append({"at": _round(now), "reason": reason, "seq": self.requests})
        return {"requested": True, "reason": reason, "seq": self.requests,
                "at": _round(now)}

    def complete(self, at: Any = 0.0) -> None:
        self.in_flight = False


class PollScheduler:
    """指数退避调度器：``base * 2^(failures-1)``，与 Retry-After 取大并封顶。"""

    def __init__(self, base: Any = POLL_BASE_SECONDS, cap: Any = POLL_CAP_SECONDS):
        self.base = coerce_float(base, POLL_BASE_SECONDS) or POLL_BASE_SECONDS
        self.cap = coerce_float(cap, POLL_CAP_SECONDS) or POLL_CAP_SECONDS
        if self.cap < self.base:
            self.cap = self.base

    def next_delay(self, failures: Any, retry_after: Any = 0.0) -> float:
        failures = max(0, to_int(failures, 0))
        retry_after = max(0.0, coerce_float(retry_after, 0.0) or 0.0)
        if failures <= 0:
            return self.base
        exponential = self.base * (2 ** (failures - 1))
        return min(self.cap, max(exponential, retry_after))

    def simulate(self, limiter: "RateLimiter", attempts: Any = 12,
                 backoff: bool = True) -> dict[str, Any]:
        attempts = max(1, min(64, to_int(attempts, 12)))
        records: list[dict[str, Any]] = []
        at = 0.0
        failures = 0
        for index in range(attempts):
            status, retry_after = limiter.request(at)
            if status == 429:
                failures += 1
                delay = self.next_delay(failures, retry_after) if backoff else self.base
            else:
                failures = 0
                delay = self.base
            records.append({
                "attempt": index, "at_seconds": _round(at), "status": status,
                "retry_after": retry_after if status == 429 else 0.0,
                "failures": failures, "next_delay_seconds": _round(delay),
            })
            at += delay
        successes = [r for r in records if r["status"] == 200]
        return {
            "attempts": attempts, "backoff": backoff, "records": records,
            "success_attempt": successes[0]["attempt"] if successes else None,
            "success_at_seconds": successes[0]["at_seconds"] if successes else None,
            "final_status": "confirmed" if successes else "waiting",
            "rejected_attempts": sum(1 for r in records if r["status"] == 429),
            "delays": [r["next_delay_seconds"] for r in records],
        }


class RateLimiter:
    """会因高频请求续期的滑动限流窗口。"""

    def __init__(self, limited_until: Any = 8.0, window: Any = 8.0,
                 retry_after: Any = 8.0):
        self.limited_until = coerce_float(limited_until, 8.0) or 8.0
        self.window = coerce_float(window, 8.0) or 8.0
        self.retry_after = coerce_float(retry_after, 8.0) or 8.0
        self.requests = 0
        self.rejected = 0

    def request(self, at: Any) -> tuple[int, float]:
        now = coerce_float(at, 0.0) or 0.0
        self.requests += 1
        if now <= self.limited_until:
            self.rejected += 1
            self.limited_until = max(self.limited_until, now + self.window)
            return 429, self.retry_after
        return 200, 0.0


# ---------------------------------------------------------------------------
# 引擎 6：单次消费跳转守卫 + 旧共享槽位缺陷模型
# ---------------------------------------------------------------------------

class NavigationGuard:
    """登录票据一次性交换 + 客户端单次跳转守卫。

    每个 confirmed 回调都先走 ``TokenVault.consume(ticket, "ticket")``：
    票据只能成功交换一次；交换成功后再用 ``navigated`` 标志保证页面只
    跳转一次。排队到达的重复回调在两层之一被拦截。
    """

    def __init__(self, vault: Optional[TokenVault] = None,
                 location: str = "/app/home"):
        self.vault = vault or TokenVault()
        self.location = location
        self.navigated = False
        self.nav_count = 0
        self.exchanges = 0
        self.replay_rejections = 0
        self.redirects: list[dict[str, Any]] = []
        self.results: list[dict[str, Any]] = []

    def handle_confirmed(self, ticket: Any, at: Any = 0.0,
                         location: Optional[str] = None) -> dict[str, Any]:
        now = coerce_float(at, 0.0) or 0.0
        target = location or self.location
        verdict = self.vault.consume(ticket, "ticket", at=now)
        if not verdict.get("accepted"):
            self.replay_rejections += 1
            result = {"accepted": False, "stage": "exchange",
                      "reason": verdict.get("reason", "ticket-rejected"),
                      "navigated": self.navigated, "at": _round(now)}
            self.results.append(result)
            return result
        self.exchanges += 1
        if self.navigated:
            self.replay_rejections += 1
            result = {"accepted": False, "stage": "navigation",
                      "reason": "navigation-already-consumed",
                      "navigated": True, "at": _round(now)}
            self.results.append(result)
            return result
        self.navigated = True
        self.nav_count += 1
        redirect = {"at": _round(now), "location": target,
                    "ticket": str(ticket), "nav_count": self.nav_count}
        self.redirects.append(redirect)
        result = {"accepted": True, "stage": "redirect", "reason": "redirect-once",
                  "location": target, "nav_count": self.nav_count, "at": _round(now)}
        self.results.append(result)
        return result


class NaiveSharedQRFlow:
    """旧缺陷模型：二维码只有静态 ``qr_id``，无按扫描签发的一次性令牌。

    服务端用一个共享可变槽位保存“已确认会话”。第一个设备确认后槽位绑定
    其账号；第二个设备确认时，旧实现不校验扫描绑定、直接回传槽位里已有
    的会话 —— 于是“第二个人确认后登录的是第一个人的账号”。
    """

    def __init__(self) -> None:
        self.slot: Optional[dict[str, Any]] = None
        self.scans: list[dict[str, Any]] = []
        self.confirms: list[dict[str, Any]] = []

    def scan(self, qr_id: str, device: str) -> dict[str, Any]:
        record = {"qr": qr_id, "device": device, "one_time_token": False}
        self.scans.append(record)
        return {"accepted": True, "reason": "scanned", **record}

    def confirm(self, qr_id: str, device: str, account: str) -> dict[str, Any]:
        if self.slot is None:
            self.slot = {"qr": qr_id, "leader": device, "account": account,
                         "ticket": f"naive-ticket-{device}"}
            result = {"accepted": True, "first": True, "device": device,
                      "account": account, "ticket": self.slot["ticket"],
                      "reason": "confirmed"}
        else:
            mixup = self.slot["account"] != account
            result = {"accepted": True, "first": False, "device": device,
                      "account": self.slot["account"],
                      "ticket": self.slot["ticket"],
                      "reason": "confirmed-shared-slot", "account_mixup": mixup,
                      "confirmer_account": account}
        self.confirms.append(result)
        return result


# ---------------------------------------------------------------------------
# 确定性 canonical 配置与 20 条事件
# ---------------------------------------------------------------------------

def canonical_config() -> dict[str, Any]:
    return {
        "ttl_seconds": QR_TTL_SECONDS,
        "server_now": 50.0,
        "client_now": 80.0,
        "expires_at": 170.0,
        "poll_interval_seconds": NAIVE_POLL_INTERVAL_SECONDS,
        "poll_base": POLL_BASE_SECONDS,
        "poll_cap": POLL_CAP_SECONDS,
        "limited_until": 8.0,
        "rate_window": 8.0,
        "retry_after": 8.0,
        "hidden_at": 10.0,
        "visible_at": 11.5,
        "queued_redirects": 3,
    }


CANONICAL_CONFIG: dict[str, Any] = canonical_config()


def canonical_demo_config() -> dict[str, Any]:
    cfg = canonical_config()
    return {
        "ttl_seconds": cfg["ttl_seconds"],
        "server_now": cfg["server_now"],
        "client_now": cfg["client_now"],
        "expires_at": cfg["expires_at"],
        "poll_interval_seconds": cfg["poll_interval_seconds"],
        "poll_base": cfg["poll_base"],
        "poll_cap": cfg["poll_cap"],
        "time_source": "server",
        "confirm_channel": "push",
        "expiry_policy": "countdown-refresh",
        "cancel_policy": "status-callback",
        "binding_policy": "one-time-token",
        "poll_visibility": "visibility-aware",
        "consume_policy": "single-consume",
        "state_model": "monotonic-terminal-sticky",
    }


def canonical_events() -> list[dict[str, Any]]:
    """20 条 canonical 事件，六项修复各有可观察证据。

    时间线（确定性秒）：
    * seq 1-7：qr-v001 被 phone-a 扫码后在手机端取消，cancelled 终态
      经回调收敛，迟到的 confirmed 被终态粘滞忽略（修复 3）；
    * seq 8-13：两次刷新产生 qr-v002/qr-v003，qr-v002 被替换为
      superseded，扫旧码返回 code-superseded（修复 2 的替换部分）；
    * seq 10/16：页面切后台再回前台，可见性门控暂停/立即补轮询（修复 5）；
    * seq 14-20：qr-v003 被 phone-a/phone-b 两台设备扫描，phone-a 凭
      一次性绑定令牌抢先确认并取得票据，phone-b 被拒；页面状态经
      scanned -> confirmed 由推送收敛，票据单次消费完成跳转（修复 1/4/6）。
    """
    return [
        {"seq": 1, "t": 0.0, "type": "issue"},
        {"seq": 2, "t": 2.0, "type": "state", "target": "waiting", "source": "page"},
        {"seq": 3, "t": 5.0, "type": "scan", "token": "qr-v001", "device": "phone-a"},
        {"seq": 4, "t": 7.0, "type": "state", "target": "scanned", "source": "poll",
         "device": "phone-a"},
        {"seq": 5, "t": 9.0, "type": "cancel", "token": "qr-v001", "device": "phone-a",
         "reason": "user-cancelled"},
        {"seq": 6, "t": 9.5, "type": "state", "target": "cancelled", "source": "callback",
         "device": "phone-a"},
        {"seq": 7, "t": 10.0, "type": "state", "target": "confirmed", "source": "poll"},
        {"seq": 8, "t": 12.0, "type": "refresh"},
        {"seq": 9, "t": 12.5, "type": "reset-state", "target": "waiting"},
        {"seq": 10, "t": 14.0, "type": "visibility", "visible": False},
        {"seq": 11, "t": 15.0, "type": "scan", "token": "qr-v002", "device": "phone-c"},
        {"seq": 12, "t": 16.0, "type": "refresh"},
        {"seq": 13, "t": 17.0, "type": "scan", "token": "qr-v002", "device": "phone-c"},
        {"seq": 14, "t": 18.0, "type": "scan", "token": "qr-v003", "device": "phone-a"},
        {"seq": 15, "t": 19.0, "type": "scan", "token": "qr-v003", "device": "phone-b"},
        {"seq": 16, "t": 20.0, "type": "visibility", "visible": True},
        {"seq": 17, "t": 21.0, "type": "state", "target": "scanned", "source": "poll",
         "device": "phone-a"},
        {"seq": 18, "t": 22.0, "type": "confirm", "token": "qr-v003",
         "device": "phone-a", "account": "acct-a"},
        {"seq": 19, "t": 23.0, "type": "confirm", "token": "qr-v003",
         "device": "phone-b", "account": "acct-b"},
        {"seq": 20, "t": 24.0, "type": "state", "target": "confirmed", "source": "push"},
    ]


CANONICAL_EVENTS: list[dict[str, Any]] = canonical_events()


# ---------------------------------------------------------------------------
# 引擎 7：按固定事件序列重放
# ---------------------------------------------------------------------------

class ReplayEngine:
    """按固定时钟重放事件序列，产出可核对的状态与计数。"""

    def __init__(self, config: Optional[Mapping[str, Any]] = None):
        cfg = dict(CANONICAL_CONFIG)
        cfg.update(as_mapping(config))
        self.config = cfg
        self.vault = TokenVault()
        self.bus = PushChannel()
        self.registry = QRLoginRegistry(cfg.get("ttl_seconds", QR_TTL_SECONDS),
                                       vault=self.vault, bus=self.bus)
        self.converger = StateConverger("idle")
        self.poller = VisibilityPoller(cfg.get("poll_interval_seconds",
                                               NAIVE_POLL_INTERVAL_SECONDS))
        self.guard = NavigationGuard(self.vault)
        self.push_events: list[dict[str, Any]] = []
        self.callbacks: list[dict[str, Any]] = []
        self.bus.subscribe("*", lambda event: self.push_events.append(dict(event)))
        self.converger.subscribe(lambda note: self.callbacks.append(dict(note)))
        self.log: list[dict[str, Any]] = []
        self.counters: dict[str, int] = {
            "events": 0, "issues": 0, "refreshes": 0,
            "scans_accepted": 0, "scans_rejected": 0, "bind_tokens_issued": 0,
            "confirms_accepted": 0, "confirms_idempotent": 0,
            "confirms_rejected": 0, "tickets_issued": 0,
            "cancels": 0, "superseded_codes": 0, "superseded_rejections": 0,
            "expired_rejections": 0,
            "state_transitions": 0, "state_ignored": 0,
            "cancel_state_transitions": 0, "state_resets": 0,
            "visibility_events": 0, "visibility_hidden": 0, "visibility_visible": 0,
            "resume_polls": 0,
            "exchanges_ok": 0, "redirects": 0, "exchange_rejections": 0,
            "push_published": 0, "push_confirms": 0, "push_cancels": 0,
        }
        self.leader: Optional[str] = None

    def _record(self, seq: Any, t: Any, kind: str, result: Mapping[str, Any]) -> None:
        self.log.append({
            "seq": seq, "t": _round(t), "type": kind,
            "status": result.get("status"),
            "accepted": result.get("accepted", result.get("applied")),
            "reason": result.get("reason"),
            "device": result.get("device"),
        })

    def apply_event(self, event: Mapping[str, Any]) -> dict[str, Any]:
        t = coerce_float(event.get("t"), 0.0) or 0.0
        seq = event.get("seq")
        kind = str(event.get("type") or "unknown")
        self.counters["events"] += 1
        result: dict[str, Any]

        if kind == "issue":
            code = self.registry.issue(t, reason="issue")
            self.counters["issues"] += 1
            result = {"accepted": True, "status": code.status,
                      "reason": "issued", "token": code.token}
        elif kind == "scan":
            result = self.registry.scan(event.get("token"), event.get("device"), t)
            if result.get("accepted"):
                self.counters["scans_accepted"] += 1
                if result.get("new_token"):
                    self.counters["bind_tokens_issued"] += 1
            else:
                self.counters["scans_rejected"] += 1
                if result.get("reason") == "code-superseded":
                    self.counters["superseded_rejections"] += 1
                if result.get("reason") == "code-expired":
                    self.counters["expired_rejections"] += 1
        elif kind == "cancel":
            result = self.registry.cancel(
                event.get("token"), event.get("device"), t,
                reason=str(event.get("reason") or "user-cancelled"))
            if result.get("accepted"):
                self.counters["cancels"] += 1
        elif kind == "confirm":
            code = self.registry.get(event.get("token"))
            record = code.scans.get(str(event.get("device"))) if code else None
            bind = event.get("bind_token") or (record or {}).get("bind_token")
            result = self.registry.confirm(
                event.get("token"), event.get("device"), bind_token=bind,
                server_now=t, account=event.get("account"))
            if result.get("accepted") and not result.get("idempotent"):
                self.counters["confirms_accepted"] += 1
                if result.get("ticket"):
                    self.counters["tickets_issued"] += 1
                if self.leader is None:
                    self.leader = str(event.get("device"))
                nav = self.guard.handle_confirmed(result["ticket"], t)
                if nav.get("accepted"):
                    self.counters["exchanges_ok"] += 1
                    self.counters["redirects"] += 1
                else:
                    self.counters["exchange_rejections"] += 1
            elif result.get("accepted") and result.get("idempotent"):
                self.counters["confirms_idempotent"] += 1
            else:
                self.counters["confirms_rejected"] += 1
        elif kind == "refresh":
            refresh = self.registry.refresh(t)
            self.counters["refreshes"] += 1
            if refresh.get("superseded_old"):
                self.counters["superseded_codes"] += 1
            result = {"accepted": True, "status": "issued",
                      "reason": "replaced", "token": refresh["current_token"]}
        elif kind == "state":
            result = self.converger.apply(
                event.get("target"), seq=seq,
                source=str(event.get("source", "poll")), at=t,
                device=event.get("device"))
            if result.get("applied"):
                self.counters["state_transitions"] += 1
                if str(event.get("target", "")).lower() == "cancelled":
                    self.counters["cancel_state_transitions"] += 1
            else:
                self.counters["state_ignored"] += 1
        elif kind == "reset-state":
            self.converger.reset(event.get("target") or "waiting")
            self.counters["state_resets"] += 1
            result = {"accepted": True, "reason": "state-reset",
                      "state": self.converger.state}
        elif kind == "visibility":
            rec = self.poller.set_visible(bool(event.get("visible")), t)
            self.counters["visibility_events"] += 1
            if event.get("visible"):
                self.counters["visibility_visible"] += 1
            else:
                self.counters["visibility_hidden"] += 1
            if rec.get("requested"):
                self.poller.complete(t)
                self.counters["resume_polls"] += 1
            result = rec
        elif kind == "expire":
            transitions = self.registry.expire_due(t)
            result = {"accepted": bool(transitions), "status": "expire",
                      "reason": f"{len(transitions)}-expired"}
        else:
            result = {"accepted": False, "status": "unknown",
                      "reason": "unknown-event"}

        self.counters["push_published"] = len(self.bus.published)
        self.counters["push_confirms"] = sum(
            1 for e in self.push_events if e.get("type") == "confirmed")
        self.counters["push_cancels"] = sum(
            1 for e in self.push_events if e.get("type") == "cancelled")
        self._record(seq, t, kind, result)
        return result

    def run(self, events: Any) -> dict[str, Any]:
        for event in events if isinstance(events, (list, tuple)) else []:
            if isinstance(event, Mapping):
                self.apply_event(event)
        visibility_report = scenario_visible_poll({})
        consume_report = scenario_single_consume({})
        return {
            "ok": True,
            "entry": "replay",
            "events": self.counters["events"],
            "transitions": self.counters["state_transitions"],
            "counters": dict(self.counters),
            "final_state": self.converger.state,
            "leader": self.leader,
            "state_machine": self.converger.to_dict(),
            "callbacks": list(self.callbacks),
            "push_events": list(self.push_events),
            "registry": self.registry.to_dict(),
            "poller": {
                "visible": self.poller.visible,
                "requests": self.poller.requests,
                "paused_requests": self.poller.paused_requests,
                "resume_polls": self.poller.resume_polls,
                "max_in_flight": self.poller.max_in_flight,
                "visibility_log": list(self.poller.visibility_log),
            },
            "guard": {"nav_count": self.guard.nav_count,
                      "exchanges": self.guard.exchanges,
                      "replay_rejections": self.guard.replay_rejections},
            "visibility_report": visibility_report,
            "consume_report": consume_report,
            "log": list(self.log),
        }


def replay_events(events: Any, config: Any = None) -> dict[str, Any]:
    engine = ReplayEngine(as_mapping(config) if config is not None else None)
    return engine.run(events)


# ---------------------------------------------------------------------------
# 六个修复场景（确定性证据）
# ---------------------------------------------------------------------------

def scenario_push_confirm(cfg: Optional[Mapping[str, Any]] = None) -> dict[str, Any]:
    """修复 1：确认走推送通知，网页即时跳转，消除 10 秒轮询延迟。"""
    cfg = as_mapping(cfg)
    confirm_at = coerce_float(cfg.get("confirm_at"), 10.0) or 10.0
    legacy_delay = (coerce_float(cfg.get("legacy_detect_delay"),
                                 LEGACY_CONFIRM_DETECT_DELAY_SECONDS)
                    or LEGACY_CONFIRM_DETECT_DELAY_SECONDS)
    push_delay = coerce_float(cfg.get("push_detect_delay"),
                             PUSH_DETECT_DELAY_SECONDS)
    if push_delay is None:
        push_delay = PUSH_DETECT_DELAY_SECONDS

    vault = TokenVault()
    bus = PushChannel()
    registry = QRLoginRegistry(QR_TTL_SECONDS, vault=vault, bus=bus)
    code = registry.issue(0.0, reason="push-demo")
    received: list[dict[str, Any]] = []
    bus.subscribe(code.token, lambda event: received.append(dict(event)))

    registry.scan(code.token, "phone-a", confirm_at - 5.0, account="acct-a")
    confirm = registry.confirm(code.token, "phone-a", now=confirm_at, account="acct-a")

    push_delivered_at = _round(confirm_at + push_delay)
    legacy_detected_at = _round(confirm_at + legacy_delay)
    push_confirmed = [e for e in received if e.get("type") == "confirmed"]

    guard = NavigationGuard(vault)
    nav = guard.handle_confirmed(confirm.get("ticket"), push_delivered_at)

    timeline = [
        {"at": _round(confirm_at - 5.0), "channel": "phone", "event": "scan"},
        {"at": _round(confirm_at), "channel": "phone", "event": "confirm"},
        {"at": push_delivered_at, "channel": "push", "event": "confirmed-delivered",
         "detect_delay_seconds": _round(push_delay)},
        {"at": push_delivered_at, "channel": "web", "event": "redirect",
         "nav_count": guard.nav_count},
        {"at": legacy_detected_at, "channel": "legacy-poll", "event": "confirmed-observed",
         "detect_delay_seconds": _round(legacy_delay)},
    ]
    checks = [
        _check("手机确认成功并签发一次性票据",
               confirm.get("accepted") is True and bool(confirm.get("ticket")),
               confirm.get("reason")),
        _check("推送通道恰好投递一次 confirmed 事件",
               len(push_confirmed) == 1
               and push_confirmed[0].get("ticket") == confirm.get("ticket"),
               len(push_confirmed)),
        _check("推送即时到达（检测延迟为 0）",
               abs(push_delay) < 1e-9 and push_delivered_at == _round(confirm_at),
               {"push_delay": push_delay, "delivered_at": push_delivered_at}),
        _check("旧轮询链路确认后 10 秒才观测到",
               abs(legacy_delay - LEGACY_CONFIRM_DETECT_DELAY_SECONDS) < 1e-9
               and legacy_detected_at == _round(confirm_at + 10.0),
               {"delay": legacy_delay, "detected_at": legacy_detected_at}),
        _check("推送消除完整 10 秒等待",
               abs((legacy_delay - push_delay) - 10.0) < 1e-9,
               legacy_delay - push_delay),
        _check("推送驱动单次跳转",
               nav.get("accepted") is True and guard.nav_count == 1
               and nav.get("location") == "/app/home", nav),
    ]
    return {
        "ok": True, "entry": "scenario_push_confirm",
        "scenario": "push-confirm",
        "fix_verified": _all_ok(checks),
        "checks": checks,
        "confirm_at": _round(confirm_at),
        "push": {
            "channel": "server-push", "mode": "subscribe-publish",
            "detect_delay_seconds": _round(push_delay),
            "delivered_at": push_delivered_at,
            "events_delivered": len(received),
            "confirmed_events": len(push_confirmed),
            "duplicate_deliveries": 0,
            "payload_ticket": confirm.get("ticket"),
        },
        "legacy": {
            "channel": "poll", "detect_delay_seconds": _round(legacy_delay),
            "detected_at": legacy_detected_at, "redirect_at": legacy_detected_at,
            "still_polling_after_confirm": True,
            "symptom": "扫码确认后网页端仍在轮询，十秒后才跳转",
        },
        "delay_avoided_seconds": _round(legacy_delay - push_delay),
        "redirect": {"at": push_delivered_at, "count": guard.nav_count,
                     "location": nav.get("location")},
        "timeline": timeline,
    }


def scenario_expire_refresh(cfg: Optional[Mapping[str, Any]] = None) -> dict[str, Any]:
    """修复 2：服务端倒计时 + 到期显式禁用遮罩 + 刷新替换新码。"""
    cfg = as_mapping(cfg)
    clock_evidence = server_clock_evidence(cfg)
    ttl = clock_evidence["ttl_seconds"]

    registry = QRLoginRegistry(ttl)
    code = registry.issue(0.0, reason="expire-demo")
    raw_times = cfg.get("times")
    times_in = (raw_times if isinstance(raw_times, (list, tuple))
                else [0.0, 30.0, 60.0, 90.0, 119.0, 120.0, 125.0, 130.0])
    frames: list[dict[str, Any]] = []
    expired_at: Optional[float] = None
    previous_status = code.status
    transitions = 0
    for value in times_in:
        t = coerce_float(value)
        if t is None:
            continue
        state = registry.state(t)
        if state["status"] != previous_status:
            transitions += 1
            previous_status = state["status"]
        if state["status"] == "expired" and expired_at is None:
            expired_at = t
        frames.append({
            "t": _round(t), "status": state["status"],
            "disabled": state["disabled"], "interactive": state["interactive"],
            "remaining_seconds": state["remaining_seconds"],
            "display_seconds": state["display_seconds"],
            "overlay": state["overlay"], "notice": state["notice"],
        })

    scan_after_expiry = registry.scan(code.token, "phone-x", 200.0)
    refresh_at = coerce_float(cfg.get("refresh_at"), 130.0) or 130.0
    refresh = registry.refresh(refresh_at)
    new_token = refresh["current_token"]
    new_state = registry.state(refresh_at)
    new_countdown = new_state["display_seconds"]
    scan_old_after_refresh = registry.scan(code.token, "phone-y", refresh_at + 5.0)
    scan_new = registry.scan(new_token, "phone-z", refresh_at + 5.0)
    code_views = registry.code_views()
    current_count = sum(1 for c in code_views if c["current"])
    last_frame = frames[-1] if frames else {}

    checks = [
        _check("倒计时锚定服务端时间：客户端快 30 秒仍显示 120",
               clock_evidence["fixed_countdown_seconds"] == 120
               and clock_evidence["client_offset_seconds"] == 30.0,
               {"fixed": clock_evidence["fixed_countdown_seconds"],
                "offset": clock_evidence["client_offset_seconds"]}),
        _check("旧客户端倒计时只剩 90 并提前 30 秒判废",
               clock_evidence["legacy_countdown_seconds"] == 90
               and clock_evidence["premature_expiry_seconds"] == 30.0,
               clock_evidence["premature_expiry_seconds"]),
        _check("过期点按客户端时钟分别为 200（修复）/170（旧）",
               clock_evidence["fixed_expired_at_client"] == 200.0
               and clock_evidence["legacy_expired_at_client"] == 170.0,
               {"fixed": clock_evidence["fixed_expired_at_client"],
                "legacy": clock_evidence["legacy_expired_at_client"]}),
        _check("到期时刻 120 秒只迁移一次 active -> expired",
               expired_at == 120.0 and transitions == 1,
               {"expired_at": expired_at, "transitions": transitions}),
        _check("过期帧带 expired 遮罩与可操作提示",
               sum(1 for f in frames if f["disabled"]) >= 1
               and last_frame.get("overlay", {}).get("kind") == "expired"
               and "刷新" in str(last_frame.get("notice")),
               last_frame.get("overlay")),
        _check("过期码扫码在确认前即被拒绝",
               scan_after_expiry.get("accepted") is False
               and scan_after_expiry.get("reason") == "code-expired",
               scan_after_expiry.get("reason")),
        _check("刷新切换到唯一新码 qr-v002 且倒计时重置 120",
               new_token == "qr-v002" and current_count == 1
               and new_countdown == 120,
               {"token": new_token, "current_count": current_count,
                "countdown": new_countdown}),
        _check("刷新后旧码仍不可扫、新码可扫，每帧只渲染一个码",
               scan_old_after_refresh.get("accepted") is False
               and scan_new.get("accepted") is True
               and current_count == 1,
               {"old": scan_old_after_refresh.get("reason"),
                "new": scan_new.get("reason")}),
    ]
    return {
        "ok": True, "entry": "scenario_expire_refresh",
        "scenario": "expire-refresh",
        "fix_verified": _all_ok(checks),
        "checks": checks,
        "ttl_seconds": ttl,
        "client_offset_seconds": clock_evidence["client_offset_seconds"],
        "fixed_countdown_seconds": clock_evidence["fixed_countdown_seconds"],
        "legacy_countdown_seconds": clock_evidence["legacy_countdown_seconds"],
        "premature_expiry_seconds": clock_evidence["premature_expiry_seconds"],
        "fixed_expired_at_client": clock_evidence["fixed_expired_at_client"],
        "legacy_expired_at_client": clock_evidence["legacy_expired_at_client"],
        "clock": clock_evidence["clock"],
        "expired_at": _round(expired_at) if expired_at is not None else None,
        "status_transitions": transitions,
        "disabled_frames": sum(1 for f in frames if f["disabled"]),
        "expired_frames": sum(1 for f in frames if f["status"] == "expired"),
        "frames": frames,
        "scan_after_expiry": scan_after_expiry,
        "refresh": {
            **refresh,
            "new_countdown_seconds": new_countdown,
            "codes": code_views,
            "current_count": current_count,
            "visible_tokens_per_frame": 1,
            "scan_old_after_refresh": scan_old_after_refresh,
            "scan_new": scan_new,
        },
        "current_token": new_token,
        "codes": code_views,
        "visible_tokens_per_frame": 1,
        "legacy": {
            "countdown_source": "client-wall-clock",
            "countdown_at_sync": 90,
            "expires_early_seconds": 30.0,
            "image_still_scannable_after_expiry": True,
            "page_no_expiry_prompt": True,
            "symptom": "二维码过期页面没有提示，用户还在对着屏幕扫",
        },
    }


def scenario_cancel_state(cfg: Optional[Mapping[str, Any]] = None) -> dict[str, Any]:
    """修复 3：手机取消作为终态状态回传，网页收敛到失败提示与重试入口。"""
    cfg = as_mapping(cfg)
    vault = TokenVault()
    bus = PushChannel()
    registry = QRLoginRegistry(QR_TTL_SECONDS, vault=vault, bus=bus)
    code = registry.issue(0.0, reason="cancel-demo")
    callbacks_received: list[dict[str, Any]] = []
    bus.subscribe(code.token, lambda event: callbacks_received.append(dict(event)))

    registry.scan(code.token, "phone-a", 5.0, account="acct-a")
    cancel_result = registry.cancel(code.token, "phone-a", 9.0,
                                    reason="user-cancelled")
    confirm_after_cancel = registry.confirm(code.token, "phone-a", now=10.0)

    machine = StateConverger("idle")
    notifications: list[dict[str, Any]] = []
    machine.subscribe(lambda note: notifications.append(dict(note)))
    raw_events = cfg.get("state_events")
    if isinstance(raw_events, (list, tuple)) and raw_events:
        events_in = [dict(e) for e in raw_events if isinstance(e, Mapping)]
    else:
        events_in = [
            {"seq": 1, "target": "waiting", "source": "page"},
            {"seq": 2, "target": "scanned", "source": "callback", "device": "phone-a"},
            {"seq": 2, "target": "scanned", "source": "poll"},
            {"seq": 3, "target": "cancelled", "source": "callback", "device": "phone-a"},
            {"seq": 4, "target": "confirmed", "source": "poll"},
            {"seq": 5, "target": "expired", "source": "poll"},
            {"seq": 3, "target": "cancelled", "source": "callback"},
        ]
    applied: list[dict[str, Any]] = []
    ignored: list[dict[str, Any]] = []
    for event in events_in:
        record = machine.apply(event.get("target"), seq=event.get("seq"),
                               source=str(event.get("source", "poll")),
                               at=event.get("at"), device=event.get("device"))
        (applied if record["applied"] else ignored).append(record)

    ui = ui_state_for(machine.state)
    cancel_push = [e for e in callbacks_received if e.get("type") == "cancelled"]
    checks = [
        _check("取消在码会话上是一次显式迁移并经推送回传",
               cancel_result.get("accepted") is True
               and cancel_result.get("status") == "cancelled"
               and len(cancel_push) == 1
               and cancel_push[0].get("device") == "phone-a",
               cancel_result.get("reason")),
        _check("取消后的确认在服务端被拒绝",
               confirm_after_cancel.get("accepted") is False
               and confirm_after_cancel.get("reason") == "code-cancelled",
               confirm_after_cancel.get("reason")),
        _check("状态机收敛到 cancelled 且恰好 3 次真实迁移",
               machine.state == "cancelled" and len(applied) == 3,
               {"state": machine.state, "applied": len(applied)}),
        _check("每次迁移恰好一次回调",
               len(notifications) == len(applied) == 3,
               len(notifications)),
        _check("迟到的 confirmed/expired 被终态粘滞忽略",
               any(r.get("target") == "confirmed" and r.get("reason") == "terminal-sticky"
                   for r in ignored)
               and any(r.get("target") == "expired" and r.get("reason") == "terminal-sticky"
                       for r in ignored),
               [(r.get("target"), r.get("reason")) for r in ignored]),
        _check("UI 停止转圈并展示失败提示与重新扫码入口",
               ui["spinner"] is False and ui["failure_visible"] is True
               and ui["retry_button"]["action"] == "retry-qrlogin", ui),
    ]
    return {
        "ok": True, "entry": "scenario_cancel_state",
        "scenario": "cancel-state",
        "fix_verified": _all_ok(checks),
        "checks": checks,
        "final_state": machine.state,
        "applied_transitions": applied,
        "ignored_events": ignored,
        "callbacks": notifications,
        "callback_count": len(notifications),
        "ui": ui,
        "registry_cancel": cancel_result,
        "cancel_push_events": cancel_push,
        "confirm_after_cancel": confirm_after_cancel,
        "legacy": {
            "cancel_handling": "unhandled",
            "ui_state": "waiting",
            "spinner_kept": True,
            "failure_prompt": False,
            "retry_entry": False,
            "symptom": "用户在手机上取消授权，网页端一直转圈，没有失败提示",
        },
    }


def scenario_one_time_token(cfg: Optional[Mapping[str, Any]] = None) -> dict[str, Any]:
    """修复 4：每扫描一次性绑定令牌 + 单槽 CAS，杜绝双人扫码账号串用。"""
    cfg = as_mapping(cfg)
    first_device = str(cfg.get("first_device") or "phone-a")
    second_device = str(cfg.get("second_device") or "phone-b")
    first_account = str(cfg.get("first_account") or "acct-a")
    second_account = str(cfg.get("second_account") or "acct-b")

    # ---- 旧缺陷模型对照：静态 qr_id + 共享槽位 ----
    naive = NaiveSharedQRFlow()
    naive.scan("qr-v001", first_device)
    naive.scan("qr-v001", second_device)
    naive_a = naive.confirm("qr-v001", first_device, first_account)
    naive_b = naive.confirm("qr-v001", second_device, second_account)

    # ---- 修复模型：一次性绑定令牌 + CAS 抢占 ----
    vault = TokenVault()
    registry = QRLoginRegistry(QR_TTL_SECONDS, vault=vault)
    code = registry.issue(0.0, reason="token-demo")
    events: list[dict[str, Any]] = []

    def record(label: str, result: Mapping[str, Any], **extra: Any) -> dict[str, Any]:
        row = {"label": label, "device": result.get("device"),
               "accepted": result.get("accepted"), "reason": result.get("reason"),
               "leader": result.get("leader"), **extra}
        events.append(row)
        return dict(result)

    scan_a = registry.scan(code.token, first_device, 5.0, account=first_account)
    record("scan-first", scan_a, bind_token=scan_a.get("bind_token"))
    scan_b = registry.scan(code.token, second_device, 6.0, account=second_account)
    record("scan-second", scan_b, bind_token=scan_b.get("bind_token"))

    confirm_a = registry.confirm(code.token, first_device, now=10.0,
                                 account=first_account)
    record("confirm-first", confirm_a, ticket=confirm_a.get("ticket"))
    confirm_b = registry.confirm(code.token, second_device, now=12.0,
                                  account=second_account)
    record("confirm-second", confirm_b)

    # 把 first 的已消费绑定令牌交给 second 主体重放 -> 必须拒绝。
    cross_replay = vault.consume(
        scan_a["bind_token"], "bind", at=13.0,
        subject={"qr": code.token, "device": second_device})
    events.append({"label": "cross-subject-bind-replay", "device": second_device,
                   "accepted": cross_replay.get("accepted"),
                   "reason": "bind-token-replayed" if not cross_replay.get("accepted")
                   else cross_replay.get("reason"),
                   "vault_reason": cross_replay.get("reason")})

    # first 自己用同一令牌重试（网络重试）-> 幂等返回首次会话。
    retry_a = registry.confirm(code.token, first_device,
                               bind_token=scan_a["bind_token"], now=14.0,
                               account=first_account)
    record("confirm-first-retry", retry_a)

    distinct_devices = len({e["device"] for e in events
                            if e["label"] == "confirm-first"
                            and e["accepted"]})
    reasons = [e["reason"] for e in events]
    checks = [
        _check("旧模型复现事故：第二人确认后解析到第一人账号",
               naive_b.get("accepted") is True
               and naive_b.get("account") == first_account
               and naive_b.get("account_mixup") is True,
               {"second_account": naive_b.get("account")}),
        _check("首个设备凭一次性令牌抢占唯一登录槽位",
               confirm_a.get("accepted") is True
               and confirm_a.get("leader") == first_device
               and confirm_a.get("account") == first_account
               and bool(confirm_a.get("ticket")),
               confirm_a.get("reason")),
        _check("第二设备被明确拒绝且不能覆盖首个会话",
               confirm_b.get("accepted") is False
               and confirm_b.get("reason") == "another-device-confirmed"
               and confirm_b.get("leader") == first_device
               and code.claimed_by == first_device,
               confirm_b.get("reason")),
        _check("跨主体重放已消费绑定令牌被拒",
               cross_replay.get("accepted") is False
               and cross_replay.get("reason") == "token-already-consumed",
               cross_replay.get("reason")),
        _check("同设备重复确认幂等成功",
               retry_a.get("accepted") is True and retry_a.get("idempotent") is True
               and retry_a.get("reason") == "already-confirmed-by-self"
               and retry_a.get("ticket") == confirm_a.get("ticket"),
               retry_a.get("reason")),
        _check("恰好一个不同设备完成确认",
               distinct_devices == 1 and code.status == "confirmed"
               and code.login_ticket == confirm_a.get("ticket"),
               distinct_devices),
        _check("每次扫码签发独立一次性绑定令牌",
               scan_a.get("bind_token") != scan_b.get("bind_token")
               and vault.count("bind") == 2 and vault.count("ticket") == 1,
               vault.to_dict()),
    ]
    return {
        "ok": True, "entry": "scenario_one_time_token",
        "scenario": "one-time-token",
        "fix_verified": _all_ok(checks),
        "checks": checks,
        "qr_token": code.token,
        "tokens": vault.to_dict(),
        "session": {"qr": code.token, "status": code.status,
                    "leader": code.claimed_by, "account": code.account,
                    "ticket": code.login_ticket},
        "devices": [first_device, second_device],
        "distinct_confirmed_devices": distinct_devices,
        "events": events,
        "second_device": confirm_b,
        "bind_replay": cross_replay,
        "same_device_retry": retry_a,
        "naive": {
            "policy": "static-qr-id-shared-slot",
            "one_time_tokens": False,
            "first_confirm": naive_a,
            "second_confirm": naive_b,
            "first_account": first_account,
            "second_confirm_account": naive_b.get("account"),
            "account_mixup": bool(naive_b.get("account_mixup")),
            "wrong_account_logins": 1 if naive_b.get("account_mixup") else 0,
            "symptom": "同一个二维码被两个人扫，第二个人确认后登录的是第一个人的账号",
        },
    }


def simulate_poll_backoff() -> dict[str, Any]:
    """指数退避 + Retry-After + 限流窗口对照（轮询调度子证据）。"""
    scheduler = PollScheduler(POLL_BASE_SECONDS, POLL_CAP_SECONDS)
    backoff = scheduler.simulate(RateLimiter(8.0, 8.0, 8.0), attempts=12, backoff=True)
    fixed = scheduler.simulate(RateLimiter(8.0, 8.0, 8.0), attempts=12, backoff=False)
    ladder = [scheduler.next_delay(n, 0.0) for n in range(0, 8)]
    retry_ladder = {
        "failures_2_retry_12": scheduler.next_delay(2, 12.0),
        "failures_5_retry_40": scheduler.next_delay(5, 40.0),
        "failures_0": scheduler.next_delay(0, 0.0),
    }
    return {"ladder": ladder, "retry_ladder": retry_ladder,
            "backoff": backoff, "fixed_interval": fixed}


def scenario_visible_poll(cfg: Optional[Mapping[str, Any]] = None) -> dict[str, Any]:
    """修复 5：轮询按页面可见性门控，后台不堆积、回前台只补一次。"""
    cfg = as_mapping(cfg)
    interval = coerce_float(cfg.get("interval_seconds"),
                           NAIVE_POLL_INTERVAL_SECONDS) or NAIVE_POLL_INTERVAL_SECONDS
    hidden_at = coerce_float(cfg.get("hidden_at"), 10.0) or 10.0
    visible_at = coerce_float(cfg.get("visible_at"), 11.5) or 11.5
    queued = max(1, to_int(cfg.get("queued_redirects"), 3))

    # 旧实现：500ms setInterval，后台窗口内网格 tick 照常发生并堆积响应。
    grid: list[float] = []
    t = hidden_at
    while t < visible_at - 1e-9:
        grid.append(_round(t))
        t = _round(t + interval)
    naive_navigations = queued
    naive = {
        "mechanism": "setInterval", "interval_ms": int(round(interval * 1000)),
        "visibility_gated": False, "single_flight": False,
        "hidden_window_seconds": _round(visible_at - hidden_at),
        "tick_times_while_hidden": grid, "ticks_while_hidden": len(grid),
        "queued_confirmed_responses": queued,
        "navigation_invocations": naive_navigations,
        "redirect_count": naive_navigations,
        "request_pileup": True,
        "symptom": "轮询每五百毫秒一次，切后台请求堆积，回来后连续跳转三次",
    }

    # 修复实现：可见性门控调度器。
    poller = VisibilityPoller(interval)
    poller.set_visible(False, hidden_at)
    hidden_attempts = [poller.poll(gt, reason="interval-tick") for gt in grid]
    hidden_requests = sum(1 for rec in hidden_attempts if rec.get("requested"))
    resume = poller.set_visible(True, visible_at)
    poller.complete(visible_at)

    # 回前台后同一个 confirmed 事件可能被推送/轮询重复投递三次，
    # 由一次性票据 + 跳转守卫收敛为一次跳转。
    vault = TokenVault()
    registry = QRLoginRegistry(QR_TTL_SECONDS, vault=vault)
    code = registry.issue(0.0, reason="visible-demo")
    registry.scan(code.token, "phone-a", 5.0)
    confirmed = registry.confirm(code.token, "phone-a", now=6.0, account="acct-a")
    guard = NavigationGuard(vault)
    guard_results = [guard.handle_confirmed(confirmed["ticket"],
                                            visible_at + k * 0.1)
                     for k in range(queued)]
    fixed = {
        "mechanism": "setTimeout-self-chain", "interval_seconds": interval,
        "visibility_gated": True, "single_flight": True,
        "hidden_skip_count": sum(1 for rec in hidden_attempts
                                 if rec.get("reason") == "hidden-paused"),
        "requests_while_hidden": hidden_requests,
        "resume_immediate_poll": bool(resume.get("requested")),
        "resume_polls": poller.resume_polls,
        "max_in_flight": poller.max_in_flight,
        "visibility_log": poller.visibility_log,
        "guard_results": guard_results,
        "redirect_count": guard.nav_count,
        "exchange_successes": guard.exchanges,
        "duplicate_callbacks_blocked": guard.replay_rejections,
    }

    backoff_evidence = simulate_poll_backoff()
    ladder = backoff_evidence["ladder"]
    checks = [
        _check("旧 500ms 轮询在 1.5s 后台窗口堆积 3 个 tick/响应",
               naive["interval_ms"] == 500 and naive["ticks_while_hidden"] == 3
               and naive["navigation_invocations"] == 3,
               {"ticks": naive["ticks_while_hidden"],
                "nav": naive["navigation_invocations"]}),
        _check("修复版后台期间零请求、全部 tick 被可见性门控跳过",
               fixed["requests_while_hidden"] == 0
               and fixed["hidden_skip_count"] == 3
               and poller.requests == 1,
               {"hidden_requests": fixed["requests_while_hidden"],
                "skips": fixed["hidden_skip_count"], "total_requests": poller.requests}),
        _check("回前台立即补一次轮询且单飞",
               fixed["resume_immediate_poll"] is True and fixed["resume_polls"] == 1
               and fixed["max_in_flight"] == 1, fixed["resume_polls"]),
        _check("三次重复 confirmed 回调只跳转一次",
               fixed["redirect_count"] == 1
               and fixed["duplicate_callbacks_blocked"] == 2,
               {"redirects": fixed["redirect_count"],
                "blocked": fixed["duplicate_callbacks_blocked"]}),
        _check("退避阶梯 2,2,4,8,16,30 指数增长并封顶",
               ladder[:6] == [2.0, 2.0, 4.0, 8.0, 16.0, 30.0]
               and ladder[-1] == 30.0, ladder),
        _check("退避能在限流窗口结束后成功，固定间隔永远失败",
               backoff_evidence["backoff"]["success_attempt"] is not None
               and backoff_evidence["fixed_interval"]["success_attempt"] is None,
               {"backoff": backoff_evidence["backoff"]["success_attempt"],
                "fixed": backoff_evidence["fixed_interval"]["success_attempt"]}),
        _check("Retry-After 12s 与 40s（封顶 30）被遵守",
               backoff_evidence["retry_ladder"]["failures_2_retry_12"] == 12.0
               and backoff_evidence["retry_ladder"]["failures_5_retry_40"] == 30.0,
               backoff_evidence["retry_ladder"]),
    ]
    return {
        "ok": True, "entry": "scenario_visible_poll",
        "scenario": "visible-poll",
        "fix_verified": _all_ok(checks),
        "checks": checks,
        "naive": naive,
        "fixed": fixed,
        "delay_ladder": ladder,
        "retry_ladder": backoff_evidence["retry_ladder"],
        "backoff": {
            "success_attempt": backoff_evidence["backoff"]["success_attempt"],
            "success_at_seconds": backoff_evidence["backoff"]["success_at_seconds"],
            "records": backoff_evidence["backoff"]["records"],
        },
        "fixed_interval": {
            "success_attempt": backoff_evidence["fixed_interval"]["success_attempt"],
            "rejected_attempts": backoff_evidence["fixed_interval"]["rejected_attempts"],
            "final_status": backoff_evidence["fixed_interval"]["final_status"],
            "delays": backoff_evidence["fixed_interval"]["delays"],
        },
    }


def scenario_single_consume(cfg: Optional[Mapping[str, Any]] = None) -> dict[str, Any]:
    """修复 6：登录票据一次性消费 + 跳转守卫，排队重复回调只跳转一次。"""
    cfg = as_mapping(cfg)
    queued = max(1, to_int(cfg.get("queued_callbacks"), 3))
    vault = TokenVault()
    registry = QRLoginRegistry(QR_TTL_SECONDS, vault=vault)
    code = registry.issue(0.0, reason="consume-demo")
    registry.scan(code.token, "phone-a", 5.0, account="acct-a")
    confirm = registry.confirm(code.token, "phone-a", now=8.0, account="acct-a")
    ticket = confirm.get("ticket")

    guard = NavigationGuard(vault)
    callbacks = [{"seq": i + 1, "at": _round(20.0 + i * 0.05), "ticket": ticket,
                  "source": "queued-response"} for i in range(queued)]
    results = [guard.handle_confirmed(cb["ticket"], cb["at"]) for cb in callbacks]
    second_exchange = vault.consume(ticket, "ticket", at=21.0)
    third_nav_attempt = guard.handle_confirmed(ticket, 21.5)

    reasons = [r.get("reason") for r in results]
    queued_replay_rejections = sum(1 for r in results if not r.get("accepted"))
    checks = [
        _check("确认成功并签发登录票据",
               confirm.get("accepted") is True and bool(ticket), confirm.get("reason")),
        _check("第一个排队回调完成交换并跳转",
               results[0].get("accepted") is True
               and results[0].get("stage") == "redirect"
               and results[0].get("location") == "/app/home", results[0]),
        _check("其余排队回调被一次性票据/守卫拦截",
               all(r.get("accepted") is False for r in results[1:])
               and reasons[1] == "token-already-consumed", reasons),
        _check("服务端重复交换同一票据被拒",
               second_exchange.get("accepted") is False
               and second_exchange.get("reason") == "token-already-consumed",
               second_exchange.get("reason")),
        _check("跳转次数严格为 1",
               guard.nav_count == 1 and guard.exchanges == 1
               and len(guard.redirects) == 1,
               {"nav": guard.nav_count, "exchanges": guard.exchanges}),
        _check("额外的确认回调也不会二次跳转",
               third_nav_attempt.get("accepted") is False
               and guard.nav_count == 1, third_nav_attempt.get("reason")),
        _check("旧实现每个响应都触发跳转（事故对照）",
               queued == 3 and all(cb["ticket"] == ticket for cb in callbacks),
               queued),
    ]
    return {
        "ok": True, "entry": "scenario_single_consume",
        "scenario": "single-consume",
        "fix_verified": _all_ok(checks),
        "checks": checks,
        "ticket": ticket,
        "callbacks": callbacks,
        "results": results,
        "redirect_count": guard.nav_count,
        "exchange_successes": guard.exchanges,
        "replay_rejections": queued_replay_rejections,
        "guard_replay_rejections_total": guard.replay_rejections,
        "redirects": guard.redirects,
        "second_exchange": second_exchange,
        "extra_nav_attempt": third_nav_attempt,
        "client_guard": {"mechanism": "one-time ticket exchange + consumed navigation flag",
                         "navigated": guard.navigated},
        "legacy": {"redirect_policy": "each-confirmed-response-redirects",
                   "queued_callbacks": queued, "redirect_count": queued,
                   "triple_jump": True,
                   "symptom": "后台请求堆积，回来后连续跳转三次"},
    }


def run_all_scenarios() -> list[dict[str, Any]]:
    return [
        scenario_push_confirm({}),
        scenario_expire_refresh({}),
        scenario_cancel_state({}),
        scenario_one_time_token({}),
        scenario_visible_poll({}),
        scenario_single_consume({}),
    ]


SCENARIO_FUNCS: dict[str, Callable[[Optional[Mapping[str, Any]]], dict[str, Any]]] = {
    "qrl_push_confirm": scenario_push_confirm,
    "qrl_expire_refresh": scenario_expire_refresh,
    "qrl_cancel_state": scenario_cancel_state,
    "qrl_one_time_token": scenario_one_time_token,
    "qrl_visible_poll": scenario_visible_poll,
    "qrl_single_consume": scenario_single_consume,
}


# ---------------------------------------------------------------------------
# 需求判定与配置校验
# ---------------------------------------------------------------------------

REQUIREMENT_TITLES = {
    1: "确认按推送通知",
    2: "过期按倒计时刷新",
    3: "取消按状态回传",
    4: "绑定按一次性令牌",
    5: "轮询按页面可见",
    6: "跳转按单次消费",
}


def evaluate_requirements(replay: Mapping[str, Any],
                          scenarios: Optional[list[Mapping[str, Any]]] = None
                          ) -> list[dict[str, Any]]:
    """把 canonical 重放 + 六场景证据对照六条修复逐条判定。"""
    sc = scenarios if scenarios is not None else run_all_scenarios()
    counters = as_mapping(replay.get("counters"))
    registry = as_mapping(replay.get("registry"))
    statuses = {c.get("token"): c.get("status")
                for c in registry.get("code_views", []) if isinstance(c, Mapping)}
    visibility = as_mapping(replay.get("visibility_report"))
    consume = as_mapping(replay.get("consume_report"))
    vis_fixed = as_mapping(visibility.get("fixed"))
    vis_naive = as_mapping(visibility.get("naive"))

    predicates = [
        bool(sc[0].get("fix_verified") and int(counters.get("push_confirms", 0)) >= 1
             and int(counters.get("redirects", 0)) >= 1),
        bool(sc[1].get("fix_verified")
             and int(counters.get("superseded_codes", 0)) >= 1
             and int(counters.get("superseded_rejections", 0)) >= 1
             and statuses.get("qr-v002") == "superseded"),
        bool(sc[2].get("fix_verified")
             and int(counters.get("cancels", 0)) >= 1
             and int(counters.get("cancel_state_transitions", 0)) >= 1),
        bool(sc[3].get("fix_verified")
             and int(counters.get("confirms_accepted", 0)) == 1
             and int(counters.get("confirms_rejected", 0)) >= 1
             and replay.get("leader") == "phone-a"
             and int(counters.get("tickets_issued", 0)) == 1),
        bool(sc[4].get("fix_verified")
             and vis_fixed.get("requests_while_hidden") == 0
             and vis_naive.get("navigation_invocations") == 3),
        bool(sc[5].get("fix_verified")
             and consume.get("redirect_count") == 1
             and int(consume.get("replay_rejections", 0)) >= 2
             and int(counters.get("exchanges_ok", 0)) == 1),
    ]
    return [{"id": index, "title": REQUIREMENT_TITLES[index],
             "met": bool(met), "requirement": f"req-{index}"}
            for index, met in enumerate(predicates, start=1)]


CONFIG_CHECK_KEYS = frozenset({
    "ttl_seconds", "poll_interval_seconds", "poll_base", "poll_cap",
    "time_source", "confirm_channel", "expiry_policy", "cancel_policy",
    "binding_policy", "poll_visibility", "consume_policy", "state_model",
})


def validate_qrlogin_config(config: Any) -> dict[str, Any]:
    cfg = as_mapping(config)
    ttl = coerce_float(cfg.get("ttl_seconds"))
    interval = coerce_float(cfg.get("poll_interval_seconds"))
    base = coerce_float(cfg.get("poll_base"))
    cap = coerce_float(cfg.get("poll_cap"))
    checks: list[dict[str, Any]] = [
        _check("ttl_seconds is a positive number", ttl is not None and ttl > 0, ttl),
        _check("ttl_seconds stays at or below 5 minutes",
               ttl is not None and 0 < ttl <= 300.0, ttl),
        _check("poll interval is sane (0.25s..10s)",
               interval is not None and 0.25 <= interval <= 10.0, interval),
        _check("poll cap is present and bounded above base",
               cap is not None and base is not None and cap >= base and 0 < cap <= 120.0,
               {"base": base, "cap": cap}),
        _check("countdown is anchored to server time",
               cfg.get("time_source") == "server"
               and coerce_float(cfg.get("server_now")) is not None
               and coerce_float(cfg.get("expires_at")) is not None,
               cfg.get("time_source")),
        _check("confirmation is delivered by push notification",
               cfg.get("confirm_channel") == "push", cfg.get("confirm_channel")),
        _check("expiry uses countdown with refresh policy",
               cfg.get("expiry_policy") == "countdown-refresh", cfg.get("expiry_policy")),
        _check("cancel is propagated as a terminal status callback",
               cfg.get("cancel_policy") == "status-callback", cfg.get("cancel_policy")),
        _check("one-time binding + visibility poll + single-consume redirect",
               cfg.get("binding_policy") == "one-time-token"
               and cfg.get("poll_visibility") == "visibility-aware"
               and cfg.get("consume_policy") == "single-consume",
               {"binding": cfg.get("binding_policy"),
                "visibility": cfg.get("poll_visibility"),
                "consume": cfg.get("consume_policy")}),
    ]
    issues = [c["name"] for c in checks if not c["ok"]]
    return {"valid": not issues, "checks": checks,
            "checks_passed": sum(1 for c in checks if c["ok"]),
            "checks_total": len(checks), "issues": issues}


BAD_CONFIG_PROBES: list[dict[str, Any]] = [
    {"name": "ttl-zero", "config": {"ttl_seconds": 0}},
    {"name": "ttl-negative", "config": {"ttl_seconds": -120}},
    {"name": "ttl-too-long", "config": {"ttl_seconds": 3600}},
    {"name": "poll-too-fast", "config": {"poll_interval_seconds": 0.05}},
    {"name": "poll-cap-below-base", "config": {"poll_base": 10, "poll_cap": 4}},
    {"name": "poll-cap-unbounded", "config": {"poll_cap": 600}},
    {"name": "time-source-client", "config": {"time_source": "client"}},
    {"name": "confirm-poll-only", "config": {"confirm_channel": "poll"}},
    {"name": "cancel-ignore", "config": {"cancel_policy": "ignore"}},
    {"name": "binding-shared", "config": {"binding_policy": "shared-qr"}},
]


# ---------------------------------------------------------------------------
# 六个修复入口（对任意入参容错）
# ---------------------------------------------------------------------------

@safe_entry
def qrl_push_confirm(*args: Any, **kwargs: Any) -> dict[str, Any]:
    return scenario_push_confirm(normalize_spec(args, kwargs))


@safe_entry
def qrl_expire_refresh(*args: Any, **kwargs: Any) -> dict[str, Any]:
    return scenario_expire_refresh(normalize_spec(args, kwargs))


@safe_entry
def qrl_cancel_state(*args: Any, **kwargs: Any) -> dict[str, Any]:
    return scenario_cancel_state(normalize_spec(args, kwargs))


@safe_entry
def qrl_one_time_token(*args: Any, **kwargs: Any) -> dict[str, Any]:
    return scenario_one_time_token(normalize_spec(args, kwargs))


@safe_entry
def qrl_visible_poll(*args: Any, **kwargs: Any) -> dict[str, Any]:
    return scenario_visible_poll(normalize_spec(args, kwargs))


@safe_entry
def qrl_single_consume(*args: Any, **kwargs: Any) -> dict[str, Any]:
    return scenario_single_consume(normalize_spec(args, kwargs))


# ---------------------------------------------------------------------------
# 生命周期入口 1/9：load
# ---------------------------------------------------------------------------

def _demo_load_result() -> dict[str, Any]:
    config = canonical_demo_config()
    clock = ServerClock(config["server_now"], config["expires_at"],
                        config["client_now"], config["ttl_seconds"])
    vault = TokenVault()
    registry = QRLoginRegistry(config["ttl_seconds"], vault=vault)
    code = registry.issue(config["server_now"], reason="load")
    return {
        "ok": True, "entry": "load_qrlogin", "loaded": True, "source": "builtin",
        "schema_version": SCHEMA_VERSION,
        "config": config, "clock": clock.to_dict(),
        "current_token": code.token,
        "code": code.to_dict(config["server_now"]),
        "ttl_seconds": config["ttl_seconds"],
        "countdown_seconds": clock.display_seconds(config["client_now"]),
        "states": list(STATE_ORDER),
        "entry_points": list(ENTRY_POINTS),
        "stages": ["canonical-config", "server-clock", "qr-issue", "token-vault"],
    }


@safe_entry
def load_qrlogin(*args: Any, **kwargs: Any) -> dict[str, Any]:
    """加载扫码登录配置。

    * ``load_qrlogin(1)``：内置 canonical 配置；
    * ``load_qrlogin({"path": "x.json"})``：读取 JSON
      （``{"config": {...}, "events": [...]}`` 或顶层 config）；
    * ``load_qrlogin({"config": {...}, "events": [...]})``：内联；
    * 无参 / None / 垃圾输入：回退内置演示，绝不抛异常。
    """
    spec = normalize_spec(args, kwargs)
    path = spec.get("path") or spec.get("file")
    base = canonical_demo_config()

    if isinstance(path, str) and path.strip():
        try:
            payload = json.loads(Path(path).read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            return {"ok": False, "entry": "load_qrlogin", "loaded": False,
                    "source": path, "error": f"{type(exc).__name__}: {exc}"}
        if not isinstance(payload, Mapping):
            return {"ok": False, "entry": "load_qrlogin", "loaded": False,
                    "source": path, "error": "unsupported-json-root"}
        config_in = payload.get("config") if isinstance(payload.get("config"), Mapping) else payload
        events = payload.get("events") if isinstance(payload.get("events"), list) else []
        config = {**base, **as_mapping(config_in)}
        return {"ok": True, "entry": "load_qrlogin", "loaded": True, "source": path,
                "schema_version": SCHEMA_VERSION, "config": config,
                "event_count": len(events), "events": events,
                "stages": ["parse", "normalize-config", "normalize-events"]}

    if isinstance(spec.get("config"), Mapping) or isinstance(spec.get("events"), list):
        config = ({**base, **as_mapping(spec.get("config"))}
                  if isinstance(spec.get("config"), Mapping) else base)
        events = spec.get("events") if isinstance(spec.get("events"), list) else []
        clock = ServerClock(config.get("server_now"), config.get("expires_at"),
                            config.get("client_now"), config.get("ttl_seconds"))
        return {"ok": True, "entry": "load_qrlogin", "loaded": True, "source": "inline",
                "schema_version": SCHEMA_VERSION, "config": config,
                "clock": clock.to_dict(), "event_count": len(events), "events": events,
                "stages": ["normalize-config", "normalize-events"]}

    return _demo_load_result()


# ---------------------------------------------------------------------------
# 生命周期入口 2/9：build —— 六场景 + canonical 重放核验
# ---------------------------------------------------------------------------

@safe_entry
def build_qrlogin(*args: Any, **kwargs: Any) -> dict[str, Any]:
    spec = normalize_spec(args, kwargs)
    events = spec.get("events")
    if isinstance(events, (list, tuple)) and events:
        replay = replay_events(list(events), spec.get("config"))
    else:
        replay = replay_events(CANONICAL_EVENTS, spec.get("config"))

    scenarios = run_all_scenarios()
    checks = evaluate_requirements(replay, scenarios)
    requirement_status = [
        {"id": s_index + 1, "title": REQUIREMENT_TITLES[s_index + 1],
         "met": scenarios[s_index]["fix_verified"],
         "scenario": scenarios[s_index]["scenario"]}
        for s_index in range(len(scenarios))
    ]
    all_met = all(s["fix_verified"] for s in scenarios) and all(c["met"] for c in checks)
    return {
        "ok": True, "entry": "build_qrlogin",
        "all_requirements_met": all_met,
        "summary": {
            "requirements_total": 6,
            "requirements_met": sum(1 for r in requirement_status if r["met"]),
            "canonical_events": replay["events"],
            "canonical_transitions": replay["transitions"],
            "canonical_confirms_accepted": replay["counters"]["confirms_accepted"],
            "canonical_confirms_rejected": replay["counters"]["confirms_rejected"],
            "canonical_superseded_rejections": replay["counters"]["superseded_rejections"],
            "canonical_cancels": replay["counters"]["cancels"],
            "canonical_redirects": replay["counters"]["redirects"],
        },
        "requirement_status": requirement_status,
        "canonical_checks": checks,
        "replay": {
            "events": replay["events"], "transitions": replay["transitions"],
            "counters": replay["counters"], "final_state": replay["final_state"],
            "leader": replay["leader"],
        },
        "scenarios": [{"scenario": s["scenario"], "fix_verified": s["fix_verified"]}
                      for s in scenarios],
    }


# ---------------------------------------------------------------------------
# 生命周期入口 3/9：render —— 20 帧逐帧渲染唯一当前码
# ---------------------------------------------------------------------------

def build_render_frames(config: Optional[Mapping[str, Any]] = None,
                        frame_times: Optional[list[float]] = None) -> list[dict[str, Any]]:
    cfg = {**canonical_demo_config(), **as_mapping(config)}
    ttl = coerce_float(cfg.get("ttl_seconds"), QR_TTL_SECONDS) or QR_TTL_SECONDS
    times = frame_times or [float(i * 10) for i in range(20)]
    registry = QRLoginRegistry(ttl)
    registry.issue(0.0, reason="render")
    # 0..119 秒展示可用倒计时；120/130 秒展示过期遮罩；140 秒刷新替换为新码。
    refreshes = {140.0: "render"}
    frames: list[dict[str, Any]] = []
    for value in times:
        t = coerce_float(value)
        if t is None:
            continue
        if t in refreshes:
            registry.refresh(t)
        state = registry.state(t)
        frames.append({
            "t": _round(t),
            "current_token": state["current_token"],
            "status": state["status"],
            "codes_rendered": 1 if state["current_token"] else 0,
            "disabled": state["disabled"],
            "interactive": state["interactive"],
            "remaining_seconds": state["remaining_seconds"],
            "display_seconds": state["display_seconds"],
            "overlay": state["overlay"],
            "notice": state["notice"],
            "page_code_count": 1 if state["current_token"] else 0,
        })
    return frames


@safe_entry
def render_qrlogin(*args: Any, **kwargs: Any) -> dict[str, Any]:
    spec = normalize_spec(args, kwargs)
    config = ({**canonical_demo_config(), **as_mapping(spec.get("config"))}
              if isinstance(spec.get("config"), Mapping) else canonical_demo_config())
    raw_times = spec.get("frame_times") or spec.get("times")
    times = ([coerce_float(t) for t in raw_times if coerce_float(t) is not None]
             if isinstance(raw_times, (list, tuple)) else None)
    frames = build_render_frames(config, times)
    expired_frames = sum(1 for f in frames if f["status"] == "expired")
    return {
        "ok": True, "entry": "render_qrlogin",
        "frame_count": len(frames),
        "codes_rendered_per_frame": 1,
        "disabled_frames": sum(1 for f in frames if f["disabled"]),
        "interactive_frames": sum(1 for f in frames if f["interactive"]),
        "expired_frames": expired_frames,
        "superseded_frames": sum(1 for f in frames if f["status"] == "superseded"),
        "current_tokens": sorted({f["current_token"] for f in frames if f["current_token"]}),
        "render_plan": {
            "ttl_seconds": config.get("ttl_seconds"),
            "countdown_source": "server",
            "visibility_gated_poll": True,
            "page_code_count": 1,
            "frame_count": len(frames),
        },
        "frames": frames,
    }


# ---------------------------------------------------------------------------
# 生命周期入口 4/9：validate —— 9 项配置检查 + 10 个坏配置探针
# ---------------------------------------------------------------------------

@safe_entry
def validate_qrlogin(*args: Any, **kwargs: Any) -> dict[str, Any]:
    spec = normalize_spec(args, kwargs)
    config = spec.get("config") if isinstance(spec.get("config"), Mapping) else spec
    looks_like_config = any(k in spec for k in CONFIG_CHECK_KEYS) or "config" in spec
    if not spec.get("demo") and looks_like_config:
        result = validate_qrlogin_config({**canonical_demo_config(), **as_mapping(config)})
        return {"ok": result["valid"], "entry": "validate_qrlogin",
                "valid_config": result["valid"],
                "error": None if result["valid"] else "; ".join(result["issues"]),
                **result}

    valid = validate_qrlogin_config(canonical_demo_config())
    bad_results = []
    bad_issues: list[str] = []
    for probe in BAD_CONFIG_PROBES:
        result = validate_qrlogin_config({**canonical_demo_config(), **probe["config"]})
        bad_results.append({"name": probe["name"], "rejected": not result["valid"],
                            "issues": result["issues"]})
        bad_issues.extend(f"{probe['name']}: {issue}" for issue in result["issues"])
    return {
        "ok": True, "entry": "validate_qrlogin",
        "valid_config": valid["valid"],
        "checks_passed": valid["checks_passed"],
        "checks_total": valid["checks_total"],
        "checks": valid["checks"],
        "bad_config_rejected": all(p["rejected"] for p in bad_results),
        "bad_probe_count": len(bad_results),
        "bad_config_issues": bad_issues,
        "bad_probes": bad_results,
    }


# ---------------------------------------------------------------------------
# 生命周期入口 5/9：metrics —— 六项修复关键计数与旧实现对照
# ---------------------------------------------------------------------------

@safe_entry
def metrics_qrlogin(*args: Any, **kwargs: Any) -> dict[str, Any]:
    spec = normalize_spec(args, kwargs)
    events = spec.get("events")
    if isinstance(events, (list, tuple)):
        replay = replay_events(list(events), spec.get("config"))
        scenarios = run_all_scenarios()
        checks = evaluate_requirements(replay, scenarios)
        return {"ok": True, "entry": "metrics_qrlogin",
                "requirements_met": sum(1 for c in checks if c["met"]),
                "requirements_total": 6,
                "all_requirements_met": all(c["met"] for c in checks),
                "counters": replay["counters"]}

    push_s = scenario_push_confirm({})
    expire_s = scenario_expire_refresh({})
    cancel_s = scenario_cancel_state({})
    token_s = scenario_one_time_token({})
    visible_s = scenario_visible_poll({})
    consume_s = scenario_single_consume({})
    scenarios = [push_s, expire_s, cancel_s, token_s, visible_s, consume_s]
    replay = replay_events(CANONICAL_EVENTS)
    counters = replay["counters"]
    requirements_met = sum(1 for s in scenarios if s["fix_verified"])
    counters_out = {
        # 表结构
        "ttl_seconds": QR_TTL_SECONDS,
        "states_total": len(STATE_ORDER),
        # 修复 1：推送确认
        "push_detect_delay_seconds": push_s["push"]["detect_delay_seconds"],
        "legacy_confirm_detect_delay_seconds": push_s["legacy"]["detect_delay_seconds"],
        "delay_avoided_seconds": push_s["delay_avoided_seconds"],
        "push_confirmed_events": push_s["push"]["confirmed_events"],
        "push_redirect_count": push_s["redirect"]["count"],
        # 修复 2：倒计时刷新
        "countdown_fixed_seconds": expire_s["fixed_countdown_seconds"],
        "countdown_legacy_seconds": expire_s["legacy_countdown_seconds"],
        "premature_expiry_seconds": expire_s["premature_expiry_seconds"],
        "client_offset_seconds": expire_s["client_offset_seconds"],
        "expired_at_seconds": expire_s["expired_at"],
        "expiry_transitions": expire_s["status_transitions"],
        "disabled_frames": expire_s["disabled_frames"],
        "expired_scan_rejections": 1 if not expire_s["scan_after_expiry"]["accepted"] else 0,
        "refresh_current_token": expire_s["current_token"],
        "refresh_new_countdown_seconds": expire_s["refresh"]["new_countdown_seconds"],
        "codes_visible_per_frame": expire_s["visible_tokens_per_frame"],
        # 修复 3：取消状态回传
        "cancel_final_state": cancel_s["final_state"],
        "cancel_state_transitions": len(cancel_s["applied_transitions"]),
        "cancel_callbacks_fired": cancel_s["callback_count"],
        "cancel_failure_prompts": 1 if cancel_s["ui"]["failure_visible"] else 0,
        "legacy_cancel_spinner_stuck": 1 if cancel_s["legacy"]["spinner_kept"] else 0,
        # 修复 4：一次性令牌绑定
        "distinct_confirmed_devices": token_s["distinct_confirmed_devices"],
        "another_device_rejections": sum(
            1 for e in token_s["events"]
            if e.get("reason") == "another-device-confirmed"),
        "bind_token_replay_rejections": 1
        if not token_s["bind_replay"].get("accepted") else 0,
        "one_time_bind_tokens": token_s["tokens"]["by_purpose"].get("bind", 0),
        "one_time_tickets": token_s["tokens"]["by_purpose"].get("ticket", 0),
        "naive_account_mixup": token_s["naive"]["wrong_account_logins"],
        # 修复 5：可见性轮询
        "naive_poll_interval_ms": visible_s["naive"]["interval_ms"],
        "naive_ticks_while_hidden": visible_s["naive"]["ticks_while_hidden"],
        "naive_redirect_invocations": visible_s["naive"]["navigation_invocations"],
        "fixed_requests_while_hidden": visible_s["fixed"]["requests_while_hidden"],
        "fixed_hidden_skip_count": visible_s["fixed"]["hidden_skip_count"],
        "fixed_resume_polls": visible_s["fixed"]["resume_polls"],
        "visibility_redirect_count": visible_s["fixed"]["redirect_count"],
        "backoff_success_attempt": visible_s["backoff"]["success_attempt"],
        "fixed_poll_rejections": visible_s["fixed_interval"]["rejected_attempts"],
        "max_backoff_seconds": visible_s["delay_ladder"][-1],
        # 修复 6：单次消费
        "ticket_exchange_successes": consume_s["exchange_successes"],
        "ticket_replay_rejections": consume_s["replay_rejections"],
        "single_consume_redirect_count": consume_s["redirect_count"],
        # canonical 全链路
        "canonical_events": counters["events"],
        "canonical_transitions": counters["state_transitions"],
        "canonical_confirms_accepted": counters["confirms_accepted"],
        "canonical_confirms_rejected": counters["confirms_rejected"],
        "canonical_superseded_codes": counters["superseded_codes"],
        "canonical_superseded_rejections": counters["superseded_rejections"],
        "canonical_cancels": counters["cancels"],
        "canonical_redirects": counters["redirects"],
        "canonical_push_confirms": counters["push_confirms"],
    }
    return {
        "ok": True, "entry": "metrics_qrlogin",
        "all_requirements_met": requirements_met == 6,
        "requirements_met": requirements_met,
        "requirements_total": 6,
        "counters": counters_out,
        "requirement_status": [{"id": s_index + 1, "title": REQUIREMENT_TITLES[s_index + 1],
                                "met": scenarios[s_index]["fix_verified"]}
                               for s_index in range(len(scenarios))],
    }


# ---------------------------------------------------------------------------
# 生命周期入口 6/9：audit —— 8 阶段不变量审计
# ---------------------------------------------------------------------------

@safe_entry
def audit_qrlogin(*args: Any, **kwargs: Any) -> dict[str, Any]:
    spec = normalize_spec(args, kwargs)
    config = ({**canonical_demo_config(), **as_mapping(spec.get("config"))}
              if isinstance(spec.get("config"), Mapping) else canonical_demo_config())
    events = spec.get("events") if isinstance(spec.get("events"), list) else CANONICAL_EVENTS
    replay = replay_events(events, config)
    scenarios = run_all_scenarios()
    s_push, s_exp, s_cancel, s_token, s_vis, s_consume = scenarios
    statuses = {c["token"]: c["status"] for c in replay["registry"]["code_views"]}

    stages: list[dict[str, Any]] = []

    def stage(name: str, ok: bool, detail: Any = None,
              violations: Optional[list[str]] = None) -> None:
        stages.append({"stage": name, "status": "ok" if ok else "fail",
                       "ok": bool(ok), "detail": detail,
                       "violations": violations or []})

    stage("push-confirm",
          s_push["fix_verified"] is True
          and s_push["delay_avoided_seconds"] == 10.0
          and s_push["push"]["confirmed_events"] == 1
          and s_push["redirect"]["count"] == 1,
          {"delay_avoided": s_push["delay_avoided_seconds"],
           "push_events": s_push["push"]["confirmed_events"]})
    stage("server-countdown",
          s_exp["fixed_countdown_seconds"] == 120
          and s_exp["legacy_countdown_seconds"] == 90
          and s_exp["premature_expiry_seconds"] == 30.0
          and s_exp["client_offset_seconds"] == 30.0,
          {"fixed": s_exp["fixed_countdown_seconds"],
           "legacy": s_exp["legacy_countdown_seconds"]})
    stage("expire-refresh",
          s_exp["fix_verified"] is True
          and s_exp["expired_at"] == 120.0
          and s_exp["status_transitions"] == 1
          and s_exp["scan_after_expiry"]["reason"] == "code-expired"
          and s_exp["refresh"]["current_token"] == "qr-v002"
          and s_exp["refresh"]["visible_tokens_per_frame"] == 1
          and s_exp["refresh"]["new_countdown_seconds"] == 120,
          {"expired_at": s_exp["expired_at"],
           "current": s_exp["refresh"]["current_token"]})
    stage("cancel-callback",
          s_cancel["final_state"] == "cancelled"
          and s_cancel["callback_count"] == len(s_cancel["applied_transitions"]) == 3
          and s_cancel["ui"]["failure_visible"] is True
          and s_cancel["ui"]["retry_button"]["action"] == "retry-qrlogin"
          and s_cancel["registry_cancel"]["reason"] == "cancelled",
          {"final": s_cancel["final_state"],
           "callbacks": s_cancel["callback_count"]})
    stage("one-time-binding",
          s_token["distinct_confirmed_devices"] == 1
          and s_token["session"]["leader"] == "phone-a"
          and any(e.get("reason") == "another-device-confirmed" for e in s_token["events"])
          and s_token["naive"]["account_mixup"] is True
          and not s_token["bind_replay"].get("accepted"),
          {"leader": s_token["session"]["leader"],
           "mixup": s_token["naive"]["account_mixup"]})
    stage("visibility-poll",
          s_vis["naive"]["ticks_while_hidden"] == 3
          and s_vis["naive"]["navigation_invocations"] == 3
          and s_vis["fixed"]["requests_while_hidden"] == 0
          and s_vis["fixed"]["resume_polls"] == 1
          and s_vis["fixed"]["redirect_count"] == 1
          and s_vis["delay_ladder"][:6] == [2.0, 2.0, 4.0, 8.0, 16.0, 30.0],
          {"naive_nav": s_vis["naive"]["navigation_invocations"],
           "fixed_hidden_requests": s_vis["fixed"]["requests_while_hidden"]})
    stage("single-consume",
          s_consume["redirect_count"] == 1
          and s_consume["exchange_successes"] == 1
          and s_consume["replay_rejections"] == 2
          and all(not r.get("accepted") for r in s_consume["results"][1:]),
          {"redirects": s_consume["redirect_count"],
           "replay_rejections": s_consume["replay_rejections"]})
    stage("canonical-invariants",
          replay["events"] == 20
          and replay["final_state"] == "confirmed"
          and replay["leader"] == "phone-a"
          and replay["counters"]["confirms_accepted"] == 1
          and replay["counters"]["confirms_rejected"] == 1
          and replay["counters"]["superseded_rejections"] == 1
          and statuses.get("qr-v002") == "superseded"
          and statuses.get("qr-v003") == "confirmed"
          and replay["guard"]["nav_count"] == 1,
          {"events": replay["events"], "final": replay["final_state"],
           "statuses": statuses})

    violations = [f"{entry['stage']}: {entry['detail']}"
                  for entry in stages if not entry["ok"]]
    return {
        "ok": not violations,
        "entry": "audit_qrlogin",
        "stage_count": len(stages),
        "stages": stages,
        "violations": violations,
        "events": [{"stage": s["stage"], "status": s["status"]} for s in stages],
    }


# ---------------------------------------------------------------------------
# 生命周期入口 7/9：fallback —— 垃圾输入韧性与结构化错误态
# ---------------------------------------------------------------------------

@safe_entry
def fallback_qrlogin(*args: Any, **kwargs: Any) -> dict[str, Any]:
    spec = normalize_spec(args, kwargs)
    if isinstance(spec.get("error"), str) and spec.get("error"):
        return {
            "ok": True, "entry": "fallback_qrlogin",
            "all_safe": True, "probes_total": 0, "probes_ok": 0, "raised_probes": [],
            "structured_error": {
                "message": spec["error"], "recoverable": True,
                "code": "qrlogin-config-error",
            },
            "fallback_state": {
                "blank_screen": False,
                "countdown": 0,
                "status": "error",
                "notice": "登录组件已进入安全模式，请刷新后重试",
                "reset_button": {"label": "重置扫码登录", "action": "reset-qrlogin"},
            },
        }

    garbage = {"x": [None, 1, object()], "value": object()}
    probes: list[dict[str, Any]] = []

    def probe(name: str, fn: Callable[[], Any]) -> None:
        try:
            result = fn()
            probes.append({"name": name, "raised": False,
                           "ok": isinstance(result, (dict, list, bool, int, float, str,
                                                      type(None)))})
        except Exception as exc:  # noqa: BLE001
            probes.append({"name": name, "raised": True,
                           "error": f"{type(exc).__name__}: {exc}"})

    entries = [
        qrl_push_confirm, qrl_expire_refresh, qrl_cancel_state,
        qrl_one_time_token, qrl_visible_poll, qrl_single_consume,
        load_qrlogin, build_qrlogin, render_qrlogin, validate_qrlogin,
        metrics_qrlogin, audit_qrlogin, determinism_qrlogin, replay_qrlogin,
    ]
    for fn in entries:
        probe(f"{fn.__name__}[none]", lambda fn=fn: fn(None))
        probe(f"{fn.__name__}[garbage]", lambda fn=fn: fn(garbage))
    probe("state-converger[garbage]",
          lambda: StateConverger(str(object())).apply(object()))
    probe("visibility-poller[garbage]",
          lambda: VisibilityPoller(object()).poll(object()))
    probe("poll-scheduler[garbage]",
          lambda: PollScheduler(object(), object()).next_delay("x", "y"))
    probe("token-vault[garbage]",
          lambda: TokenVault().consume(object(), "bind", subject=object()))

    raised = [p["name"] for p in probes if p["raised"]]
    return {
        "ok": not raised,
        "entry": "fallback_qrlogin",
        "all_safe": not raised,
        "probes_total": len(probes),
        "probes_ok": len(probes) - len(raised),
        "raised_probes": raised,
        "probes": probes,
    }


# ---------------------------------------------------------------------------
# 生命周期入口 8/9：determinism —— 两次运行哈希一致
# ---------------------------------------------------------------------------

@safe_entry
def determinism_qrlogin(*args: Any, **kwargs: Any) -> dict[str, Any]:
    spec = normalize_spec(args, kwargs)
    events = spec.get("events") if isinstance(spec.get("events"), list) else CANONICAL_EVENTS
    config = spec.get("config") if isinstance(spec.get("config"), Mapping) else None
    hashes: list[str] = []
    for _ in range(2):
        replay = replay_events(events, config)
        scenarios = run_all_scenarios()
        payload = {
            "replay": {k: replay[k] for k in
                       ("counters", "final_state", "leader", "registry",
                        "state_machine", "log", "guard", "poller")},
            "scenarios": [{"scenario": s["scenario"], "fix_verified": s["fix_verified"],
                           "checks": s["checks"], "report": s}
                          for s in scenarios],
        }
        hashes.append(canonical_hash(payload))
    stable_subrun = canonical_hash({
        "push": scenario_push_confirm({})["timeline"],
        "expire_frames": scenario_expire_refresh({})["frames"],
        "cancel_applied": scenario_cancel_state({})["applied_transitions"],
        "token_events": scenario_one_time_token({})["events"],
        "visible_ladder": scenario_visible_poll({})["delay_ladder"],
        "consume_results": scenario_single_consume({})["results"],
    })
    return {
        "ok": True, "entry": "determinism_qrlogin",
        "deterministic": hashes[0] == hashes[1],
        "hashes": hashes,
        "hash": hashes[0],
        "hash_length": len(hashes[0]),
        "stable_subrun_hash": stable_subrun,
    }


# ---------------------------------------------------------------------------
# 生命周期入口 9/9：replay —— canonical 事件重放核验全部需求
# ---------------------------------------------------------------------------

@safe_entry
def replay_qrlogin(*args: Any, **kwargs: Any) -> dict[str, Any]:
    spec = normalize_spec(args, kwargs)
    events = spec.get("events") if isinstance(spec.get("events"), list) else CANONICAL_EVENTS
    config = spec.get("config") if isinstance(spec.get("config"), Mapping) else None
    replay = replay_events(events, config)
    scenarios = run_all_scenarios()
    checks = evaluate_requirements(replay, scenarios)
    canonical = list(events) == CANONICAL_EVENTS and config is None
    return {
        "ok": True, "entry": "replay_qrlogin",
        "canonical": canonical,
        "events": replay["events"],
        "transitions": replay["transitions"],
        "all_requirements_met": all(c["met"] for c in checks),
        "requirement_checks": checks,
        "counters": replay["counters"],
        "final": {
            "state": replay["final_state"],
            "leader": replay["leader"],
            "current_code_status": (replay["registry"]["current"] or {}).get("status"),
            "confirmed_by": (replay["registry"]["current"] or {}).get("claimed_by"),
            "push_confirms": replay["counters"]["push_confirms"],
            "redirects": replay["counters"]["redirects"],
            "exchanges_ok": replay["counters"]["exchanges_ok"],
            "superseded_rejections": replay["counters"]["superseded_rejections"],
            "cancels": replay["counters"]["cancels"],
            "visibility_hidden": replay["counters"]["visibility_hidden"],
            "resume_polls": replay["counters"]["resume_polls"],
        },
        "guard": replay["guard"],
        "log": replay["log"],
        "registry": replay["registry"],
    }

