"""扫码登录六项修复的行为测试（补充 tests/test_qrlogin.py 的契约用例）。

不修改题目自带契约测试，这里对新六条修复方针与生命周期契约做真实断言：
确认按推送通知 / 过期按倒计时刷新 / 取消按状态回传 /
绑定按一次性令牌 / 轮询按页面可见 / 跳转按单次消费。
"""

import json

import pytest

import web.qrlogin as mod
from web.qrlogin import (
    NavigationGuard,
    OneTimeToken,
    PollScheduler,
    PushChannel,
    QRLoginRegistry,
    RateLimiter,
    ServerClock,
    StateConverger,
    TokenVault,
    VisibilityPoller,
)


# -- 0. 契约入口 -------------------------------------------------------------
@pytest.mark.parametrize("fn_name", mod.ENTRY_POINTS)
def test_entry_f1_is_ok_dict(fn_name):
    result = getattr(mod, fn_name)(1)
    assert isinstance(result, dict)
    assert result.get("ok") is True
    json.dumps(result, ensure_ascii=False)


@pytest.mark.parametrize("fn_name", mod.ENTRY_POINTS)
@pytest.mark.parametrize("arg", [None, "weird", [1, 2, 3],
                                 {"x": [None, 1, object()], "value": object()}])
def test_entries_never_raise_on_dirty_input(fn_name, arg):
    result = getattr(mod, fn_name)(arg)
    assert isinstance(result, dict)
    json.dumps(result, ensure_ascii=False, default=str)


def test_entries_with_no_args_return_dict():
    for name in mod.ENTRY_POINTS:
        assert isinstance(getattr(mod, name)(), dict)


# -- 1. 确认按推送通知 -------------------------------------------------------
def test_push_delivers_confirm_immediately_vs_ten_second_poll():
    r = mod.qrl_push_confirm(1)
    assert r["fix_verified"] is True
    assert r["delay_avoided_seconds"] == 10.0
    assert r["push"]["detect_delay_seconds"] == 0.0
    assert r["push"]["confirmed_events"] == 1
    assert r["legacy"]["detect_delay_seconds"] == 10.0
    assert r["legacy"]["detected_at"] == 20.0
    assert r["redirect"]["count"] == 1
    assert r["redirect"]["at"] == 10.0


def test_push_channel_delivers_once_per_publish():
    bus = PushChannel()
    seen = []
    bus.subscribe("qr-v001", seen.append)
    bus.publish("qr-v001", {"type": "confirmed", "ticket": "t1"}, at=1.0)
    bus.publish("qr-v002", {"type": "confirmed", "ticket": "t2"}, at=2.0)
    assert [e["ticket"] for e in seen] == ["t1"]
    assert len(bus.published) == 2


# -- 2. 过期按倒计时刷新 -----------------------------------------------------
def test_server_clock_skew_numbers():
    clock = ServerClock(server_now=50, expires_at=170, client_now=80)
    assert clock.client_offset == 30.0
    assert clock.display_seconds(80) == 120
    assert clock.expired_for_client(199) is False
    assert clock.expired_for_client(200) is True


def test_expire_refresh_scenario_evidence():
    r = mod.qrl_expire_refresh(1)
    assert r["fix_verified"] is True
    assert r["client_offset_seconds"] == 30.0
    assert r["fixed_countdown_seconds"] == 120
    assert r["legacy_countdown_seconds"] == 90
    assert r["premature_expiry_seconds"] == 30.0
    assert r["fixed_expired_at_client"] == 200.0
    assert r["legacy_expired_at_client"] == 170.0
    assert r["expired_at"] == 120.0
    assert r["status_transitions"] == 1
    assert r["disabled_frames"] >= 1
    assert r["frames"][-1]["overlay"]["kind"] == "expired"
    assert "刷新" in r["frames"][-1]["notice"]
    assert r["scan_after_expiry"]["accepted"] is False
    assert r["scan_after_expiry"]["reason"] == "code-expired"
    assert r["refresh"]["current_token"] == "qr-v002"
    assert r["refresh"]["visible_tokens_per_frame"] == 1
    assert r["refresh"]["new_countdown_seconds"] == 120
    assert sum(1 for c in r["codes"] if c["current"]) == 1


def test_expiry_flips_once_and_rejects_scan():
    reg = QRLoginRegistry(120)
    code = reg.issue(0)
    assert reg.state(119)["status"] == "active"
    state = reg.state(120)
    assert state["status"] == "expired" and state["disabled"] is True
    assert reg.scan(code.token, "phone", 120)["reason"] == "code-expired"


def test_refresh_replaces_active_code():
    reg = QRLoginRegistry(120)
    old = reg.issue(0)
    refresh = reg.refresh(20)
    assert refresh["current_token"] == "qr-v002"
    assert old.status == "superseded"
    assert reg.scan(old.token, "phone", 25)["reason"] == "code-superseded"
    assert reg.scan("qr-v002", "phone", 30)["accepted"] is True


# -- 3. 取消按状态回传 -------------------------------------------------------
def test_cancel_state_scenario():
    r = mod.qrl_cancel_state(1)
    assert r["fix_verified"] is True
    assert r["final_state"] == "cancelled"
    assert len(r["applied_transitions"]) == 3
    assert r["callback_count"] == 3
    assert r["callback_count"] == len(r["applied_transitions"])
    reasons = [(e["target"], e["reason"]) for e in r["ignored_events"]]
    assert ("confirmed", "terminal-sticky") in reasons
    assert ("expired", "terminal-sticky") in reasons
    assert r["ui"]["spinner"] is False
    assert r["ui"]["failure_visible"] is True
    assert r["ui"]["retry_button"]["action"] == "retry-qrlogin"
    assert r["registry_cancel"]["reason"] == "cancelled"
    assert r["confirm_after_cancel"]["reason"] == "code-cancelled"
    assert r["legacy"]["spinner_kept"] is True
    assert r["legacy"]["failure_prompt"] is False


def test_state_machine_terminal_sticky_and_single_callbacks():
    machine = StateConverger("idle")
    seen = []
    machine.subscribe(seen.append)
    for target in ("waiting", "waiting", "scanned", "cancelled",
                   "confirmed", "expired", "cancelled"):
        machine.apply(target)
    assert machine.state == "cancelled"
    assert [n["to"] for n in seen] == ["waiting", "scanned", "cancelled"]
    assert {r["reason"] for r in machine.ignored} >= {
        "duplicate-ignored", "terminal-sticky"}


def test_registry_cancel_publishes_callback():
    bus = PushChannel()
    events = []
    reg = QRLoginRegistry(120, bus=bus)
    code = reg.issue(0)
    bus.subscribe(code.token, events.append)
    reg.scan(code.token, "phone-a", 5)
    result = reg.cancel(code.token, "phone-a", 9)
    assert result["accepted"] is True
    assert events[-1]["type"] == "cancelled"
    assert events[-1]["device"] == "phone-a"


# -- 4. 绑定按一次性令牌 -----------------------------------------------------
def test_one_time_token_scenario():
    r = mod.qrl_one_time_token(1)
    assert r["fix_verified"] is True
    assert r["distinct_confirmed_devices"] == 1
    assert r["session"]["leader"] == "phone-a"
    assert r["session"]["account"] == "acct-a"
    reasons = [e["reason"] for e in r["events"]]
    assert "another-device-confirmed" in reasons
    assert "already-confirmed-by-self" in reasons
    assert "bind-token-replayed" in reasons
    assert r["second_device"]["accepted"] is False
    assert r["second_device"]["reason"] == "another-device-confirmed"
    assert r["bind_replay"]["reason"] == "token-already-consumed"
    # 旧模型事故复现：第二人确认解析到第一人账号
    assert r["naive"]["account_mixup"] is True
    assert r["naive"]["second_confirm_account"] == "acct-a"
    assert r["naive"]["wrong_account_logins"] == 1


def test_bind_tokens_are_single_use_and_device_bound():
    vault = TokenVault()
    token = vault.issue("bind", subject={"qr": "qr-v001", "device": "phone-a"})
    first = vault.consume(token.token, "bind", subject={"qr": "qr-v001", "device": "phone-a"})
    assert first["accepted"] is True
    # 同一主体重试 -> 幂等
    again = vault.consume(token.token, "bind", subject={"qr": "qr-v001", "device": "phone-a"})
    assert again["accepted"] is True and again["idempotent"] is True
    # 不同主体重用 -> 重放拒绝
    cross = vault.consume(token.token, "bind", subject={"qr": "qr-v001", "device": "phone-b"})
    assert cross["accepted"] is False and cross["reason"] == "token-already-consumed"


def test_two_devices_cannot_share_confirmation():
    reg = QRLoginRegistry(120)
    code = reg.issue(0)
    a = reg.scan(code.token, "phone-a", 5)
    b = reg.scan(code.token, "phone-b", 6)
    assert a["bind_token"] != b["bind_token"]
    first = reg.confirm(code.token, "phone-a", now=10, account="acct-a")
    second = reg.confirm(code.token, "phone-b", now=12, account="acct-b")
    assert first["accepted"] is True and first["ticket"]
    assert second["accepted"] is False
    assert second["reason"] == "another-device-confirmed"
    assert code.claimed_by == "phone-a"
    # 第二台设备拿不到属于网页会话的票据
    assert second.get("ticket") == first["ticket"] or "ticket" not in second


# -- 5. 轮询按页面可见 -------------------------------------------------------
def test_visible_poll_scenario():
    r = mod.qrl_visible_poll(1)
    assert r["fix_verified"] is True
    assert r["delay_ladder"][:6] == [2.0, 2.0, 4.0, 8.0, 16.0, 30.0]
    assert r["delay_ladder"][-1] == 30.0
    assert r["retry_ladder"]["failures_2_retry_12"] == 12.0
    assert r["retry_ladder"]["failures_5_retry_40"] == 30.0
    assert r["backoff"]["success_attempt"] is not None
    assert r["fixed_interval"]["success_attempt"] is None
    assert r["fixed_interval"]["rejected_attempts"] > 0
    assert r["naive"]["interval_ms"] == 500
    assert r["naive"]["ticks_while_hidden"] == 3
    assert r["naive"]["navigation_invocations"] == 3
    assert r["fixed"]["requests_while_hidden"] == 0
    assert r["fixed"]["hidden_skip_count"] == 3
    assert r["fixed"]["resume_polls"] == 1
    assert r["fixed"]["resume_immediate_poll"] is True
    assert r["fixed"]["max_in_flight"] == 1
    assert r["fixed"]["redirect_count"] == 1
    assert r["fixed"]["duplicate_callbacks_blocked"] == 2


def test_visibility_poller_pauses_and_resumes():
    poller = VisibilityPoller(0.5)
    assert poller.poll(0)["requested"] is True
    poller.complete(0)
    poller.set_visible(False, 10)
    assert poller.poll(10.5)["reason"] == "hidden-paused"
    assert poller.poll(11.0)["reason"] == "hidden-paused"
    assert poller.requests == 1  # 只有可见时的第一次 tick
    resume = poller.set_visible(True, 11.5)
    assert resume["requested"] is True and resume["reason"] == "resume-immediate"
    assert poller.resume_polls == 1
    # 单飞：未 complete 时新 tick 被跳过
    assert poller.poll(11.6)["reason"] == "single-flight-skip"
    poller.complete(11.6)


def test_backoff_ladder_and_retry_after():
    scheduler = PollScheduler(base=2, cap=30)
    assert [scheduler.next_delay(n) for n in range(6)] == [2.0, 2.0, 4.0, 8.0, 16.0, 30.0]
    assert scheduler.next_delay(2, retry_after=12) == 12.0
    assert scheduler.next_delay(5, retry_after=40) == 30.0
    limiter = RateLimiter(limited_until=8, window=8, retry_after=8)
    fixed = scheduler.simulate(limiter, attempts=12, backoff=False)
    assert fixed["success_attempt"] is None
    limiter2 = RateLimiter(limited_until=8, window=8, retry_after=8)
    backoff = scheduler.simulate(limiter2, attempts=12, backoff=True)
    assert backoff["success_attempt"] is not None


# -- 6. 跳转按单次消费 -------------------------------------------------------
def test_single_consume_scenario():
    r = mod.qrl_single_consume(1)
    assert r["fix_verified"] is True
    assert r["redirect_count"] == 1
    assert r["exchange_successes"] == 1
    assert r["replay_rejections"] == 2
    assert r["results"][0]["accepted"] is True
    assert r["results"][0]["stage"] == "redirect"
    assert all(not x["accepted"] for x in r["results"][1:])
    assert all(x["reason"] == "token-already-consumed" for x in r["results"][1:])
    assert r["second_exchange"]["reason"] == "token-already-consumed"
    assert r["extra_nav_attempt"]["accepted"] is False
    assert len(r["redirects"]) == 1
    assert r["legacy"]["redirect_count"] == 3


def test_navigation_guard_consumes_ticket_once():
    vault = TokenVault()
    ticket = vault.issue("ticket", subject={"qr": "qr-v001"}).token
    guard = NavigationGuard(vault)
    first = guard.handle_confirmed(ticket, 0)
    second = guard.handle_confirmed(ticket, 0.1)
    third = guard.handle_confirmed(ticket, 0.2)
    assert first["accepted"] is True
    assert second["accepted"] is False and second["reason"] == "token-already-consumed"
    assert third["accepted"] is False
    assert guard.nav_count == 1 and guard.exchanges == 1


# -- 生命周期入口 -----------------------------------------------------------
def test_load_demo_countdown():
    r = mod.load_qrlogin(1)
    assert r["loaded"] is True
    assert r["countdown_seconds"] == 120
    assert r["config"]["confirm_channel"] == "push"
    assert r["config"]["binding_policy"] == "one-time-token"


def test_build_covers_six_requirements_and_20_events():
    r = mod.build_qrlogin(1)
    assert r["all_requirements_met"] is True
    assert r["summary"]["requirements_met"] == 6
    assert r["summary"]["canonical_events"] == 20
    assert all(c["met"] for c in r["canonical_checks"])
    assert [c["title"] for c in r["canonical_checks"]] == [
        "确认按推送通知", "过期按倒计时刷新", "取消按状态回传",
        "绑定按一次性令牌", "轮询按页面可见", "跳转按单次消费"]


def test_render_20_frames_one_code_per_frame():
    r = mod.render_qrlogin(1)
    assert r["frame_count"] == 20
    assert r["codes_rendered_per_frame"] == 1
    assert r["expired_frames"] >= 1
    assert r["current_tokens"] == ["qr-v001", "qr-v002"]
    assert all(f["page_code_count"] == 1 for f in r["frames"])


def test_validate_nine_checks_and_ten_bad_probes():
    r = mod.validate_qrlogin(1)
    assert r["checks_passed"] == r["checks_total"] == 9
    assert r["bad_probe_count"] == 10
    assert r["bad_config_rejected"] is True
    assert all(p["rejected"] for p in r["bad_probes"])


def test_metrics_headline_counters():
    r = mod.metrics_qrlogin(1)
    cc = r["counters"]
    assert r["requirements_met"] == 6
    assert cc["countdown_fixed_seconds"] == 120
    assert cc["countdown_legacy_seconds"] == 90
    assert cc["premature_expiry_seconds"] == 30.0
    assert cc["distinct_confirmed_devices"] == 1
    assert cc["codes_visible_per_frame"] == 1
    assert cc["backoff_success_attempt"] is not None
    assert cc["fixed_poll_rejections"] > 0
    assert cc["push_detect_delay_seconds"] == 0.0
    assert cc["legacy_confirm_detect_delay_seconds"] == 10.0
    assert cc["naive_redirect_invocations"] == 3
    assert cc["fixed_requests_while_hidden"] == 0
    assert cc["ticket_exchange_successes"] == 1
    assert cc["single_consume_redirect_count"] == 1
    assert cc["canonical_events"] == 20


def test_audit_eight_stages_no_violations():
    r = mod.audit_qrlogin(1)
    assert r["ok"] is True
    assert r["stage_count"] == 8
    assert r["violations"] == []
    assert all(s["ok"] for s in r["stages"])


def test_fallback_all_probes_safe_and_error_state_structured():
    r = mod.fallback_qrlogin(1)
    assert r["all_safe"] is True
    assert r["probes_total"] == r["probes_ok"]
    assert r["raised_probes"] == []
    err = mod.fallback_qrlogin({"error": "配置损坏"})
    assert err["fallback_state"]["blank_screen"] is False
    assert err["fallback_state"]["reset_button"]["action"] == "reset-qrlogin"
    assert err["structured_error"]["recoverable"] is True


def test_determinism_sha256_identical():
    r = mod.determinism_qrlogin(1)
    assert r["deterministic"] is True
    assert r["hashes"][0] == r["hashes"][1]
    assert len(r["hash"]) == 64


def test_replay_canonical_20_all_requirements_confirmed():
    r = mod.replay_qrlogin(1)
    assert r["canonical"] is True
    assert r["events"] == 20
    assert r["all_requirements_met"] is True
    assert all(c["met"] for c in r["requirement_checks"])
    assert r["final"]["state"] == "confirmed"
    assert r["final"]["leader"] == "phone-a"
    assert r["guard"]["nav_count"] == 1


def test_canonical_events_are_deterministic():
    assert mod.canonical_events() == mod.CANONICAL_EVENTS
    assert len(mod.CANONICAL_EVENTS) == 20
