# pairwise-qrlogin-polling

## 领域

应用开发

## 主题

扫码登录与轮询

## 说明

确认按推送、过期按刷新、取消按回传、绑定按令牌、轮询按可见、跳转按单次。

题面六个事故症状与 `web/qrlogin.py` 中六个域入口一一对应：

1. `qrl_push_confirm` —— 扫码确认后网页仍轮询、十秒后才跳转
   → **确认按推送通知**：`PushChannel` 订阅/发布把 `confirmed` 事件与
   一次性票据即时送达网页（检测延迟 0s），旧轮询链路固定 10s 延迟被消除。
2. `qrl_expire_refresh` —— 二维码过期无提示、用户仍对着屏幕扫
   → **过期按倒计时刷新**：`ServerClock` 锚定服务端时间（客户端快 30s
   时仍显示 120s，旧实现只剩 90s、提前 30s 判废）；到点一次显式
   `active → expired` 迁移并盖 `expired` 遮罩，过期码扫码即拒
   （`code-expired`）；刷新原子切换唯一 current 码（`qr-v002`），
   新码倒计时重置 120s，每帧只渲染一个码。
3. `qrl_cancel_state` —— 手机取消授权后网页一直转圈、无失败提示
   → **取消按状态回传**：取消作为 `cancelled` 终态经推送/回调回传；
   `StateConverger` 单向状态链终态粘滞、重复幂等、迟到事件忽略，
   每次真实迁移恰好一次回调；UI 停转圈、显示失败原因与
   “重新扫码”（`retry-qrlogin`）入口。
4. `qrl_one_time_token` —— 同一二维码两人扫，第二人确认后登入第一人账号
   → **绑定按一次性令牌**：每次扫码由 `TokenVault` 签发与 `(qr, device)`
   绑定的一次性 `bind` 令牌，确认时消费并对登录槽位 CAS 抢占；
   首个设备 `phone-a` 建立唯一会话与登录票据，`phone-b` 被拒
   `another-device-confirmed`，跨主体重放已消费令牌被拒；报告内的
   `NaiveSharedQRFlow` 复现旧共享槽位“第二人确认解析到第一人账号”。
5. `qrl_visible_poll` —— 500ms 轮询、切后台请求堆积、回来连跳三次
   → **轮询按页面可见**：`VisibilityPoller` 用 setTimeout 自链 + 单飞 +
   `visibilitychange` 门控，隐藏时零请求、回前台立即补一次轮询；
   1.5s 后台窗口内旧 `setInterval` 堆积 3 个响应/3 次跳转，修复版
   三次重复回调只产生 1 次跳转。附带指数退避阶梯
   `[2,2,4,8,16,30]` 与 `Retry-After` 封顶对照。
6. `qrl_single_consume` —— 回来后连续跳转三次
   → **跳转按单次消费**：登录票据是一次性 `ticket`，`NavigationGuard`
   先 CAS 消费票据、再以导航标志双重保证；3 个排队 confirmed 回调只有
   第一个交换并跳转，其余返回 `token-already-consumed`，
   `redirect_count == 1`。

另提供 9 个生命周期入口：`load_qrlogin` / `build_qrlogin` /
`render_qrlogin` / `validate_qrlogin` / `metrics_qrlogin` /
`audit_qrlogin` / `fallback_qrlogin` / `determinism_qrlogin` /
`replay_qrlogin`。全部纯标准库、确定性（不使用 `time.time()`/`random`），
`fn(1)` 返回带 `ok=True` 的证据字典，对 None/垃圾输入永不抛异常。

## 目录

- `web/__init__.py`
- `web/qrlogin.py`：核心模块，15 个入口（6 个 `qrl_*` 修复场景入口
  + 9 个生命周期入口）与可复用引擎（`ServerClock`、`TokenVault`、
  `QRLoginRegistry`、`PushChannel`、`StateConverger`、`VisibilityPoller`、
  `PollScheduler`/`RateLimiter`、`NavigationGuard`、`ReplayEngine`）
- `tests/test_qrlogin.py`：题目自带的 15 个参数化契约用例（`fn(1)` 非 None）
- `tests/test_qrlogin_behavior.py`：补充行为测试，对六条修复的确定性
  证据与引擎 API 做真实断言
- `conftest.py`：把仓库根目录加入 `sys.path`

## 运行

```bash
python -m pytest -q
```

预期：`15` 个契约用例 + `tests/test_qrlogin_behavior.py` 共 `118` 个
用例全部通过。

独立行为自检（不依赖 pytest，纯标准库，62 项检查）：

```bash
python3 -I /home/zhangfeng/feedback/qrlogin_polling_selfcheck/behavior_check.py
```

预期输出结尾：`62 checks, ALL PASS`。
