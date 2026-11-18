# 实盘首仓余额口径

首仓按 USDT 合约账户权益减去未实现盈亏后的余额计算 1%；字段缺失或无效时拒绝新增首仓。保留可用保证金与手续费约束。浮盈、浮亏回归通过；全量 pytest 331 passed（7 条上游警告），Ruff E4/E7/E9/F 通过。未进行真实账户验证。

---

# 日常流程仅保留实盘（2026-11-17）

删除界面 Paper / Demo 模式选择，固定 Bitget 实盘；默认工作台改为 live，旧非排空模拟设置回到实盘待配置状态，未完成排空仍保持原环境。Windows/Linux 启动脚本不再接受模拟模式位置参数，CLI 隐藏开发兼容模式参数及模拟初始钱包参数。重写日常安装说明，保留内部隔离故障测试和旧环境恢复能力。未删除、转换旧交易数据库。

复核：无新增后台任务、队列或数据库写者；凭证仍仅内存；打开页面不启动引擎；实盘授权、验收记录、账户自检及保护要求未取消。329 passed（7条上游警告），Ruff E4/E7/E9/F通过。未调用交易所下单、AI或通知服务；Windows及真实交易验收仍未完成。下方记录及预览截图均为历史阶段。

---

# 日常界面取消 Paper（2026-11-17）

按用户要求，模式选择仅提供 Demo / Live；新工作台默认 Demo，缺凭证禁止启动。不删除底层 Paper 测试组件与显式 CLI 兼容入口。旧设置中的 Paper 在非排空状态改为 Demo；未完成的 Paper DRAINING 保留原环境，禁止将模拟仓位迁移到交易所账户。没有数据库搬迁、额外后台进程或队列；启动鉴权、实盘授权、自检及退出管理未放宽。

全量 pytest：329 passed，7 条上游警告；Ruff E4/E7/E9/F 通过。首次测试发现4处旧模拟测试依赖隐式默认模式，已将测试夹具明确指定模拟环境，并补充默认 Demo 缺凭证阻断和旧排空环境保留回归。未发送任何交易所、AI 或通知请求；Windows、Demo/Live 真实交易仍未验收。下方界面截图为上一版 Paper 待启动历史预览，不代表新版默认模式。

---

# 界面重设计与集成复核（2026-11-17）

已实际完成策略观察台前端重设计：深蓝灰监控界面、顶部固定策略/模式/引擎/同步与四条外部通道、五个可深链导航、仓位目标止损与已确认保护并列、运行控制与禁用原因、设置独立视图、桌面和手机布局、键盘跳转与焦点。API/SSE/nonce/控制鉴权、后端保存策略与 DRAINING 原语保持；本轮未修改策略或执行后端。Paper 的 REST 行情不冒充公共 WS；“页面已连接”只表示本机状态推送。

实际最终验证：

- `.venv/bin/python -m pytest -q`：**327 passed，7 条上游弃用警告**（7.36 秒，无失败）。
- `.venv/bin/ruff check --select E4,E7,E9,F src tests`：**All checks passed**。
- 提取内联脚本后 `node --check /tmp/bitget-ui/dashboard.js`：通过。
- 本机 `run --mode paper --symbols BTCUSDT --db /tmp/bitget-ui/workbench.db --port 8765` 实际启动为 idle；HTTP 状态与页面可读，未启动交易引擎。验收完成后仅向该 QA 进程 PID 23183 发送 SIGINT，session 正常退出码 0，8765 端口已关闭；未批量终止其他进程。
- Chromium / Playwright 真实浏览器检查（`node /tmp/bitget-ui/review.cjs`、`node /tmp/bitget-ui/acceptance.cjs`）：**12 项行为通过、0 页面脚本错误**。覆盖唯一 DOM id、表单名称、键盘跳至内容、设置深链与隐藏面板、控制请求 token、提交即清空敏感输入、请求处理中标签与 aria-busy、目标/确认保护分离、WS/REST 异常、DRAINING 禁止恢复且保留剩余仓位和对账条件、390px 无页面横向溢出、手机 sticky 不遮挡导航。
- 实际待启动服务截图：`docs/assets/dashboard-desktop.png`（1366px）与 `dashboard-mobile.png`（390px）。浏览器行为测试的持仓/异常样例只在隔离页面注入、带明确演示提示，不加入生产页面，也不把示例截图作为交易证据。所有变更请求由浏览器拦截，不发送 Bitget、AI 或钉钉请求。

设计系统及交互约束见 `docs/界面设计规范.md`，操作指南已补充导航说明。浏览器复核曾发现新布局重复配对 id，已修复并重跑完整行为验收和全套测试。Cloud desktop 工具未提供共享桌面控制，因此截图使用已安装 Chromium 的 headless runner；未声称共享桌面现场操作。

边界：本轮通过的是本机自动化与浏览器界面验收，**Windows 实机、真实 Demo/Live 交易、长时间浸泡、真实模型/通知服务仍未验收**。Native Nautilus TradingNode Bitget 执行适配器仍未实现。下方早期 WIP 数字仅为历史记录，本轮最终结果以上述命令为准。

---

# 开发进度（2026-11-17 阶段开发快照）

本次是用户要求立即保存的 **WIP 快照**，不是完成验收版本。此前阶段 158 tests；本轮恢复控制面未完成改动后，首次全量实际结果为 **213 passed / 3 failed**，失败位于新增 Supervisor 回归。现已修复这三处（诊断异常实际禁止新增风险、恢复不掩盖真实暂停、同状态原因变化记录）。随后一次集成全量实际结果 **279 passed / 1 failed**：实时保护身份持久化新增代码与旧测试直接注入 pending 的边界待修，仍在开发。不能把未完成的最终复核写成通过。

本轮已落地：默认 idle 的 Supervisor/网页三凭证内存配置与启动/暂停/排空；保存策略；钉钉出站独立 bounded 队列；OpenAI-compatible AI 观察模块与配置 UI（默认关闭、只读、有界动作校验正在集成）；独立确定性 watchdog；跨平台数据库单实例 OS 锁、PID/birth/instance 身份及资源指标；实时 cache 冲突、tick延迟及保护目标/确认身份加强正在集成。已添加本项目 skills/trading-change-review/SKILL.md 与 AGENTS.md 修改后复核要求。

局部验证实际证据：通知模块 26 tests 通过（MockTransport，未实际发送第三方通知）；CLI/进程锁相关 15 tests 通过；CLI 本机子进程 HTTP 200、idle且不创建引擎库、SIGINT正常退出和token不打印通过，无外部流量。上次核心 Ruff 检查通过；集成仍在持续变更，最终检查待记录。

待本轮完成：修复并验证暂停/恢复并发、引擎事件转发、AI严格证据结构与兼容性测试按钮；最终全量测试、资源冲突复核、文档一致性与密钥扫描。

**边界保持：未实际调用用户模型服务或钉钉；没有真实 Bitget Demo/Live 订单验收；Windows 实机与长期浸泡未验证；Native Nautilus TradingNode Bitget 执行适配器未实现。** 下列为上一阶段历史记录，仅其明确标注项目具有当时证据。

---

# 开发进度（第二阶段可本地测试快照）

更新：2026-11-16。本仓库持续保留真实开发成果；下列“通过”仅指实际完成的本地验证。

## 本轮结果

- 全套自动测试：**158 passed**，7条上游弃用警告，无失败。
- 核心语法/未定义变量检查：`ruff check --select E4,E7,E9,F src tests` 通过。
- `pip install -e ".[dev,nautilus]"`、安装后的 `bitget-trade check` 通过。
- 真正运行 NautilusTrader 1.231.0 BacktestEngine / Strategy.on_bar，多标的相同时间分批，独立quote volume传递，禁用框架默认撮合以保留附件双路径规则。
- 官方 Bitget **100天 BTCUSDT** 历史实际下载：28,801根已完成5分钟K线、2400个连续完整小时，全部分页完成，无失败。缓存放在开发临时目录，不提交行情数据库。
- 本地paper服务实际启动，HTTP状态接口返回200、BTC历史状态monitoring、无需交易所凭证。未在历史暖机阶段产生订单。
- Linux启动脚本参数检查、Compose配置、Docker实际构建与容器依赖/原生Nautilus导入通过。
- PyPI实际核实Python3.12 Windows x64 Nautilus wheel存在；**未进行Windows实机执行验证**。

## 已实现代码

1. V004精选/V005共用Decimal策略：2327小时连续暖机、Donchian/小时ATR/Parkinson、UTC日ATR、加仓均价止损映射、全部出场、独立最不利双路径；唯一策略差别为V005首仓5%计价成交额封顶。
2. classic v2 USDT永续全市场资格检查：官方isRwa=NO、perpetual、USDT、正常交易，附件28种传统资产永久排除；未知分类拒绝。
3. 100天官方history-candles分页、完成bar过滤、SQLite缓存/断点续传、连续性检查、新币不足隔离、初始化进度SSE、与当前行情去重衔接。
4. SQLite WAL事件/订单意图/成交去重与冲突检测、资金费、指标与持仓持久化；共享账户跨标的按时间批处理；版本切换冻结已有持仓及挂单。
5. paper自动扫描、6根限价窗口、加仓/退出/成本；结算先于共享账户加仓；延迟发布的官方资金费按持久化层敞口和对应bar标记价补记，不重复收费。
6. 自研Bitget REST/WebSocket demo/live运行时：demo专用请求头/WS、单向全仓账户探测、真实tick路径、UNKNOWN先clientOid查证、部分成交保护、原生止损确认与动态收紧、reduceOnly退出、恢复/外部仓单阻断、stale/clock/429门限。
7. 真实成交费用、真实资金费账单独立于历史成本模型；缺失费用显示待对账。真实余额不重复扣账单金额。
8. 中文本地FastAPI/SSE工作台、成本来源、下载进度、持仓挂单/事件、鉴权切换/暂停；Windows PowerShell/Linux启动脚本、Docker/Compose及中文文档。
9. CLI `run` / `bootstrap` / `backtest` / `check`。默认paper，live必须明确启用并填写真实验收记录，运行时仍检查全部能力。

## 真实边界与未完成事项

- **没有API凭证，没有在真实Bitget demo或真实资金账户发单，也未完成交易所订单生命周期验收。** mock测试不替代真实demo。按照 `docs/实盘验收.md` 执行后才能填写验收记录；仓库没有假通过文件。
- **Nautilus TradingNode原生Bitget数据/执行适配器尚未实现。** 现有Nautilus集成仅为真实回放事件引擎；demo/live是自研REST/WS运行时，不得称为原生Nautilus实盘。这仍是原目标中的工程缺口。
- Windows实机、长时间全市场并发/限流浸泡、交易所native stop真实触发、强平与维护场景尚待验收。
- 附件完整Binance历史、历史杠杆档/资金费数据未提供，所列业绩数字未经本仓库复现。Bitget迁移结果不能声称等于Binance回测；本地回放静态元数据/杠杆快照不足以证明历史收益。
- 首期仅经典v2、USDT线性永续、单向、crossed共享保证金。不接UTA v3、USDC/BUSD或逐仓账户。

## Windows本地开始

在项目根目录执行：

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\start.ps1 -Mode paper -Symbols all
```

打开 http://127.0.0.1:8000 查看自动初始化。首次全市场下载可能较长；先用 `-Symbols "BTCUSDT,ETHUSDT"` 验证本机环境也可。阅读README和 `docs/实盘验收.md` 后再尝试真实demo；默认不会产生真实资金订单。
