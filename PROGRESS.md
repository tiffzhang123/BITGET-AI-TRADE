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
