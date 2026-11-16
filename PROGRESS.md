# 开发进度（WIP）

更新：2026-11-16。此仓库为开发中的阶段快照，继续集成与验证，尚未完成实盘验收。

## 已落地

- 纯 Decimal 的 V004精选 / V005 共同策略：小时连续性、2327小时暖机、Donchian / ATR / Parkinson、全部出场与加仓、独立最不利双路径；V005只增加5%计价成交额封顶。
- 官方 Bitget classic v2 USDT永续元数据分类、传统资产排除、实时杠杆档、官方100天历史分页下载、SQLite断点缓存、历史连续性与完成K线检查。
- SQLite WAL事件、订单意图、成交去重、资金费与策略状态持久化；同账户paper运行时、版本切换仅作用于新信号。
- 中文本地 FastAPI SSE 工作台、进度展示、鉴权策略切换、暂停开仓与加仓、继续出场管理。
- 自研Bitget REST执行原语与UNKNOWN查证、限价6根等待、部分成交保护、reduceOnly退出、原生止损读回、demo请求头。
- NautilusTrader 1.231.0真实BacktestEngine / Strategy.on_bar事件桥及测试；自定义历史撮合与框架默认OHLC撮合分别处理。
- demo/live独立账户运行时及公私有WebSocket代码已落盘，继续集成测试中。

## 验证状态

当前全套测试运行：105通过、1失败。失败是独立回归测试与资金费结算K线边界的口径差异，正在核查修正；不能标为全绿。

已真实连通官方公开 contracts、query-position-lever、history-candles；验证98天前历史可获取及分页endTime精确边界。未提供API凭证，未在真实Bitget demo或真实资金账户发单；本仓库未通过交易所实盘验收。

## 进行中与缺项

- demo/live运行时完整接线、共享全仓账户校验、公私有流恢复与原生保护故障测试。
- CLI、本地Windows启动脚本、Docker备用启动、完整安装/验收/操作文档。
- 综合静态检查、重启与网络故障注入测试、实际启动检查。
- 原文Binance历史完整数据、历史档位和资金费输入尚未提供，附件业绩数字未经本仓库复现验证；Bitget迁移结果不可声称等于原文Binance回测。

## 范围与保护

首期仅Bitget经典合约账户（classic v2）、USDT线性永续、同一共享保证金账户。不混用UTA v3，不接USDC/BUSD。默认paper；真实demo需要专用demo API密钥，真实资金live必须显式启用并通过能力检查。能力不足禁止新增风险。请勿把WIP快照视为可直接无人监管投入真实资金的成品。
