# Nautilus 真实事件回放桥

项目的可选 Nautilus 集成固定使用 `nautilus_trader==1.231.0`。它已经接入真正的 `BacktestEngine` 与 `Strategy.on_bar` 事件路径，不是只导入框架后直接循环调用运行实例。

## 安装与运行边界

使用项目支持的 Python 3.12 / 3.13，在项目目录安装：

```bash
python -m pip install -e ".[nautilus,dev]"
python -m pytest -q tests/test_nautilus.py
```

Nautilus 是可选额外依赖。基础应用可以不安装此 wheel；选择 Nautilus 回放时，缺少依赖或无法加载 native library 会明确报错，并提示安装，不会静默改用另一种引擎。Windows 如无匹配当前 Python/平台的 wheel，请使用 WSL2 或 Linux Docker，再安装同一固定版本。

本桥只处理已完成的历史五分钟 K 线；不会下载数据，也不是 Bitget 实盘适配器。CLI 的 `--engine nautilus` 回放入口由本机程序提供；编程入口为：

```python
from bitget_ai_trade.nautilus_bridge import replay

# runtime.instruments 须事先加载经交易所分类筛选的合约元数据；
# candles 是 Candle 的 iterable，各 K 线包含原始 quote_volume。
count = replay(candles, runtime)
```

该函数返回已向运行实例投递的 K 线数量，失败时抛出异常，并始终释放框架引擎。输入会先在内存中按收盘时间、合约符号排序。大量数据应先规划内存容量；当前接口不承诺磁盘流式无限回放。

## 实际执行路径

```text
Candle 历史记录
  → 按全市场收盘时间与 symbol 排序
  → Nautilus Bar，BITGET-5-MINUTE-LAST-EXTERNAL
  → BacktestEngine.add_data / run
  → Strategy.on_start 订阅所有 BarType
  → Strategy.on_bar 接收框架派发的真实事件
  → 同收盘时间缓冲为一组
  → 时间切换或 Strategy.on_stop 时 runtime.on_batch(group)
  → 共享账本、已有仓管理、信号评估、true_adverse_dual_mid 成交模型
```

如果测试替身只提供 `on_candle` 而没有 `on_batch`，桥会按同样的全局顺序逐条调用 `on_candle`。正式运行实例应使用 `on_batch`，以便同一时刻先更新全部合约标记价格，再处理已有仓位和新信号，避免先处理某个合约全部未来数据造成共享资金时序污染。最后一组由框架停止回调刷新，不会丢失最后时刻的数据。

## 时间与成交量语义

Nautilus `Bar.ts_event` 与 `ts_init` 都是该五分钟 K 线的**收盘纳秒时间**。策略原始 `Candle.open_time_ms` 则通过旁路字典恢复，保持原始开盘毫秒时间，不从框架时间误推信号发生时点。

Nautilus `Bar.volume` 通常表示基础币数量；本项目策略需要的是交易所原始 **USDT quote turnover**。这两个值不能互换。桥用 `(symbol, ts_event)` 为键单独保存原始 `Decimal | None` quote volume，在 `on_bar` 中恢复，避免损失精度或将缺失值伪装为零。因为输入 Candle 没有基础币数量，框架 `Bar.volume` 明确设为零，不能用于交易量分析。OHLC 仍从框架事件恢复。重复合约/时间 K 线、缺失元数据及无效 quote volume 在开始运行前拒绝。

## 合约、账本与撮合范围

桥使用 `runtime.instruments` 中的基础币、价格步长、数量步长、最小数量和最小名义价值，创建 `BITGET` 场所下、USDT 计价与结算的 `CryptoPerpetual` 合约。它们是本地合成的框架 instrument，标记 `synthetic: true`，不是交易所私有连接或官方 Nautilus Bitget adapter。

框架场所设置为 `MARGIN`、`NETTING`，USDT 账户以零余额、冻结模式提供事件运行所需结构。该账户不代表可用交易资金；唯一策略余额、保证金、仓位和费用来自运行实例的共享账本。

桥不会提交任何 Nautilus 订单，且设置 `bar_execution=False`、`trade_execution=False`。Nautilus 默认 OHLC 撮合没有参与成交结果。入场、加仓、止损、费用、滑点和最不利双路径模型继续由项目运行实例执行，避免同一个信号被两套撮合器重复成交。Nautilus 内置绩效分析关闭；应读取项目账本与回测输出，不使用该零余额框架账户生成的收益率。

## 验证覆盖

`tests/test_nautilus.py` 实际运行安装的框架，覆盖乱序多合约的全局时间排序、同时间合约分组、`Strategy.on_bar` 与停止回调路径、quote turnover 的高精度及缺失值保留、收盘纳秒时间、禁用撮合且无框架订单/仓位、无效数据拒绝、运行实例异常传递、缺少 wheel 的明确提示。它不宣称完成实盘连接、交易所真实成交或全市场长周期策略验收。
