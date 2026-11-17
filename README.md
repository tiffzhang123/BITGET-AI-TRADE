> 当前日常界面仅提供 **Demo（Bitget 模拟盘）和 Live（实盘）**，新工作台默认 Demo，填写对应环境凭证后手动启动。Paper 仅保留为内部测试/显式 CLI 兼容入口。旧 Paper 数据库不会转成 Demo；未完成的旧 Paper 安全停止仍保持原环境。下文涉及 Paper 的命令仅供开发测试。

# Bitget 经典合约策略工作台（开发中）

在本机运行 V004 精选 / V005 策略，自动补齐约 100 天官方 5 分钟历史，并通过中文页面查看初始化进度、共享账户、持仓、挂单、保护止损和事件。**双击 `start.cmd` 打开本机页面，在页面配置 API、模式和策略后点击启动**；不需要先设置环境变量。仅打开工作台不会自动交易。

NautilusTrader 目前用于真实 `BacktestEngine → Strategy.on_bar` 回放与策略研究。demo/live 使用自研 Bitget REST / WebSocket 运行时，**尚未实现 Nautilus TradingNode 的原生 Bitget 执行适配器**；不能把当前 demo/live 路径称为原生 Nautilus 实盘。

当前交付包含可运行代码和自动化测试，**尚未完成用户 Windows、Bitget Demo 账户或真实资金账户验收**，不应作为已经验收的无人监管交易成品。接口连通、单元测试或本地回放均不能替代交易所验收。

| 模式 | 行情与执行 | 凭证与边界 |
|---|---|---|
| `paper` | Bitget 官方公开行情；本地模拟账户与成交 | 无需交易所密钥。初始模拟钱包默认 10,000 USDT，重启不会重新开户。 |
| `demo` | 官方模拟环境私有接口与 WebSocket，公开历史初始化 | 必须使用**专用 Demo API Key**。程序自动发送 `paptrading: 1`，不要手动把生产密钥当模拟密钥。尚未完成真实 Demo 账户验收。 |
| `live` | 生产环境接口与 WebSocket，真实资金 | 显式 `--enable-live`、真实验收证据和运行时能力检查。请先完成[实盘验收](docs/实盘验收.md)。源码存在不表示已获验收。 |

首期范围为 **Bitget 经典合约账户 classic v2、USDT 线性永续、单向持仓 one-way、共享全仓 crossed**。不使用 UTA v3，不把 USDC/BUSD 余额无汇兑并入 USDT。程序检查账户模式，不自动修改交易所账户模式。`all` 表示通过官方合约分类和传统金融资产排除检查的全部合格 USDT 永续，并非交易所所有资产。

## Windows：双击打开，在页面配置

简明步骤也可单独查看[安装启动说明](docs/安装启动.md)。

1. 安装 [Python 3.12 Windows x64](https://www.python.org/downloads/windows/)，包含 `py` 启动器。取得本仓库后解压到普通用户可写目录。
2. **双击项目根目录的 `start.cmd`**。首次启动会自动创建 `.venv` 并安装依赖；终端会显示进度。安装完成、本机服务就绪后会自动打开浏览器。
3. 在页面选择 `demo`（交易所模拟）或 `live`。选择 `V004精选` / `V005` 和监控合约。
4. 选择 demo 时，直接在页面填写专用模拟账户的 **API Key、API Secret、Passphrase**，再点击页面的保存/启动操作。**不需要配置环境变量，也不需要复制终端口令。** paper 不需要交易所密钥。
5. 点击“启动”后才开始账户校验、官方历史初始化和策略运行。仅打开工作台、填写配置或选择模式，不会自动开始交易。策略选择会保存，下次打开沿用上次选择。

浏览器自动打开时由本机启动程序完成控制鉴权。页面首次可见时，服务已经就绪；若系统未能自动打开默认浏览器，保留窗口并查看提示，不要重复启动多个实例。手动打开地址为 **http://127.0.0.1:8000**。API 凭证在本机页面输入，密码字段不应出现在日志和截图中；不在 README 中填写真实密钥。

首次真正启动引擎后，程序检查合约本地数据，并从 Bitget 官方 `history-candles` 分页补齐约 **100 天**；初始化期间页面显示每个合约的下载进度和阻断原因。策略需要 **2327 个连续已完成小时** 才能发信号。新币上市不足、官方缺口、分类不明会阻断该合约，不补造 K 线、不缩短暖机条件。全市场请求较多，时间取决于网络和官方限流。

### 平时怎么启动、停止

再次使用仍然双击 `start.cmd`。依赖已安装且 `pyproject.toml` 没有变化时，不会每次重新联网安装。工作台默认保持待启动，不自动恢复交易引擎；确认页面中的模式、策略和凭证后再启动。

结束交易时使用页面的**安全停止**。工作台进入 `DRAINING`：禁止新开仓及加仓，撤销入场余单并核实结果，已有仓位继续按策略管理退出；全部仓位归零、没有未知订单或工作单，并完成再次 REST 对账后才停止引擎。Web 页面继续保留。BTC/ETH 仓位可能等待较长时间；这里没有立即强平按钮。

**关闭浏览器不会停止引擎；关闭终端、Ctrl+C 或关机也不等于交易所仓位已经平掉。** 有 demo/live 仓位时应等待安全停止完成，并在交易所核对仓位、挂单与保护单。程序窗口需要在运行期间保持打开。

默认 `data/workbench.db` 只保存工作台设置；各交易环境使用独立引擎数据库 `data/paper.db`、`data/demo.db`、`data/live.db`。不要把工作台设置库当作 paper 引擎库，不要同时启动两个进程写同一数据库或管理同一交易所账户。

### 可选命令行启动

不想双击时，可在项目目录执行：

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\start.ps1 -OpenBrowser
# 使用其他端口；-Db 指工作台设置库：
powershell -ExecutionPolicy Bypass -File .\scripts\start.ps1 -OpenBrowser -Port 8001 -Db data\workbench-two.db
# 明确需要旧式自动启动本地模拟时，才添加 -AutoStart：
powershell -ExecutionPolicy Bypass -File .\scripts\start.ps1 -Mode paper -Symbols "BTCUSDT,ETHUSDT" -AutoStart -OpenBrowser
.\.venv\Scripts\python.exe -m bitget_ai_trade.cli check
.\.venv\Scripts\python.exe -m pytest -q
```

`-ExecutionPolicy Bypass` 只作用于本次 PowerShell 进程，不修改系统永久策略。`-Mode` / `-Symbols` 只提供初始页面选择；没有 `-AutoStart` 就不自动启动引擎。`-Strategy` 仅在明确要求覆盖保存选择时传入。`-Reinstall` 强制重新安装依赖，`-SkipInstall` 仅适用于已经安装完成的环境。已有 `.venv` 必须为 Python 3.12；版本不匹配时先停止程序，把旧目录改名后重新启动。

### Nautilus 的 Windows wheel

2026-11-16 实际查询 [PyPI 1.231.0 元数据](https://pypi.org/pypi/nautilus_trader/1.231.0/json)，该版本发布了 `nautilus_trader-1.231.0-cp312-cp312-win_amd64.whl`，也有 cp313/cp314 Windows x64 wheel。本项目支持 Python 3.12/3.13，启动脚本统一采用 **3.12 x64**。这是发布文件核实，不是本项目在 Windows 上运行成功的声明。Windows ARM64 没有相同版本的原生 `win_arm64` wheel，可使用下面的 WSL2/Linux Docker 路径。

若安装报 `No matching distribution`，先核对 Python 版本和架构：

```powershell
py -3.12 -c "import sys, platform; print(sys.version); print(platform.machine()); print(platform.architecture())"
```

如代理、平台或 native library 仍导致安装失败，保留报错，使用 WSL2 或 Docker；不要把缺少 Nautilus 的运行称为 Nautilus 回测。仅使用基础应用时可手动安装 `pip install -e .`；选择 `--engine nautilus` 必须另装可选依赖。

## 页面配置与 Demo 验收

日常使用直接在页面填写 API 凭证并选择模式，环境变量不是启动条件。`.env.example` 仅供高级命令行/兼容用途参考，PowerShell 与 Bash 脚本不会自动读取 `.env`。不要将真实密钥、数据库、账户响应或验收私密材料提交到仓库。

Demo 必须在 Bitget 模拟交易环境创建**专用 Demo API Key**，再把三个字段填写到页面。程序会自动发送 `paptrading: 1` 并使用对应模拟私有流，不需要手工修改 header。确认账户是经典 USDT 合约、单向持仓、共享全仓；程序不会自动修改交易所账户模式。

Demo 会产生交易所模拟仓位，须按[实盘验收](docs/实盘验收.md)核对签名、下单、部分成交、原生保护止损、减仓退出、断线及重启对账。尚未完成真实 Demo 账户验收。没有策略信号时不会为了演示强行下单。

切换策略只影响新扫描开仓，已持仓位继续执行建仓时版本。控制鉴权由本机启动与浏览器打开流程处理；高级调用者仍可显式设置 `BITGET_DASHBOARD_TOKEN`，但普通用户无需生成或抄写口令。详见[界面操作](docs/界面操作.md)。

## Live：真实验收后才能授权

选择 live 或在页面填写生产凭证，本身不授予真实资金交易权限。仍需先完成[实盘验收](docs/实盘验收.md)，再通过启动参数明确提供授权与真实证据；不能在页面勾选一个“已验收”来替代证据。本仓库不附带伪造的通过记录。

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\start.ps1 -Mode live -EnableLive `
    -AcceptanceEvidence data\acceptance.json -OpenBrowser
```

这条命令只打开已获 CLI 授权的工作台；仍须在页面填写生产账户凭证、核对配置并点击启动。等效 CLI 授权是 `run --mode live --enable-live --acceptance-evidence data/acceptance.json`。运行时账户、连接、对账及保护能力检查仍然有效。

尚未实际通过 Demo 和生产最小规模验收之前，不要使用真实资金。实盘采用真实成交、手续费和资金费；不重复扣历史滑点模型。杠杆档可行不意味着策略止损一定先于强平，需要核对交易所维持保证金和整体账户风险。

## Linux / WSL2

在有 Python 3.12 和 `venv` 支持的 Linux / WSL2 中，在项目根目录执行：

```bash
python3.12 --version
./scripts/start.sh --open-browser
# 仅提供初始模式和合约，仍由页面点击启动：
./scripts/start.sh demo BTCUSDT,ETHUSDT --open-browser
# 明确自动启动本地模拟：
BITGET_SKIP_INSTALL=1 ./scripts/start.sh paper BTCUSDT,ETHUSDT --auto-start --open-browser
```

脚本首次创建 `.venv` 并安装 `.[dev,nautilus]`，之后按依赖文件变化检查安装。API 仍可在页面填写，无需 `export` 凭证。无图形浏览器的服务器不会凭空出现窗口，应通过本机受保护访问方式使用工作台。live 还必须显式提供 `--enable-live --acceptance-evidence data/acceptance.json`。

锁定 Nautilus wheel 的 Linux 标签为 `manylinux_2_35`（x86_64 / aarch64），宿主 glibc 需要匹配；老发行版可以使用下面基于 Debian bookworm 的容器。不要在 Windows 与 WSL 之间共用同一个 `.venv`，请在各自项目目录分别创建。

## Docker：Linux Python 3.12 备用路径

安装并启动 Docker Desktop（Windows 使用 Linux containers）或 Linux Docker Engine + Compose 插件。项目镜像基于 `python:3.12-slim-bookworm`，安装 `pyproject.toml` 声明的依赖及固定 `nautilus_trader==1.231.0`。在项目根目录运行：

```bash
mkdir -p data
docker compose build
docker compose up
```

Windows PowerShell 可用 `New-Item -ItemType Directory -Force data` 代替 `mkdir -p data`。浏览器访问 http://127.0.0.1:8000。容器内监听 `0.0.0.0`，Compose **只发布到宿主 `127.0.0.1:8000`**；数据保存在宿主 `./data`，删除容器不会删除这份数据库。

若所在网络使用企业 HTTPS 代理，构建中的 pip 可能报告 `CERTIFICATE_VERIFY_FAILED`。向网络管理员取得可信 CA bundle 后，可以用 `docker build --secret id=pip_ca,src=/本机/可信CA.pem -t bitget-ai-trade:local .` 仅在构建阶段提供证书，然后执行 `docker compose up --no-build`；默认构建不需要此参数。不要通过关闭 TLS 验证绕过。该构建 secret 不会写入镜像，运行时的网络信任仍须按所在网络配置。

Linux 宿主用户不是 UID/GID 1000 时，启动前设置 `export LOCAL_UID=$(id -u) LOCAL_GID=$(id -g)`，让容器以当前用户写挂载目录。Windows Docker Desktop 通常无需此项；若挂载报权限错，检查 Docker Desktop 文件共享和目录权限。

Compose 打开本机工作台后，在浏览器中选择模式并填写 API。容器无法替宿主自动弹出浏览器，需手动访问已发布的本机地址。高级兼容场景可传入终端已导出的变量；不要把凭证写进镜像或 compose 文件。Docker Compose 自身有 `.env` 插值规则，与本项目脚本不加载 `.env` 是两件事。

```bash
docker compose run --rm --service-ports trader run --mode demo --symbols BTCUSDT,ETHUSDT --db /app/data/workbench.db --host 0.0.0.0 --port 8000
docker compose down
```

运行第二个工作台前先停止占用同一端口的容器；在页面配置专用 Demo 凭证后再点击启动。`docker compose down` 只停止本地容器；在有真实模拟/生产仓位时，继续通过交易所核对仓位与保护单。

## 只下载历史或执行本地回测

在工作台点击启动引擎后会自动检查和补齐历史，不要求先执行 bootstrap。若只想预下载，可使用同一份目标数据库，让后续启动复用缓存：

```powershell
.\.venv\Scripts\bitget-trade.exe bootstrap --symbols all --db data\paper.db
.\.venv\Scripts\bitget-trade.exe run --mode paper --symbols all --db data\workbench.db --auto-start --open-browser
```

离线回测要求调用者提供完整输入，程序不会用假零资金费补齐缺失资料：

```powershell
.\.venv\Scripts\bitget-trade.exe backtest --candles data\candles.csv `
    --contracts data\contracts.json --tiers data\tiers.json --funding data\funding.csv `
    --engine nautilus --strategy V005 --db data\backtest-v005.db --report data\backtest-v005.json
```

`--engine python` 使用项目 Python 回放。固定 100 口径额外加 `--fixed-margin 100`，并使用新的 `--db` / `--report`；固定保证金仍需经过 V005 封顶及真实权益下的自由保证金检查。每次回测必须使用新的数据库路径，避免把两条曲线混合。两种引擎都使用项目共享账本、4 bp 费用、实际输入资金费及 `true_adverse_dual_mid` 历史路径模型。

| 输入 | 格式 |
|---|---|
| `candles.csv` | 表头 `symbol,open_time_ms,open,high,low,close,quote_volume`；时间戳是 UTC 毫秒开盘时刻，计价成交额必须为官方 quote turnover。 |
| `contracts.json` | 官方合约元数据记录数组，或 `{"data":[...]}`；必须通过程序的 USDT 永续和加密原生资产分类检查。 |
| `tiers.json` | 数组，字段 `symbol,leverage,endUnit,level`，可选 `startUnit`。此入口使用档位快照，不能假称已覆盖历史动态杠杆档。 |
| `funding.csv` | 表头 `symbol,fundingTime,fundingRate`，UTC 毫秒实际结算时间及真实费率；只有明确核实区间确无结算事件时才可仅有表头。 |

Nautilus 接入使用**真实 `BacktestEngine` / `Strategy.on_bar` 事件回放**，同时关闭框架默认 OHLC 撮合，成交仍按用户原文模型执行。demo/live 是项目自研 REST + 异步公私有 WebSocket 链路，**目前没有原生 Nautilus Bitget 执行适配器，也不是完整 Nautilus TradingNode 实盘集成**。详见[Nautilus 集成](docs/Nautilus集成.md)。

附件的币安历史收益不是本项目已验证成绩；Bitget 行情、静态档位或不完整资金费不能声称复现其账本。完整历史收益、最大回撤、失败月、固定 100 的样本内/外曲线以及成交数仍须使用相同原始输入独立核对。

## 持续监测、AI 与钉钉

独立确定性安全 watchdog 始终运行，检查交易线程心跳、诊断阻塞、UNKNOWN 持续时间、明确未保护仓位与实时行情时效；AI 开关不会关闭它。故障立即禁止新增风险，已有仓位继续由原交易线程管理，恢复须重新核对。页面展示进程与线程/队列资源；数据库由跨平台 OS 锁保护，第二个写者会被拒绝，不会批量结束其他 Python 进程。

在“持续安全监测与 AI 观察”填写兼容 OpenAI 的 Base URL（通常含 `/v1`）、模型名及模型 API Key，显式启用后后台才会调用指定供应商。默认关闭，每次配置默认只读；可点击兼容性测试，测试不授予控制权限。启用会向该供应商发送脱敏的模式/策略、检查状态、数量、心跳/延迟、保护覆盖及真实事件编号/时间；交易所密钥和自由文本事件不会发送。模型必须按版本化提示返回严格 JSON，引用实际证据；缺少证据只能报告 unknown。可选有界介入仅允许暂停新增风险或请求原线程对账，受本地白名单、状态版本、TTL、去重、限频保护，不能恢复交易、下单、改单、执行代码或关闭原生保护。模型错误、超时、恶意输出均不阻塞交易线程。程序在运行时持续观察，无需本聊天常驻；本次开发未调用真实模型服务。

钉钉在页面填写官方机器人 HTTPS Webhook 和可选签名 Secret，仅保留后端内存；保存不发送测试，点击测试按钮才排队发送测试消息。订单/成交、仓位、告警、自检和断连变化通过独立有界队列发送，限速、退避、去重，通知故障不阻交易。机器人只出站，不接收入站控制。本次仅用模拟传输测试，没有实际发送钉钉消息。

行情与保护状态区分目标止损与交易所确认价格/数量、版本及持仓归属；修改原生保护使用现有订单并读回，不先撤旧保护制造空窗。K线缓存对同一已闭合时间戳的内容冲突报警；缺口补齐，实时 tick 记录交易所/接收/处理时刻与延迟，同毫秒不同价格仍处理，丢失区间不会被声称完整观察过最高点。详见 [监测与变更复核](skills/trading-change-review/SKILL.md)。

## 常见问题与维护

- **没有信号/页面全是初始化**：查看合约进度、连续完整小时数、官方下载错误和最新行情时间；不能通过缩短预热解决。
- **API 模式或账户错误**：核对 classic v2、USDT、one-way、crossed 和 Demo/生产密钥；不要在有仓账户盲改持仓模式。未知下单结果必须查原 clientOid，不能换 ID 重发。
- **端口已占用**：Windows 用 `-Port 8001`，CLI 用 `--port 8001`；Docker 修改宿主发布端口。不同实例使用不同数据库。
- **Windows 安装 wheel 失败**：核对 Python 3.12 x64 和网络代理；保留错误并使用 WSL2/Docker。不要直接把所有依赖升级到最新以绕过锁定版本。
- **恢复/备份**：停止写库进程后备份 `data/`；运行中的 SQLite WAL 数据库须用 SQLite backup API 或一致性备份，不只复制单个 `.db`。数据库可能包含账户和交易记录，不要上传。
- **更新版本**：停止程序，备份数据，更新源码，重新安装依赖并跑测试；demo/live 再核对账户和保护单。不要让两个版本同时管理同一账户。

进一步阅读：[策略原文](docs/策略原文.md)、[策略规则映射](docs/策略规则映射.md)、[架构与边界](docs/架构决策.md)、[官方接口与社区研究](docs/研究记录.md)、[界面操作](docs/界面操作.md)、[实盘验收](docs/实盘验收.md)。

安装路径的实际检查：Linux Bash 启动参数与 Compose 配置已验证；Python 3.12 Linux Docker 镜像已实际构建，容器内 CLI `check`、Nautilus 原生 `BacktestEngine` 和 Web 导入通过。该环境的 HTTPS 代理需要上述临时 CA 构建 secret。PowerShell 脚本采用兼容 Windows PowerShell 5.1 的 UTF-8 BOM，但当前环境没有 PowerShell，尚未进行 Windows 实机执行验证。
