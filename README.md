# Bitget 经典合约策略工作台（开发中）

在本机运行 V004 精选 / V005 策略，自动补齐约 100 天官方 5 分钟历史，并通过中文页面查看初始化进度、共享账户、持仓、挂单、保护止损和事件。默认启动 **paper 本地模拟**，不需要交易所密钥。

NautilusTrader 目前用于真实 `BacktestEngine → Strategy.on_bar` 回放与策略研究。demo/live 使用自研 Bitget REST / WebSocket 运行时，**尚未实现 Nautilus TradingNode 的原生 Bitget 执行适配器**；不能把当前 demo/live 路径称为原生 Nautilus 实盘。

当前交付包含可运行代码和自动化测试，**尚未完成用户 Windows、Bitget Demo 账户或真实资金账户验收**，不应作为已经验收的无人监管交易成品。接口连通、单元测试或本地回放均不能替代交易所验收。

| 模式 | 行情与执行 | 凭证与边界 |
|---|---|---|
| `paper` | Bitget 官方公开行情；本地模拟账户与成交 | 无需交易所密钥。初始模拟钱包默认 10,000 USDT，重启不会重新开户。 |
| `demo` | 官方模拟环境私有接口与 WebSocket，公开历史初始化 | 必须使用**专用 Demo API Key**。程序自动发送 `paptrading: 1`，不要手动把生产密钥当模拟密钥。尚未完成真实 Demo 账户验收。 |
| `live` | 生产环境接口与 WebSocket，真实资金 | 显式 `--enable-live`、真实验收证据和运行时能力检查。请先完成[实盘验收](docs/实盘验收.md)。源码存在不表示已获验收。 |

首期范围为 **Bitget 经典合约账户 classic v2、USDT 线性永续、单向持仓 one-way、共享全仓 crossed**。不使用 UTA v3，不把 USDC/BUSD 余额无汇兑并入 USDT。程序检查账户模式，不自动修改交易所账户模式。`all` 表示通过官方合约分类和传统金融资产排除检查的全部合格 USDT 永续，并非交易所所有资产。

## Windows：推荐从 paper 开始

1. 安装 [Python 3.12 Windows x64](https://www.python.org/downloads/windows/)，包含 `py` 启动器；安装 Git 后取得本仓库，或将 ZIP 解压到普通用户可写目录。
2. 在项目根目录打开 PowerShell，执行：

```powershell
py -3.12 --version
powershell -ExecutionPolicy Bypass -File .\scripts\start.ps1 -Mode paper -Symbols all
```

`-ExecutionPolicy Bypass` 仅作用于此次 PowerShell 进程，无需修改系统永久执行策略。脚本创建 `.venv`，安装 `.[dev,nautilus]`，然后启动命令行服务。已有 `.venv` 必须是 Python 3.12；如果版本不同，停止项目进程后将它改名，再重新执行。

3. 打开 **http://127.0.0.1:8000**。首次启动会检查每个合约的本地数据，并自动从 Bitget 官方 `history-candles` 分页补齐约 100 天；不必手动另下一份历史。初始化期间页面显示下载进度和阻断原因。全市场需要较多请求，时间取决于市场数量、网络和官方限流。
4. 策略必须具备 **2327 个连续已完成小时** 才能发信号。新币上市时间不足、官方历史缺口、分类不明等会单独阻断该合约；程序不补造 K 线，也不缩短预热条件。页面没有持仓可能只是尚未满足策略条件。
5. 保留终端运行。`Ctrl+C` 停止本地服务；相同命令和数据库可恢复缓存及状态。**停止进程不等于交易所仓位已经平掉**，demo/live 必须在交易所核对仓位、挂单和保护单。

后续启动可跳过重复安装；仅扫描两个指定合约也可用于检查网络及界面：

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\start.ps1 -Mode paper -Symbols all -SkipInstall
powershell -ExecutionPolicy Bypass -File .\scripts\start.ps1 -Mode paper -Symbols "BTCUSDT,ETHUSDT" -Db data\paper-two.db -Port 8001 -SkipInstall
.\.venv\Scripts\python.exe -m bitget_ai_trade.cli check
.\.venv\Scripts\python.exe -m pytest -q
```

不要同时启动两个进程写同一数据库，也不要让同一账户的多份机器人相互管理订单。默认数据库是 `data/paper.db`、`data/demo.db`、`data/live.db`，账户模式之间分别保存状态。

### Nautilus 的 Windows wheel

2026-11-16 实际查询 [PyPI 1.231.0 元数据](https://pypi.org/pypi/nautilus_trader/1.231.0/json)，该版本发布了 `nautilus_trader-1.231.0-cp312-cp312-win_amd64.whl`，也有 cp313/cp314 Windows x64 wheel。本项目支持 Python 3.12/3.13，启动脚本统一采用 **3.12 x64**。这是发布文件核实，不是本项目在 Windows 上运行成功的声明。Windows ARM64 没有相同版本的原生 `win_arm64` wheel，可使用下面的 WSL2/Linux Docker 路径。

若安装报 `No matching distribution`，先核对 Python 版本和架构：

```powershell
py -3.12 -c "import sys, platform; print(sys.version); print(platform.machine()); print(platform.architecture())"
```

如代理、平台或 native library 仍导致安装失败，保留报错，使用 WSL2 或 Docker；不要把缺少 Nautilus 的运行称为 Nautilus 回测。仅使用基础应用时可手动安装 `pip install -e .`；选择 `--engine nautilus` 必须另装可选依赖。

## 本机控制口令与密钥

`.env.example` 只是变量清单。**PowerShell 和 Bash 启动脚本不会自动读取 `.env` 文件**；请在启动程序的同一个终端设置变量。不要把真实密钥写入仓库、示例文件、截图或日志。数据库和 `.env` 已被 Git 忽略。

页面的控制口令应与交易所凭证完全独立。可以在终端生成随机口令并保存在当前会话：

```powershell
$env:BITGET_DASHBOARD_TOKEN = (py -3.12 -c "import secrets; print(secrets.token_urlsafe(32))")
```

CLI 在未设置此变量时会为本次进程生成并在本机终端打印临时口令。将它输入页面“本机控制口令”框后可切换新信号策略或紧急暂停；口令不会作为交易所凭证。直接使用 Web 工厂且没有配置口令时，控制接口关闭。页面只保留当前会话口令，不存浏览器持久存储。详见[界面操作](docs/界面操作.md)。

切换 `V004精选` / `V005` 只影响**新扫描开仓**，已有仓位保留建仓策略。紧急暂停阻止新开仓及加仓，已有仓位继续退出管理；暂停不是一键平仓。不要把本机页面直接公开到互联网。

## Demo：先用专用模拟交易凭证验收

在 Bitget 模拟交易环境创建专用 Demo API Key，配置合约交易所需权限及 IP 限制，不要授予提现权限。先在交易所确认经典 USDT 合约账户是单向、全仓；程序不会替你切换模式。

在新的 PowerShell 会话设置 **Demo** 凭证，再启动：

```powershell
$env:BITGET_API_KEY = "在本机填写Demo API Key"
$env:BITGET_API_SECRET = "在本机填写Demo Secret"
$env:BITGET_API_PASSPHRASE = "在本机填写Demo API Passphrase"
powershell -ExecutionPolicy Bypass -File .\scripts\start.ps1 -Mode demo -Symbols "BTCUSDT,ETHUSDT" -Db data\demo.db -SkipInstall
```

以上引号内是占位说明，不能照抄为凭证。模式选择会自动使用 demo 请求头和对应私有流；不需要设置 `LIVE` 或手工切换 header。`demo` 仍是真实网络下单，会产生交易所模拟仓位，因此要按[实盘验收](docs/实盘验收.md)逐项核对签名、下单、部分成交、保护止损、减仓退出、断线及重启对账。历史不足或策略未触发时，不会为了演示强行开仓。

## Live：完成验收后显式启用

尚未实际通过 Demo 和生产最小规模验收之前，不要切换到真实资金。本仓库没有随附“已通过”的伪造证据文件。验收记录格式、未满足时的阻断和剩余风险见[实盘验收](docs/实盘验收.md)。

使用独立的生产密钥、本地真实验收记录和独立数据库；脚本不自动设定或修改任何 live 环境变量：

```powershell
# 先在当前会话用生产账户的真实值设置三个 BITGET_API_* 变量。
powershell -ExecutionPolicy Bypass -File .\scripts\start.ps1 -Mode live -Symbols "BTCUSDT,ETHUSDT" -Db data\live.db `
    -EnableLive -AcceptanceEvidence data\acceptance.json -SkipInstall
```

等效 CLI 参数为 `run --mode live --enable-live --acceptance-evidence data/acceptance.json`。显式开关和本地证据不替代运行时账户/连接/保护能力检查，也不证明账户必然安全。实盘采用真实成交、手续费和资金费；历史固定滑点模型不应再重复扣在真实成交上。杠杆档可行不意味着策略止损一定先于强平，须核对交易所维持保证金和整体账户风险。

## Linux / WSL2

在有 Python 3.12 和 `venv` 支持的 Linux 或 WSL2 中，在项目根目录执行：

```bash
python3.12 --version
./scripts/start.sh paper all
# 已安装后的再次启动：
BITGET_SKIP_INSTALL=1 ./scripts/start.sh paper BTCUSDT,ETHUSDT --db data/paper-two.db --port 8001
```

Linux 脚本同样创建 `.venv` 并安装 `.[dev,nautilus]`，不执行 `.env` 文件；通过 `export BITGET_API_KEY=...` 等设置当前会话凭证。Demo 对应 `./scripts/start.sh demo BTCUSDT,ETHUSDT`；live 还必须显式追加 `--enable-live --acceptance-evidence data/acceptance.json`。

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

Compose 默认运行 paper。需传入本机已导出的环境变量时，`compose.yaml` 会把列出的变量传进容器；不要把凭证写进镜像或 compose 文件。Docker Compose 本身有自己的 `.env` 插值规则，这与本项目启动脚本不会加载 `.env` 是两件事。

```bash
docker compose run --rm --service-ports trader run --mode demo --symbols BTCUSDT,ETHUSDT --db /app/data/demo.db --host 0.0.0.0 --port 8000
docker compose down
```

运行 demo 示例前先停止占用同一端口的 paper 容器，并配置专用 Demo 凭证。`docker compose down` 只停止本地容器；在有真实模拟/生产仓位时，继续通过交易所核对仓位与保护单。

## 只下载历史或执行本地回测

常规 `run` 已自动检查和补齐历史，不要求先执行 bootstrap。若只想预下载，可使用同一份目标数据库，让后续启动复用缓存：

```powershell
.\.venv\Scripts\bitget-trade.exe bootstrap --symbols all --db data\paper.db
.\.venv\Scripts\bitget-trade.exe run --mode paper --symbols all --db data\paper.db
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

## 常见问题与维护

- **没有信号/页面全是初始化**：查看合约进度、连续完整小时数、官方下载错误和最新行情时间；不能通过缩短预热解决。
- **API 模式或账户错误**：核对 classic v2、USDT、one-way、crossed 和 Demo/生产密钥；不要在有仓账户盲改持仓模式。未知下单结果必须查原 clientOid，不能换 ID 重发。
- **端口已占用**：Windows 用 `-Port 8001`，CLI 用 `--port 8001`；Docker 修改宿主发布端口。不同实例使用不同数据库。
- **Windows 安装 wheel 失败**：核对 Python 3.12 x64 和网络代理；保留错误并使用 WSL2/Docker。不要直接把所有依赖升级到最新以绕过锁定版本。
- **恢复/备份**：停止写库进程后备份 `data/`；运行中的 SQLite WAL 数据库须用 SQLite backup API 或一致性备份，不只复制单个 `.db`。数据库可能包含账户和交易记录，不要上传。
- **更新版本**：停止程序，备份数据，更新源码，重新安装依赖并跑测试；demo/live 再核对账户和保护单。不要让两个版本同时管理同一账户。

进一步阅读：[策略原文](docs/策略原文.md)、[策略规则映射](docs/策略规则映射.md)、[架构与边界](docs/架构决策.md)、[官方接口与社区研究](docs/研究记录.md)、[界面操作](docs/界面操作.md)、[实盘验收](docs/实盘验收.md)。

安装路径的实际检查：Linux Bash 启动参数与 Compose 配置已验证；Python 3.12 Linux Docker 镜像已实际构建，容器内 CLI `check`、Nautilus 原生 `BacktestEngine` 和 Web 导入通过。该环境的 HTTPS 代理需要上述临时 CA 构建 secret。PowerShell 脚本采用兼容 Windows PowerShell 5.1 的 UTF-8 BOM，但当前环境没有 PowerShell，尚未进行 Windows 实机执行验证。
