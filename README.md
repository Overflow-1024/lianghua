# 量化研究与回测

本地量化研究项目：比较存档策略运行、抽样核对原始数据、手动或定时同步报价、日线、公告及财报目录。

## 启动

安装 Python 项目依赖后，分别在 `frontend/display` 和 `frontend/web` 执行 `npm ci`。在 `frontend/display` 执行 `npm run build`，从当前源码生成 CLI。打包 Python 项目前也需先完成此构建。

一句命令启动前后端（在项目根目录）：

```sh
uv run lianghua-dev
```

启动器只认端口和一个数据文件，不感知服务内部做什么，按三步报告并只补缺失的部分：

```
[1/3] 数据库已就绪。
[2/3] 后端已启动。
[3/3] 前端已启动：http://127.0.0.1:3000/
```

8000 或 3000 上已有响应就直接复用，不重启。`data/catalog.duckdb` 是嵌入式 DuckDB，写进程持有独占锁，第二个进程连只读都打不开，所以它不能被"再打开一次"共享，能复用的是持有它的**进程**：后端已在跑时库天然归它所有，这一步跳过；库被别的进程占着时启动器报出占用者 PID 并停下——回测和采集都通过协议提交给后端跑，不再自己开库，所以这种情况只剩一次性迁移工具。

漫长的回测不占用请求：`backtest.submit` 提交后返回任务，`backtest.job` 轮询进度与结果，前端据此显示进度条，一分钟和十分钟的回测走同一条路。

打开 `http://127.0.0.1:3000/`。按 Ctrl+C 关闭本次由它启动的进程；已经在跑的服务不受影响。浏览器和 CLI 共用前端交互核心，通过 `frontend/ui-protocol.py` 连接 `src/backend.py`；HTTP 只有 `POST /api/protocol` 一个业务路由。`src/protocol.py` 定义标准数据结构和校验，`src/market` 负责 DataBus、历史数据读取和只读视图，`src/storage.py` 负责文件存储。操作按 `backtest.*`、`research.*`、`collection.*`、`data.*` 分组，旧操作名直接拒绝。

可选：让后端在用户登录后常驻（开机自启、崩溃自动重启），供自动续采使用。这与上面的启动器无关——启动器只探测端口，不安装、不管理常驻服务。macOS 上首次安装：

```sh
mkdir -p ~/Library/LaunchAgents
.venv/bin/python tools/launchagent.py ~/Library/LaunchAgents/org.lianghua.backend.plist
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/org.lianghua.backend.plist
```

常驻后端使用端口 8000，日志在 `data/service.log`。

## 命令行入口

查看当前 CLI 参数，或用 JSON 配置运行多区间回测：

```text
lianghua --help
lianghua --backtest config.json
```

配置示例：

```json
{
  "module": "plugins.strategies.moving_average_cross",
  "params": {"fast_window": 5, "slow_window": 20},
  "dataset_id": "cn_a",
  "accounting": "research",
  "market": {"scope": "CN_A", "codes": ["600009"]},
  "initial_cash": "1000000",
  "execution": {
    "price": {"model": "ratio", "params": {"rate": "0.001", "tick": "0.01"}},
    "quantity": {"model": "capacity", "params": {}},
    "fees": {"model": "dated", "params": {"rounding": "none"}},
    "tax": {"model": "none", "params": {}},
    "check": {"model": "cn_a_share", "params": {"tick": "0.01", "min_qty": 100, "step": 100}}
  },
  "intervals": [
    {"name": "甲", "start": "2024-01-01", "end": "2024-06-30"},
    {"name": "乙", "start": "2024-07-01", "end": "2024-12-31"},
    {"start": "2025-01-01", "end": "2025-06-30"}
  ]
}
```

`intervals` 必须是非空列表；每段提供 `start`、`end`，`name` 可选。每段独立回测，使用相同策略参数和初始资金，各自持有独立账户与持仓。CLI 不接受顶层日期范围或 search 配置。

先筛策略可用 `accounting=research`，或直接运行 `lianghua --backtest backtest-research.json`。研究模式以供应商复权口径计量投资份额，用原价在下一交易日开盘模拟买卖，并复用数量、流动性、滑点和费用规则。分派已包含在复权收益中，不重复建立分红结算账本，也不要求个人税务资料。结果标注 `accounting=research`、`return_basis=pretax_adjusted_research_after_costs` 和 `position_unit=adjusted_units`；持仓数量是复权研究份额，成交记录中的数量仍按原价股数估计。

研究模式的股数换算保留 12 位小数，再按整股和交易单位下单，避免除法尾差少卖一股或误判超卖。运行存档保留信号、订单、费用、持仓、净值和数据版本，不再复制每天全市场的行情；策略仍读取完整输入。

研究模式不复现现金红利等待到账、零碎股份分配和个人红利税。缺少当日观测的持仓按最后观测价估值，当日不成交；整段行情缺口、回测期外上市和已核实的历史更码分别列入 `data_quality`，保留完整代码清单，不编造价格。先用该模式比较策略，再将候选策略改为 `accounting=account` 对照精算；两种模式的差异需要测量，不预先承诺差异大小。根目录研究配置的末日按现有完整因子快照设为 2026-10-13。

账户模式 `accounting=account` 保留分红与股份记账。`execution.tax.model=none` 不模拟个人红利税；送转在除权后计为应收股份，按新增股份上市日转为可交易持仓，现金按明确支付日入账。`fifo` 另需个人税务和实际到账证据。省略 accounting 时保持账户模式。双均线按每只证券自己的历史窗口决定是否可以计算信号，单只股票历史不足不会阻断其余证券。

采集名称明确区分来源：`--data daily_baostock` 为 BaoStock 不复权日线与扩展字段，`--data daily_sina` 为新浪不复权日线。普通采集只保存来源实际返回的有效字段；缺字段、缺日期和空响应都不补默认值。单只证券失败不影响其他证券，结果分别列出 `records`、`empty_codes`、`failures`。任务成功表示请求处理成功，不表示全市场历史已完整覆盖。

```sh
lianghua --collect '沪深:latest' --data daily_sina --fields close,volume,amount
lianghua --collect '沪深:[2026-09-11,2026-10-30]' --data daily_sina --codes sz.000012
```

日线 `latest` 从各证券首条已存行情核对到请求截止日，查找中间和末尾的缺口。没有已存行情时先查最近 20 个交易日，较早历史可指定区间。有已入库的停牌证据时跳过相应日期。普通日线不请求停牌源。`check` 可独立检查覆盖，回测仍检查本次策略与成交所需的数据。

常驻后端可以按市场自动续采：

```sh
lianghua --collect '沪深:auto-on'
lianghua --collect '沪深:status'
lianghua --collect '沪深:auto-off'
```

开启后，采集模块按交易日历在收盘 30 分钟后提交市场各来源的续采。证券范围需要主档的任务等待对应主档更新。重启后恢复开关，日线重新核对到最近已到期的交易日。有效数据独立入库，剩余缺口继续进入重试。关闭开关不终止已经运行的任务。`status` 显示开关、各来源的进度和异常。

沪深市场默认采集指数日线、股票日线、证券主档、更名、复权和分红。可用 `--data` 单独选择来源。沪深开关联动纳指和 ETF。FRED 按登记间隔检查，沪深和 ETF 按登记的交易日历续采。

纳斯达克综合指数使用已登记的 FRED 收盘序列，经同一 collect 入口发布到标准日线存储：

```bash
lianghua --collect '纳指:[2013-01-01,2026-10-29]'
lianghua --collect '纳指:latest'
# 可单独选择 price、total_return 或 fx
lianghua --collect '纳指:[2013-01-01,2026-10-29]' --data total_return
```

注册表中的 `nasdaq_composite` 是美元价格指数；`nasdaq_composite_cny` 是人民币估值的价格指数；`nasdaq_composite_total_cny` 是人民币估值、包含分红再投资的总回报指数。回测 JSON 的 `benchmark_id` 可直接选择其中一个。FRED 适配器 `fred_series` 读取登记的 `fred.<series_id>`，只发布真实 close，不补造 OHLC、成交量或交易日。来源声明的字段决定发布校验；股票源仍须提供其登记的交易字段。

行情页显示已入库的收盘价。人民币曲线止于指数和汇率都有观测支持的区间。回测中的跨市场基准仍按中国收盘时刻对齐美国观测日，并记录 `observed_at`、`fx_observed_at` 和来源哈希。汇率 DEXCHUS 每日观测，通常在下周一公布。美国指数与人民币估值的最后日期可能不同。

BaoStock 日线适配器在同一进程内按请求间隔采集。来源配置的 `params` 可设置 `interval`（秒，默认 1）、`retry_delay`（首次重试等待秒数，默认 30）、`retries`（额外重试次数，默认 2，最多 5）。只有网络错误重试，后续等待时间翻倍；黑名单、权限和参数错误立即返回。该配置控制采集请求的速度，不创建后台定时任务。

回测省略 `market` 时默认请求 `CN_A` 全市场。`scope` 的市场定义来自 registry；`codes`、`index` 和 `filters` 可组合，按 AND 取交集。普通市场按 registry 中唯一的 `code_pattern` 从标准证券全集筛选，收集与回测共用该规则，不再维护市场成员名单。指数筛选只读取 registry 的 `members` 绑定所指向的标准成分记录，按生效日期和公开时间解析调入、调出；注册表和回测配置都不保存成分股名单。财务条件需要带可知时间的事实数据。市场未登记或所需数据缺失时会明确拒绝，不会静默缩成可用子集。实际可用范围由 registry 与数据覆盖决定；此配置约定不表示当前数据已覆盖全 A，也不表示 HK 已可回测。

CLI 返回指标、净值、参数和运行 ID。完整成交与执行轨迹按运行 ID 存入本地数据库。网页研究页可查看记录。错误写入标准错误，退出码为非零值。策略、数据集和基准由 registry 与现有插件登记。

## 生成下一交易日操作

```sh
lianghua --predict config.json --account account.json
```

`config.json` 使用 `--backtest` 的固定策略配置。预测使用账户文件中的 `start` 和 `end`，不使用配置里的回测区间。`end` 是信号日，必须是已有完整收盘数据的交易日。`start` 是这次重放中策略开始交易的日期。预测要求 `accounting` 为 `account`；研究模式的复权份额不能当作真实股数。行情、策略所需字段、复权因子和交易日历从数据库读取，必须覆盖所需日期及下一个交易日。

账户文件的结构如下。这里的日期和数据只用于展示格式，不能直接作为当前交易计划运行：

```json
{
  "start": "2024-01-02",
  "end": "2024-01-03",
  "pending": [],
  "days": [
    {
      "at": "2024-01-03T15:00:00+08:00",
      "cash": "6000.00",
      "equity": "10000.00",
      "positions": {"sh.600000": 400},
      "sellable": {"sh.600000": 400}
    }
  ]
}
```

`days` 必须包含数据查询返回的每个交易日，包括 `start` 之前的预热日。每条是该日收盘时真实账户的可用现金、总权益、持仓股数和当时可卖股数。金额用十进制字符串，股数用整数；空仓用空对象。`pending` 必须明确为空列表；有未成交委托时先处理并确认账户状态。策略从本次查询的第一天开始创建并逐日运行。若它在此之前已有内部状态，必须从能完整重建状态的起点重放；每日账户快照本身不能恢复缺失的旧状态。

结果中的 `target` 是策略目标权重，`allocation.orders` 是按信号日收盘参考价估算的买卖股数，卖单排在买单前；`prices` 是使用的原始收盘价。`buy_value` 是参考买入总额，`cash_gap` 是与当前现金的差额，两者都不含费用，也没有假设卖单已经成交。`target` 为 `null` 表示策略当天没有新决定，不会自动补回此前被拒绝或撤销的订单；空权重 `{}` 表示清仓。

输出是参考计划，不会连接券商或提交订单。实际下单前仍需核对资金、可卖数量、证券交易规则、价格、涨跌停和成交情况。下一交易日开盘集合竞价结束后，旧的开盘计划会被拒绝。历史回放使用当前数据库快照；基本面按每条记录的可知时间对齐。

## 基本面计算

数值财务数据使用 `fundamentals` 来源；原 `financials` 仍是公告文件目录。登记该来源后，通过现有 CLI 采集：

```sh
lianghua --collect '沪深:[2026-03-01,2026-03-31]' --data fundamentals --codes sz.000001,sh.600000
lianghua --collect '沪深:latest' --data fundamentals --codes sz.000001,sh.600000
```

这里的区间筛选上游的**更新日期**，不是财报所属季度。省略 `--codes` 时使用登记市场的证券目录。适配器批量请求代码，只获取必要列；一次保存完整指标快照。营收、利润和现金流沿用报告口径，不自动转为 TTM 或年化数据。百分数除以 100，金额保留人民币单位，空值和负值如实保留。

| 字段 | 含义 | 标准单位 |
| --- | --- | --- |
| `roe`、`debt_ratio` | 加权净资产收益率、资产负债率 | 比例，10% 存为 0.1 |
| `gross_margin`、`net_margin` | 毛利率、净利率 | 比例 |
| `revenue_growth`、`profit_growth` | 营收同比、归母净利润同比 | 比例 |
| `revenue`、`net_profit` | 营业总收入、归母净利润 | 元 |
| `eps`、`book_value`、`cash_per_share` | 基本每股收益、每股净资产、每股经营现金流 | 元/股 |

`--fields` 只接受上述字段；采集仍保存完整报告快照，避免将不同版本的字段混在一起。策略通过 `requirements` 选择真正需要读取的字段。`latest` 从所选证券中最早的采集水位续取；新证券须先运行指定区间的采集。本源不把存在少量财报记录视为全历史覆盖，因此不提供 `check` 的完整覆盖结论。

下面展示 `manifest.fields` 的绑定格式。这里的 `lake:fundamental_records` 是示例表引用。实际引用必须登记在当前数据集的 `files` 证据列表中。

```json
{
  "fields": {
    "roe": {
      "source": "facts",
      "file": "lake:fundamental_records",
      "code": "code",
      "effective": "report_date",
      "known": "available_at",
      "column": "roe",
      "unit": "ratio"
    }
  }
}
```

单位由采集层标准化。策略在 `requirements` 里声明字段，并在 `generate` 内调用计算：

```python
from core.calculation import Calculation
from protocol import DataRequest

def requirements(self):
    return DataRequest(("roe",), 1)

def generate(self, frame, account):
    model = Calculation.fundamentals(frame, {"roe": 1.0})
    for symbol in frame.fields:
        score = model.fields[symbol]["score"]
```

计算只对 `frame.at` 的证券横截面做 population z-score。权重由调用方明确给出，可正可负，不会自动归一化。某只证券任一因子为 `None` 时，`score` 为 `None`，证券仍保留；常量因子记为 0。结果只含标准化因子和 `score`，`history` 为空，不回算过去时点。

事实字段的 `known` 绑定可用时间，不能使用财报所属季度代替。具有精确公告时刻的源保留时区；东方财富本接口只有日期，保留 `report_date`、`notice_date`、`update_date` 和 `precision=date`，将较晚公告/更新日期的次日零点（上海时区）记为 `available_at`。这是保守可用边界，不是精确发布时间；DataBus 只在该边界后读取数值。

已采到的不同版本分别保留；同一证券、报告期和可用时间下数值冲突会报错，`--refresh` 也不能覆盖。上游当前接口不提供完整的历史修订档案，不能据此恢复未采到的旧版本，也不能宣称已覆盖全市场历史 PIT 数据。原有两张缺少可知时间的季度表保持独立。基本面计算不承诺收益。

## 说明

中文词汇集中在 `frontend/display/src/research/locale.ts`。只翻译显示内容，API 标识、原始响应和文件哈希保持原样。未知名称保留原文，避免猜测含义。

原始数据、生成的回测运行、依赖目录和备份留在本机。复现历史回测需要对应的行情数据和运行存档。

历史策略指标未通过完整经济有效性验收，特别是未复权旧基线不能作为策略效果证据。页面解释当前代码；每个存档运行使用自己的代码版本。

数据通过 `DataBus` 读写。收集适配器把数据源字段转换为标准字段。标准记录存入由 `data/catalog.duckdb` 和 `data/parquet/` 组成的本地数据仓。交易日历同时记录交易日和已核实的日期范围。缺少必需字段时报错。
