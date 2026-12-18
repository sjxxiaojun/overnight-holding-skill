# 隔夜持股 V4 · 时点研究与执行验证

面向沪深 A 股的一套尾盘选股、次日退出的离线研究引擎。V4 P0 优先修复数据完整性、交易时序、风险约束、历史账本和结果可复现性。保留 V3 的相对强度与板块趋势作为研究基线，尚无证据证明新版本能够取得稳定实盘收益。

原 V3 冻结在 [208d1b4](https://github.com/sjxxiaojun/overnight-holding-skill/tree/208d1b416ccc15d41d0233c644a8cfb5971f3598)。V4 不调用原有日线扫描程序，也不自动覆盖旧 `state.json`。

## 安装与验证

Python 3.12。

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-research.txt
python -m unittest discover -s tests -v
python overnight_engine.py --help
```

## 使用方法

从经过审计的供应商数据准备本地 `market_data/strict/`，格式见下节。默认只读研究，不接入实际券商委托。

```bash
# 某一真实交易日 14:30 的候选与风控报告
python overnight_engine.py scan --data market_data/strict --date 2026-08-03

# 历史时点重放，包含下一交易日退出。末日仅清仓
python overnight_engine.py replay --data market_data/strict --start 2026-07-01 --end 2026-08-06

# 保存可重现的独立研究账本
python overnight_engine.py replay --data market_data/strict --start 2026-07-01 --end 2026-08-06 --ledger runs/research.sqlite3 --run-id trial-001

# 隔离导入旧文件，仅保存原始历史证据
python overnight_engine.py import-legacy --ledger runs/research.sqlite3 --file state.json
```

如需冻结当天的本地纸面信号，可在当日上海时间 14:30 后至 14:35 前使用 `scan --publish --ledger runs/published.sqlite3`（完整记录信息可用时间是必需条件）。核验命令 `verify --data market_data/strict --date <信号日> --ledger runs/published.sqlite3` 使用冻结的原始信号与下一交易日，不重新选股。

候选与交易结果使用 JSON 返回。选股参数和执行参数可以分别通过 `--config`、`--execution` 传入 JSON。所有阈值均应先固定并在独立样本检验。禁止直接将回放结果当作当时发布的信号。

## 数据接口

目录包含以下 CSV。金额单位人民币元、价格为原始未复权成交价、成交量单位股；表中的时间采用上海时间 UTC+8。

| 文件 | 必要字段与口径 |
|---|---|
| `calendar.csv` | `date`，已核实的连续交易日序列，包含热身窗口及下一交易日 |
| `master.csv` | `date,symbol,name,board,sector,status,risk,verified,adj_factor,limit_up,limit_down`，每日开盘前已知的候选证券主数据，真实风险状态及原始价格限制 |
| `daily.csv` | `date,symbol,open,high,low,close,volume,amount,adj_factor`，完整历史日线，每日已知累计复权因子 |
| `minutes.csv` | `timestamp,symbol,open,high,low,close,volume,amount`，一分钟原始行情，以分钟结束为时间戳，9:31–11:30、13:01–15:00 |

证券代码规范如 `600000.XSHG` 和 `000001.XSHE`。上证指数 `000001.XSHG` 为基准，需提供独立的日线与分钟线。主数据仅包含候选股票，不能把指数当股票。

`board` 使用 `MAIN`、`STAR`、`CHINEXT`；`status` 使用 `TRADING`、`SUSPENDED`、`DELISTED`；`risk` 使用 `NORMAL`、`ST`、`DELISTING`。`verified=1` 是数据供应方对历史证券身份的确认，禁止拿当日股票列表伪造历史验证。未知限价或无价格涨跌幅限制的交易日暂不进入严格模拟。

主数据、日线、分钟线支持 `available_at` 标记实际信息可用时间。缺少记录可用时间时只允许研究预览或回放，结果明确区分实际记录、部分记录和分钟末可用的假设。严格模式在决策时仅聚合已完成、可用的分钟线，指标计算使用往期日线，交易撮合保持原始价格。

## 模型与执行协议

- 14:30 决策，使用当时已知的指数、板块、个股价格和成交额。成交额下限、均线距离、振幅及收益阈值真实生效。
- 默认要求候选数据完整。指数异常或覆盖不足时阻断，不能当作市场主动空仓。
- 同板块上限是硬约束。保留至多五个候选，允许零个；同分按相对强度和证券代码稳定排序。
- 14:35 尝试买入，使用之后一分钟线的开盘参考价和保守价格、资金与成交量约束；次一交易日卖出。退出模式有开盘退出和止盈、止损及限时退出。具体费用、滑点与参与率均为可调的模拟假设。
- 不可成交、数据缺失与未清仓单独报告，完整结果才计算全区间净收益和回撤。

详见 [V4 P0 研究协议](docs/V4-P0.md)、[验收记录](docs/QA.md)、[行情来源和局限](docs/DATA_ACCESS.md)。

## 风险与数据隐私

全部结果属于研究和模拟。分钟 OHLC 无法重建委托排队、精确盘中顺序和真实成交。没有独立样本结果前，不应将候选评分解释为盈利概率。

用户私人交易数据、账本、原始行情和本地研究输出不提交到 Git。旧公开站仍是历史版本，不能把旧 JS 策略产生的信号当作 V4。

## 研究归档

[隔夜持股 V4.0–V4.2：源码、回测与复核入口](docs/V4-ARCHIVE.md)。独立归档，不改线上默认策略。
