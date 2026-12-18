# V4.1 / V4.2 行情来源与复现

研究使用公开的历史行情快照。源文件路径、固定版本与基准输入 SHA-256 见 [sources.json](../research/sources.json)。源文件与本地派生行情均保存在 `market_data/`，遵守供应商的许可条件。

| 输入 | 时间与用途 |
| --- | --- |
| [Neigezhu 股票分钟线](https://huggingface.co/datasets/neigezhu/china-a-share-1min-ohlcv/tree/ba589a11534825044fe5a6b84838f50ba8d8d188) | 未复权价格、股数、人民币成交额，时间标签按 UTC+8 解释。采用 2019-10-01 至 2026-08-06 数据。数据源在 2026-08-07 仅有部分时段。 |
| [Neigezhu ETF 分钟线](https://huggingface.co/datasets/neigezhu/china-etf-1min-ohlcv/tree/4b7e48c1e8265cc7d25baee55879dd5bbb24f74d) | 510210 为上证综指的交易代理。研究区间 1,598 个交易日均有 241 个不同标签。保留跟踪误差和现金分红影响。 |
| [CryUshio 日线快照](https://huggingface.co/datasets/CryUshio/ashare-market-base/tree/aca15d635487af438d73de9f90e82666900d7399) | 历史日线与成交额、按日 ST 记录、后复权因子、上市与退市日期、交易日历和上证综指日线。2019 年成交额为整理后的历史记录。日历与分钟源日历、上证综指日线的日期集合在 2020-01-01 至 2026-08-06 一致。 |

## 股票池

- 原版 120 只股票用来复现历史对照。名单和主题为事后选定，保留其偏差。扩展名单的形成独立于这份名单。
- 扩展名单基于 2019-10-09 至 12-31 的 60 个沪深交易日。对常见的沪深 A 股代码，仅使用当时的正成交日。至少有 40 个有效交易日的股票按有效日平均成交额降序排列，并以六位代码打破平分。取前 1,000 只股票，上海 385 只、深圳 615 只。名单 SHA-256 为 `b4fc1298f2cc7e8993138c4aa109c50d3695f3dd1f4b0c78993774b16b5a7720`。[冻结名单](../research/joint/evidence/broad_universe.csv) · [原文件摘要](../research/joint/evidence/broad_minute_sha256.csv)
- 扩展排名只查冻结日期前的交易记录。52 只后来在研究截止日前退市的股票仍留在冻结名单，并按历史日期处理有效性。2020 年以后上市的股票没有进入这个冻结样本，结论限于初始流动性较高的样本。缺失或停牌没有补入替代股票，也没有补造分钟价格。
- 日线供应商的行业表为 2026 年 11 月快照。回放避免将它回填到早期行业；交易所或上市板块分组需明确标注代理口径。

## 本地生成

在仓库根目录安装 `requirements-research.txt`。首次复查和抓取基准输入约 2 GiB。扩展样本的固定来源合计约 10.48 GB 下载量。逐只校验上游 SHA-256 和文件大小，压缩后仅保留计算需要的时段与行情。中断后可重新运行，已验证的衍生文件通过本地校验后复用。

```bash
python -c 'from research.inputs import verify_sources; verify_sources(download=True)'
python -m research.joint.acquire --workers 20 --write-evidence
```

| `market_data/joint/` 路径 | 内容 |
| --- | --- |
| `universe.csv`、`sources.json` | 冻结名单、排名窗口、名单摘要、供应商提交及 1,000 个上游文件的 SHA-256。 |
| `signal/<code>.parquet` | 当日截至 14:29 的信号前缀。限 210 条不重复的预期分钟标签，校验成交有效性后生成价格、成交额、VWAP 及 5/15/30 分钟特征。 |
| `bars/<code>.parquet` | 09:30 至 10:31 及 14:30、14:31、14:36、15:00 的原始分钟字段，用于撮合情景。 |
| `retry/<code>.parquet` | 用于卖出重试的 10:32 至 11:30 与 13:01 至 14:29 原始分钟字段。 |
| `receipts/<code>.json` | 每只股票来源与衍生文件摘要，以及各年通过质量校验的信号前缀数量。 |
| `audit_raw/<code>.parquet` | 按 `SHA256('joint-audit-v1:' + 六位代码)` 预定的 12 只股票的完整原文件，供独立抽查。 |

[年度覆盖](../research/joint/evidence/broad_coverage.json)以每日仍在上市区间内的冻结名单为分母，统计通过行情前缀校验的比例。每日 ST 条件、历史数据完整性和成交限制会进一步影响策略可交易范围。跨源收盘价核对限两源都有正收盘价、日线有正成交额且分钟源有唯一 15:00 记录的股票日。

分钟记录提供 OHLC 和成交量额。实际到达时间、盘口队列、实际单笔费用以及官方涨跌停价需由交易时点的可靠来源另行验证。时间标签模拟依赖研究协议的假设。板块、停牌、除权和日线来源限制见 [联合预案](JOINT_PROTOCOL.md) 与 [基准数据说明](DATA_ACCESS.md)。
