# 独立复跑：保留冻结提交，计算在本地执行

这些分年包装脚本按 Linux 的本地目录布局运行。启动前将本目录的内容复制到一个空的工作目录，并在里面用 `repo/` 保存源码、`venv/` 保存 Python 3.12 虚拟环境。`repo/` 必须检出 `b16e6aea3ca194b83376ef36157c5e8dc33d438f`，而不是归档分支的最新提交。

1. 按[数据说明](../../../../../docs/JOINT_DATA.md)在 `repo/` 中安装 `requirements-research.txt` 并准备全部 131 份原池文件和 1,000 份宽池来源。原始文件与逐笔输出留在本机。下载由 `research.inputs` 与 `research.joint.acquire` 完成，包装脚本不下载。
2. 从工作目录运行 `venv/bin/python baseline/run_local.py` 复跑原池；原池退出参见 [正式退出入口](../../../../../docs/V4.2-EXITS.md)。
3. 运行 `OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 venv/bin/python broad/drive.py`。它验证完整输入后，先检查七日通路，再逐年回放并调用 `broad/assemble.py`。在输入和存储空间不足时，不会把部分股票冒充千股。
4. 宽池年段全部完成后，运行 `venv/bin/python exits/run_broad_exit.py`（按脚本入口指定年度），以及 `venv/bin/python factors/broad_factor_gate.py 2020 2021 2022 2023 2024 2025 2026`。运行会在本地写结果，不会下单、推送到 GitHub 或修改线上策略。

数据约 12 GB 下载量，尚需给派生缓存、订单及审计临时文件预留空间。不要把可重复性等同于实盘可实现性。
