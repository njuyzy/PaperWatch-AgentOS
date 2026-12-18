# PaperWatch

按订阅从论文源采集论文，生成附摘要证据的中文简报。支持 Python 3.10+，运行环境为 Linux 或 macOS。

## 使用

新状态目录的源列表为空。注册 arXiv、Crossref 或 Europe PMC 时会自动识别驱动。阅读 Agent 默认使用 DeepSeek 的 `deepseek-flash`；请在启动主管的终端配置密钥。

```bash
export DEEPSEEK_API_KEY='<DeepSeek API 密钥>'
python3 paperwatch.py source add https://arxiv.org --name arxiv
python3 paperwatch.py subscription add os-papers --source arxiv --topic scheduling
python3 paperwatch.py run os-papers
python3 paperwatch.py status
```

用 `source list` 查看注册清单，`source show <源名>` 查看配置。注册记录保存在 `<状态目录>/state.sqlite` 的 `sources` 表，默认状态目录为 `.paperwatch`。

用 `python3 paperwatch.py serve` 启动每日调度。初始订阅列表为空，可通过命令行注册订阅，也可编辑 `subscriptions.json`。默认报告目录为 `.paperwatch/reports/`。全部命令见[命令行使用说明](命令行使用说明.md)。

## 验收

```bash
python3 -m tests.verify_sources  # 只测三个公开论文源，无需密钥
python3 -m tests.verify          # 含 DeepSeek 调用、证据校验和重复运行检查
```

验收使用 2025-11-02 至 2025-11-08 的真实论文和临时数据库。带模型的验收会产生 API 用量；加 `--recovery` 可额外验证进程中断恢复。
