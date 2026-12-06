# pairwise-download-manager

## 领域

应用开发

## 主题

多任务下载与续传

## 本次 Feedback 任务：多任务下载的六类缺陷修复

用户反馈的六类缺陷与修复原则（核心实现于 `desktop/dlm_core.py` 与
`desktop/dlm_engine.py`，15 个入口在 `desktop/dlmanager.py`；纯标准库、
确定性演示，`f(1)` 即跑对照场景并返回结构化报告）：

| # | 缺陷现象 | 修复原则 | 入口函数（`f(1)` 跑确定性 demo） |
|---|---------|---------|--------------------------------|
| 1 | 五个大文件同时抢带宽，每个只有几十 KB/s；暂停第三个后其余四个速度不变，带宽被浪费 | 并发按限流调度：全局令牌桶限定总带宽，活跃任务按公平份额分配；并发许可门 + FIFO 排队；暂停释放份额后自动重分配 | `dlm_concurrency_limit` |
| 2 | 暂停只改 UI 标志，连接仍挂着，带宽不释放 | 暂停按释放连接：置取消位 + `ConnectionRegistry.close_task` 关闭全部 socket/response + 工作线程 join + 释放并发许可，分片与清单保留 | `dlm_pause_release` |
| 3 | 恢复下载进度从零开始，已下载分片被丢弃 | 恢复按分片续传：`manifest.json` + `chunks/NNNNNN.part` 原子提交（长度+sha256）；恢复前 `reconcile` 对账，已验证分片跳过，只对缺失区间发 Range 请求 | `dlm_resume_chunk` |
| 4 | 删除正在下载的任务后，几百兆临时文件留在磁盘 | 删除按临时清理：停线程、关连接、释放许可后 `Workspace.purge` 删除整个任务目录，返回回收字节数与路径清单 | `dlm_temp_cleanup` |
| 5 | 完成文件移动到目标目录时同名文件已存在，直接覆盖用户旧文件 | 落地按冲突避让：`resolve_conflict` 永不覆盖，`movie.mkv` → `movie (1).mkv` → `movie (2).mkv`；同目录 staging + 原子改名，保留旧文件哈希证据 | `dlm_name_conflict` |
| 6 | 进度按原始字节计数器显示，丢失/损坏分片也算完成 | 进度按分片核对：`chunk_progress` 只统计通过长度/哈希核对的分片；`verify_disk`/reconcile 检出缺失与损坏并安排重下 | `dlm_progress_check` |

另有九个生命周期入口：`load_dlmanager`（清单加载+重启对账+损坏文档跳过）、
`build_dlmanager`（8 步修复时间线）、`render_dlmanager`（面板视图模型）、
`validate_dlmanager`（配置/规格字段级校验）、`metrics_dlmanager`（fixed vs
naive 量化指标）、`audit_dlmanager`（六修复逐条审计）、
`fallback_dlmanager`（脏输入结构化安全兜底）、`determinism_dlmanager`
（重复运行指纹一致）、`replay_dlmanager`（事件流回放九项不变量）。

## 目录

- `desktop/__init__.py`
- `desktop/dlm_core.py`：配置/报告/冲突避让/分片规划/`Workspace`/进度核对/
  `TokenBucket`/`ConcurrencyGate`/公平份额/抢带宽对照仿真
- `desktop/dlm_engine.py`：`ConnectionRegistry`、`FakeTransport`、
  `HttpTransport`（Range）、`DownloadTask`（暂停/恢复/删除/落地）、`DownloadEngine`
- `desktop/dlmanager.py`：15 个入口与确定性场景报告
- `tests/test_dlmanager.py`：15 个参数化契约用例（`fn(1) is not None`）
- `tests/test_dlmanager_fixes.py`：90 个行为回归用例（含真实本地 HTTP
  Range 服务器的暂停/续传端到端、真实 socket 释放、线程化 FIFO 门）
- `conftest.py`：把仓库根目录加入 `sys.path`

## 运行

```bash
python -m pytest -q
```

结果：105 个用例全部通过（15 契约 + 90 行为回归）。

独立行为自检（仓库外，不依赖 pytest，205 项检查）：

```bash
python3 -I /home/zhangfeng/feedback/dlmanager_selfcheck/behavior_check.py
```

初始状态：15 个入口全部抛出 `NotImplementedError`，15 个契约用例全部失败。
