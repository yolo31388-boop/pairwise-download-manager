# pairwise-download-manager

## 领域

应用开发

## 主题

多任务下载与续传

## 说明

并发按限流调度、恢复按分片续传、落地按冲突避让。

## 目录

- `desktop/__init__.py`
- `desktop/dlmanager.py`：15 个待实现函数，当前全部抛出 `NotImplementedError`
- `tests/test_dlmanager.py`：15 个参数化用例
- `conftest.py`：把仓库根目录加入 `sys.path`

## 运行

```bash
python -m pytest -q
```

初始状态：15 个用例全部失败。
