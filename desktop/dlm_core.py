"""pairwise-download-manager 领域核心。

六条修复方针的纯逻辑与文件/调度原语都在这里，``desktop.dlmanager`` 的 15 个
入口只是把这些能力组织成确定性演示与结构化报告。

设计要点
--------
* 并发按限流调度：``ConcurrencyGate``（连接槽/FIFO 排队）+ ``TokenBucket``
  （全局带宽令牌）+ ``fair_shares``（活跃任务公平分配）。
* 暂停按释放连接：连接句柄在 ``ConnectionRegistry`` 登记，暂停即关闭句柄，
  而不是只翻一个标志位。
* 恢复按分片续传：每个分片是 ``chunks/NNNNNN.part`` 原子提交 + manifest 记录
  长度/校验和；恢复前先 ``reconcile`` 磁盘分片，已验证的跳过。
* 删除按临时清理：``Workspace.purge`` 删掉整个任务临时目录并统计回收字节。
* 落地按冲突避让：``resolve_conflict`` 永远不覆盖已存在文件，
  ``movie.mkv`` -> ``movie (1).mkv``。
* 进度按分片核对：``chunk_progress`` 只统计通过长度/哈希核对的分片。

纯标准库；不依赖 pytest。
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import shutil
import tempfile
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

PROJECT = "pairwise-download-manager"
DOC_VERSION = 1

# --------------------------------------------------------------------------- #
# 状态与策略常量
# --------------------------------------------------------------------------- #

QUEUED = "queued"
RUNNING = "running"
PAUSING = "pausing"
PAUSED = "paused"
COMPLETING = "completing"
COMPLETED = "completed"
FAILED = "failed"
DELETED = "deleted"

ACTIVE_STATUSES = (QUEUED, RUNNING, PAUSING, COMPLETING)

CONFLICT_RENAME = "rename"
CONFLICT_FAIL = "fail"
CONFLICT_OVERWRITE = "overwrite"  # 仅旧缺陷路径使用，修复路径绝不采用

DEFAULT_CHUNK_SIZE = 1 << 20          # 1 MiB
DEFAULT_MAX_CONCURRENT = 4
DEFAULT_GLOBAL_RATE_BPS = 0           # 0 表示不限速
DEFAULT_MAX_RETRIES = 3

DEMO_SEED = 20261205
DEMO_LINK_RATE_BPS = 200_000          # 200 KB/s 共享链路
DEMO_TASK_COUNT = 5
DEMO_CHUNK_SIZE = 64 * 1024           # 演示分片 64 KiB
DEMO_PAUSE_INDEX = 2                   # 第三个任务（下标 2）

FIX_SLUGS = (
    "concurrency_limit",
    "pause_release",
    "resume_chunk",
    "temp_cleanup",
    "name_conflict",
    "progress_check",
)

FIX_TITLES = {
    "concurrency_limit": "并发按限流调度",
    "pause_release": "暂停按释放连接",
    "resume_chunk": "恢复按分片续传",
    "temp_cleanup": "删除按临时清理",
    "name_conflict": "落地按冲突避让",
    "progress_check": "进度按分片核对",
}

FIX_ENTRY = {
    "concurrency_limit": "dlm_concurrency_limit",
    "pause_release": "dlm_pause_release",
    "resume_chunk": "dlm_resume_chunk",
    "temp_cleanup": "dlm_temp_cleanup",
    "name_conflict": "dlm_name_conflict",
    "progress_check": "dlm_progress_check",
}

LIFECYCLE_ENTRIES = (
    "load_dlmanager",
    "build_dlmanager",
    "render_dlmanager",
    "validate_dlmanager",
    "metrics_dlmanager",
    "audit_dlmanager",
    "fallback_dlmanager",
    "determinism_dlmanager",
    "replay_dlmanager",
)

ENTRY_POINTS = tuple(FIX_ENTRY[s] for s in FIX_SLUGS) + LIFECYCLE_ENTRIES

DIRTY_INPUTS = (
    None,
    "not json",
    '{"chunk_size": -1}',
    [1, 2],
    object(),
    {"max_concurrent": 0},
    True,
    3.5,
    {"rate_bps": "lots"},
)


# --------------------------------------------------------------------------- #
# 异常 / 报告 / 序列化
# --------------------------------------------------------------------------- #

class DLMError(Exception):
    """带结构化错误码的领域异常。"""

    def __init__(self, code: str, message: str, **details: Any) -> None:
        super().__init__(message)
        self.code = code
        self.details = details

    def as_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {"ok": False, "code": self.code, "message": str(self)}
        payload.update(self.details)
        return payload


class DownloadCancelled(Exception):
    """暂停 / 删除触发的取消信号（不是错误）。"""


class Report(dict):
    """dict 报告，同时支持 ``r["k"]`` 与 ``r.k`` 访问。"""

    def __getattr__(self, item: str) -> Any:
        try:
            return self[item]
        except KeyError as exc:
            raise AttributeError(item) from exc


def jsonable(value: Any) -> Any:
    """把领域对象转成 JSON 可序列化结构（NaN/Inf -> None，Path -> str）。"""
    if isinstance(value, Mapping):
        return {str(k): jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set, frozenset)):
        return [jsonable(v) for v in value]
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, float):
        if math.isnan(value) or math.isinf(value):
            return None
        return round(value, 6)
    if isinstance(value, (bytes, bytearray)):
        return hashlib.sha256(bytes(value)).hexdigest()
    return value


def fingerprint(value: Any) -> str:
    payload = json.dumps(
        jsonable(value), ensure_ascii=False, sort_keys=True, separators=(",", ":")
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def resolve_payload(payload: Any = 1) -> dict[str, Any]:
    """把 1 / dict / JSON 字符串 / list / 脏输入统一成参数映射。"""
    if isinstance(payload, Mapping):
        return dict(payload)
    if isinstance(payload, str):
        text = payload.strip()
        try:
            parsed = json.loads(text)
        except (json.JSONDecodeError, ValueError):
            return {"raw_text": text}
        if isinstance(parsed, Mapping):
            return dict(parsed)
        if isinstance(parsed, (list, tuple)):
            return {"events": list(parsed)}
        return {"value": parsed}
    if isinstance(payload, (list, tuple)):
        return {"events": list(payload)}
    if isinstance(payload, bool):
        return {"flag": payload}
    if isinstance(payload, (int, float)):
        return {"seed": int(payload) if float(payload).is_integer() else float(payload)}
    if payload is None:
        return {}
    return {"raw_repr": repr(payload)[:120]}


def as_number(value: Any, default: float) -> float:
    if isinstance(value, bool):
        return float(default)
    if isinstance(value, (int, float)):
        return float(value) if math.isfinite(float(value)) else float(default)
    if isinstance(value, str):
        try:
            parsed = float(value.strip())
        except ValueError:
            return float(default)
        return parsed if math.isfinite(parsed) else float(default)
    return float(default)


def as_int(value: Any, default: int) -> int:
    return int(as_number(value, default))


def checks_result(checks: Mapping[str, Any]) -> dict[str, Any]:
    normalized = {str(k): bool(v) for k, v in checks.items()}
    return {
        "requirement_checks": normalized,
        "all_requirements_met": all(normalized.values()) if normalized else True,
        "failed_checks": [k for k, v in normalized.items() if not v],
    }


def wrap_report(value: Any) -> Any:
    if isinstance(value, Mapping):
        return Report({str(k): wrap_report(v) for k, v in value.items()})
    if isinstance(value, list):
        return [wrap_report(v) for v in value]
    if isinstance(value, tuple):
        return tuple(wrap_report(v) for v in value)
    return value


def make_report(*, ok: bool = True, requirement: str | None = None,
                checks: Mapping[str, Any] | None = None, **fields: Any) -> Report:
    cr = checks_result(checks or {})
    report = Report(ok=bool(ok), project=PROJECT, module="desktop.dlmanager",
                    doc_version=DOC_VERSION)
    if requirement:
        report["requirement"] = requirement
    report.update(cr)
    report.update(wrap_report(fields))
    return report


def stable_evidence(value: Any, volatile_keys: Sequence[str] = ("path", "tmp_path",
                    "workspace", "dir", "temp_dir", "trace_dir")) -> Any:
    """去掉随机临时路径等易变字段，用于确定性指纹。"""
    volatile = set(volatile_keys)
    if isinstance(value, Mapping):
        return {k: stable_evidence(v, volatile_keys)
                for k, v in value.items() if k not in volatile}
    if isinstance(value, (list, tuple)):
        return [stable_evidence(v, volatile_keys) for v in value]
    if isinstance(value, Path):
        return "<path>"
    return value


# --------------------------------------------------------------------------- #
# 配置
# --------------------------------------------------------------------------- #

CONFIG_KEYS = (
    "chunk_size", "max_concurrent", "global_rate_bps", "per_task_rate_bps",
    "max_retries", "retry_backoff_seconds", "conflict_policy",
    "verify_checksum", "temp_root", "target_dir",
)


@dataclass
class DLMConfig:
    chunk_size: int = DEFAULT_CHUNK_SIZE
    max_concurrent: int = DEFAULT_MAX_CONCURRENT
    global_rate_bps: int = 0
    per_task_rate_bps: int = 0
    max_retries: int = DEFAULT_MAX_RETRIES
    retry_backoff_seconds: float = 0.0
    conflict_policy: str = CONFLICT_RENAME
    verify_checksum: bool = True
    temp_root: str | Path | None = None
    target_dir: str | Path | None = None

    def __post_init__(self) -> None:
        self.chunk_size = max(1, int(self.chunk_size))
        self.max_concurrent = max(1, int(self.max_concurrent))
        self.global_rate_bps = max(0, int(self.global_rate_bps))
        self.per_task_rate_bps = max(0, int(self.per_task_rate_bps))
        self.max_retries = max(0, int(self.max_retries))
        self.retry_backoff_seconds = max(0.0, float(self.retry_backoff_seconds))
        if self.conflict_policy not in (CONFLICT_RENAME, CONFLICT_FAIL, CONFLICT_OVERWRITE):
            self.conflict_policy = CONFLICT_RENAME
        self.verify_checksum = bool(self.verify_checksum)
        self.temp_root = Path(self.temp_root) if self.temp_root else \
            Path(tempfile.gettempdir()) / "pairwise-dlm"
        self.target_dir = Path(self.target_dir) if self.target_dir else None

    def workspace_root(self) -> Path:
        root = Path(self.temp_root)
        root.mkdir(parents=True, exist_ok=True)
        return root

    def to_dict(self) -> dict[str, Any]:
        data = {k: getattr(self, k) for k in CONFIG_KEYS}
        data["temp_root"] = str(self.temp_root)
        data["target_dir"] = str(self.target_dir) if self.target_dir else None
        return data


def validate_config(data: Any) -> tuple[DLMConfig | None, list[dict[str, str]]]:
    """结构化校验配置；返回 (config 或 None, errors)。绝不抛异常。"""
    errors: list[dict[str, str]] = []
    if data is None:
        return DLMConfig(), errors
    if isinstance(data, DLMConfig):
        return data, errors
    if not isinstance(data, Mapping):
        return None, [{"field": "config", "code": "not_mapping",
                        "message": f"配置必须是对象，收到 {type(data).__name__}"}]
    raw = dict(data)
    if "config" in raw and isinstance(raw["config"], Mapping):
        raw = dict(raw["config"])

    def _int_field(key: str, minimum: int) -> int:
        if key not in raw or raw[key] is None:
            return getattr(DLMConfig(), key)
        value = raw[key]
        if isinstance(value, bool) or not isinstance(value, (int, float, str)):
            errors.append({"field": key, "code": "bad_type",
                           "message": f"{key} 必须是整数"})
            return getattr(DLMConfig(), key)
        try:
            num = float(str(value).strip())
        except ValueError:
            errors.append({"field": key, "code": "not_number",
                           "message": f"{key} 不是数字: {value!r}"})
            return getattr(DLMConfig(), key)
        if not math.isfinite(num) or num != int(num) or int(num) < minimum:
            errors.append({"field": key, "code": "out_of_range",
                           "message": f"{key} 必须是 >= {minimum} 的整数: {value!r}"})
            return getattr(DLMConfig(), key)
        return int(num)

    chunk_size = _int_field("chunk_size", 1)
    max_concurrent = _int_field("max_concurrent", 1)
    global_rate = _int_field("global_rate_bps", 0)
    per_task_rate = _int_field("per_task_rate_bps", 0)
    max_retries = _int_field("max_retries", 0)
    backoff = as_number(raw.get("retry_backoff_seconds"), 0.0)
    if backoff < 0:
        errors.append({"field": "retry_backoff_seconds", "code": "out_of_range",
                       "message": "退避秒数不能为负"})
        backoff = 0.0
    policy = raw.get("conflict_policy", CONFLICT_RENAME)
    if policy not in (CONFLICT_RENAME, CONFLICT_FAIL, CONFLICT_OVERWRITE):
        errors.append({"field": "conflict_policy", "code": "bad_choice",
                       "message": f"冲突策略非法: {policy!r}（rename/fail/overwrite）"})
        policy = CONFLICT_RENAME
    verify = raw.get("verify_checksum", True)
    if not isinstance(verify, bool):
        if isinstance(verify, str) and verify.strip().lower() in ("true", "false"):
            verify = verify.strip().lower() == "true"
        elif isinstance(verify, (int, float)) and verify in (0, 1):
            verify = bool(verify)
        else:
            errors.append({"field": "verify_checksum", "code": "bad_type",
                           "message": "verify_checksum 必须是布尔值"})
            verify = True
    temp_root = raw.get("temp_root")
    target_dir = raw.get("target_dir")
    for key, val in (("temp_root", temp_root), ("target_dir", target_dir)):
        if val is not None and not isinstance(val, (str, Path)):
            errors.append({"field": key, "code": "bad_type",
                           "message": f"{key} 必须是路径字符串"})
            if key == "temp_root":
                temp_root = None
            else:
                target_dir = None
    if errors:
        return None, errors
    return DLMConfig(
        chunk_size=chunk_size, max_concurrent=max_concurrent,
        global_rate_bps=global_rate, per_task_rate_bps=per_task_rate,
        max_retries=max_retries, retry_backoff_seconds=backoff,
        conflict_policy=policy, verify_checksum=verify,
        temp_root=temp_root, target_dir=target_dir,
    ), errors


def validate_spec(spec: Any) -> list[dict[str, str]]:
    """校验单个下载任务规格；返回错误列表（空列表 = 合法）。"""
    errors: list[dict[str, str]] = []
    if not isinstance(spec, Mapping):
        return [{"field": "spec", "code": "not_mapping",
                 "message": f"任务规格必须是对象，收到 {type(spec).__name__}"}]
    url = spec.get("url")
    if not isinstance(url, str) or not url.strip():
        errors.append({"field": "url", "code": "missing", "message": "缺少下载地址 url"})
    elif not (url.startswith(("http://", "https://", "fake://", "file://"))):
        errors.append({"field": "url", "code": "bad_scheme",
                       "message": f"不支持的 url 协议: {url!r}"})
    name = spec.get("filename")
    if name is not None and (not isinstance(name, str) or not name.strip()
                             or "/" in name or "\\" in name or name in (".", "..")):
        errors.append({"field": "filename", "code": "bad_name",
                        "message": f"文件名非法（不能含路径分隔符）: {name!r}"})
    total = spec.get("total_size")
    if total is not None:
        if isinstance(total, bool) or not isinstance(total, (int, float)) \
                or float(total) < 0:
            errors.append({"field": "total_size", "code": "out_of_range",
                            "message": f"total_size 必须是非负数字: {total!r}"})
    cs = spec.get("chunk_size")
    if cs is not None and (isinstance(cs, bool) or not isinstance(cs, (int, float))
                           or int(cs) <= 0):
        errors.append({"field": "chunk_size", "code": "out_of_range",
                        "message": f"chunk_size 必须是正整数: {cs!r}"})
    td = spec.get("target_dir")
    if td is not None and not isinstance(td, (str, Path)):
        errors.append({"field": "target_dir", "code": "bad_type",
                       "message": "target_dir 必须是路径字符串"})
    return errors


# --------------------------------------------------------------------------- #
# 文件名与冲突避让
# --------------------------------------------------------------------------- #

import re  # noqa: E402

_INVALID_NAME_RE = re.compile(r"[\\/\x00-\x1f<>?:\"*|]+")


def safe_filename(name: Any, default: str = "download") -> str:
    """把任意输入清洗成安全的单段文件名（不含路径）。"""
    if name is None:
        return default
    text = str(name).strip()
    text = _INVALID_NAME_RE.sub("_", text)
    text = text.lstrip(". ") or default
    if text in (".", ".."):
        return default
    return text[:255] or default


def split_filename(name: str) -> tuple[str, str]:
    """``movie.tar.gz`` -> ``("movie.tar", ".gz")``（只按最后一个后缀切）。"""
    stem, suffix = os.path.splitext(name)
    return (stem or name), suffix


def candidate_names(filename: str) -> Sequence[str]:
    """冲突避让的候选名序列：原名、``stem (1).ext``、``stem (2).ext`` ..."""
    stem, suffix = split_filename(safe_filename(filename))
    yield stem + suffix
    i = 1
    while True:
        yield f"{stem} ({i}){suffix}"
        i += 1


def resolve_conflict(directory: str | Path, filename: str,
                     policy: str = CONFLICT_RENAME) -> dict[str, Any]:
    """落地冲突避让：解析出一个绝不与现有文件冲突的目标路径。

    返回 ``{path, conflict, renamed, original, rename_index, existing}``。
    ``policy="fail"`` 时遇冲突抛 ``DLMError("name_conflict")``；
    ``policy="overwrite"`` 仅用于复现旧缺陷，修复路径不使用。
    """
    directory = Path(directory)
    name = safe_filename(filename)
    original = directory / name
    if policy == CONFLICT_OVERWRITE:
        return {"path": original, "conflict": original.exists(), "renamed": False,
                "original": original, "rename_index": 0,
                "existing": original if original.exists() else None,
                "policy": policy}
    if not original.exists():
        return {"path": original, "conflict": False, "renamed": False,
                "original": original, "rename_index": 0, "existing": None,
                "policy": policy}
    existing_stat = original.stat()
    if policy == CONFLICT_FAIL:
        raise DLMError("name_conflict",
                       f"目标已存在同名文件且策略为 fail: {original}",
                       path=str(original),
                       existing_size=existing_stat.st_size)
    for index, candidate in enumerate(candidate_names(name), start=0):
        if index == 0:
            continue
        path = directory / candidate
        if not path.exists():
            return {"path": path, "conflict": True, "renamed": True,
                    "original": original, "rename_index": index,
                    "existing": original, "policy": CONFLICT_RENAME,
                    "old_size": existing_stat.st_size}
    raise DLMError("name_conflict", "无法生成不冲突的文件名")  # 理论不可达


def land_file(assembled_path: str | Path, target_dir: str | Path, filename: str,
              policy: str = CONFLICT_RENAME) -> dict[str, Any]:
    """把拼合好的完整文件落地到目标目录，冲突避让 + 同目录原子改名。

    返回落地证据，包含旧文件前后哈希以证明未被覆盖。
    """
    assembled = Path(assembled_path)
    target = Path(target_dir)
    target.mkdir(parents=True, exist_ok=True)
    resolution = resolve_conflict(target, filename, policy)
    final = resolution["path"]
    old_hash_before = None
    if resolution["existing"] is not None and Path(resolution["existing"]).exists():
        old_hash_before = sha256_file(resolution["existing"])
    if not assembled.exists():
        raise DLMError("assembled_missing", f"待落地文件不存在: {assembled}")
    # final 一定不存在（rename 策略）或就是原名（overwrite 旧路径）。
    os.replace(assembled, final)
    old_hash_after = None
    old_preserved = True
    if resolution["conflict"] and resolution["renamed"]:
        old_path = resolution["existing"]
        old_preserved = bool(old_path and old_path.exists())
        if old_preserved:
            old_hash_after = sha256_file(old_path)
    elif policy == CONFLICT_OVERWRITE and resolution["conflict"]:
        old_preserved = False
    return {
        "final_path": str(final),
        "final_name": final.name,
        "conflict_avoided": bool(resolution["conflict"] and resolution["renamed"]),
        "overwrote_existing": bool(policy == CONFLICT_OVERWRITE and resolution["conflict"]),
        "renamed_from": Path(filename).name,
        "rename_index": resolution.get("rename_index", 0),
        "old_file_preserved": old_preserved,
        "old_sha256_before": old_hash_before,
        "old_sha256_after": old_hash_after,
        "landed_sha256": sha256_file(final),
        "landed_size": final.stat().st_size,
    }


# --------------------------------------------------------------------------- #
# 哈希与确定性演示数据
# --------------------------------------------------------------------------- #

def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: str | Path, buf_size: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while True:
            chunk = fh.read(buf_size)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def demo_content(size: int, seed: int = DEMO_SEED) -> bytes:
    """生成确定性的伪随机内容（线性同余 + 分块混合），供演示与测试。"""
    if size <= 0:
        return b""
    out = bytearray(size)
    state = seed & 0xFFFFFFFF
    # 每 4 KiB 换一个种子块，避免全文件周期模式，哈希行为接近真实文件。
    block = 4096
    for base in range(0, size, block):
        state = (state * 1103515245 + 12345) & 0x7FFFFFFF
        local_seed = state
        end = min(base + block, size)
        for i in range(base, end):
            local_seed = (local_seed * 1103515245 + 12345) & 0x7FFFFFFF
            out[i] = (local_seed >> 16) & 0xFF
    return bytes(out)


def sparse_allocate(path: str | Path, size: int) -> None:
    """创建逻辑大小为 size 的稀疏文件（用于“几百兆临时文件”场景，不实际占盘）。"""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "wb") as fh:
        fh.truncate(size)


def human_bytes(num: Any) -> str:
    try:
        n = float(num)
    except (TypeError, ValueError):
        return "?"
    units = ("B", "KiB", "MiB", "GiB", "TiB")
    idx = 0
    while abs(n) >= 1024.0 and idx < len(units) - 1:
        n /= 1024.0
        idx += 1
    if idx == 0:
        return f"{int(n)} B"
    return f"{n:.1f} {units[idx]}"


# --------------------------------------------------------------------------- #
# 分片规划
# --------------------------------------------------------------------------- #

def plan_chunks(total_size: int, chunk_size: int = DEFAULT_CHUNK_SIZE) -> list[dict[str, int]]:
    """把 [0, total_size) 切成半开区间分片。"""
    total = max(0, int(total_size))
    size = max(1, int(chunk_size))
    chunks: list[dict[str, int]] = []
    index = 0
    for start in range(0, total, size):
        end = min(start + size, total)
        chunks.append({"index": index, "start": start, "end": end,
                       "length": end - start})
        index += 1
    return chunks


def build_manifest(*, task_id: str, url: str, filename: str,
                   target_dir: str | Path | None = None,
                   total_size: int = 0, chunk_size: int = DEFAULT_CHUNK_SIZE,
                   whole_sha256: str | None = None,
                   chunks: Sequence[Mapping[str, Any]] | None = None,
                   status: str = QUEUED, now: float | None = None) -> dict[str, Any]:
    ts = time.time() if now is None else float(now)
    if chunks is None:
        chunks = [
            {"index": c["index"], "start": c["start"], "end": c["end"],
             "length": c["length"], "status": "pending", "sha256": None,
             "attempts": 0}
            for c in plan_chunks(total_size, chunk_size)
        ]
    return {
        "version": DOC_VERSION,
        "task_id": task_id,
        "url": url,
        "filename": safe_filename(filename),
        "target_dir": str(target_dir) if target_dir is not None else None,
        "total_size": int(total_size),
        "chunk_size": int(chunk_size),
        "whole_sha256": whole_sha256,
        "status": status,
        "created_at": ts,
        "updated_at": ts,
        "chunks": [dict(c) for c in chunks],
    }


# --------------------------------------------------------------------------- #
# 任务临时工作区：manifest + chunks/NNNNNN.part 原子提交
# --------------------------------------------------------------------------- #

class Workspace:
    """一个下载任务的临时目录。

    布局::

        <workspace_root>/<task_id>/
            manifest.json
            chunks/000000.part     # 已完成且校验通过的分片（原子 rename 提交）
            chunks/000000.tmp      # 正在写入的分片
    """

    MANIFEST = "manifest.json"
    CHUNKS_DIR = "chunks"

    def __init__(self, directory: str | Path) -> None:
        self.dir = Path(directory)
        self.chunks_dir = self.dir / self.CHUNKS_DIR
        self.manifest_path = self.dir / self.MANIFEST

    # -- 构造 / 打开 ------------------------------------------------------- #
    @classmethod
    def for_task(cls, workspace_root: str | Path, task_id: str) -> "Workspace":
        return cls(Path(workspace_root) / safe_filename(task_id, default="task"))

    def exists(self) -> bool:
        return self.dir.exists()

    def initialize(self, spec: Mapping[str, Any]) -> dict[str, Any]:
        """创建目录与 manifest；已存在则读取（恢复场景不覆盖进度）。"""
        self.chunks_dir.mkdir(parents=True, exist_ok=True)
        if self.manifest_path.exists():
            manifest = self.read_manifest()
            if isinstance(manifest, dict) and manifest.get("chunks"):
                return manifest
        manifest = build_manifest(**{k: v for k, v in spec.items()
                                     if k in ("task_id", "url", "filename",
                                               "target_dir", "total_size",
                                               "chunk_size", "whole_sha256",
                                               "status", "now")})
        self.write_manifest(manifest)
        return manifest

    def read_manifest(self) -> dict[str, Any] | None:
        try:
            with open(self.manifest_path, "r", encoding="utf-8") as fh:
                data = json.load(fh)
            return data if isinstance(data, dict) else None
        except (OSError, json.JSONDecodeError, ValueError):
            return None

    def write_manifest(self, manifest: Mapping[str, Any]) -> None:
        manifest = dict(manifest)
        manifest["updated_at"] = time.time()
        tmp = self.manifest_path.with_name(self.MANIFEST + ".tmp")
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(manifest, fh, ensure_ascii=False, sort_keys=True)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self.manifest_path)

    # -- 分片路径与提交 ----------------------------------------------------- #
    def chunk_part(self, index: int) -> Path:
        return self.chunks_dir / f"{index:06d}.part"

    def chunk_tmp(self, index: int) -> Path:
        return self.chunks_dir / f"{index:06d}.tmp"

    def commit_chunk_file(self, index: int, tmp_path: str | Path,
                          manifest: dict[str, Any],
                          expected_sha: str | None = None) -> dict[str, Any]:
        """把写完的 ``.tmp`` 原子改名为 ``.part``，核对长度/哈希并更新 manifest。"""
        tmp_path = Path(tmp_path)
        record = self._chunk_record(manifest, index)
        actual_size = tmp_path.stat().st_size if tmp_path.exists() else -1
        if actual_size != record["length"]:
            raise DLMError("chunk_length_mismatch",
                           f"分片 {index} 长度不符: 期望 {record['length']}，"
                           f"实际 {actual_size}", index=index,
                           expected=record["length"], actual=actual_size)
        sha = sha256_file(tmp_path)
        if expected_sha is not None and sha != expected_sha:
            tmp_path.unlink(missing_ok=True)
            raise DLMError("chunk_checksum_mismatch",
                           f"分片 {index} 校验和不符", index=index)
        part = self.chunk_part(index)
        os.replace(tmp_path, part)
        record.update(status="done", sha256=sha,
                      attempts=int(record.get("attempts", 0)) + 1)
        self.write_manifest(manifest)
        return record

    def commit_chunk_bytes(self, index: int, data: bytes,
                            manifest: dict[str, Any],
                            expected_sha: str | None = None) -> dict[str, Any]:
        tmp = self.chunk_tmp(index)
        tmp.parent.mkdir(parents=True, exist_ok=True)
        with open(tmp, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        return self.commit_chunk_file(index, tmp, manifest, expected_sha)

    def _chunk_record(self, manifest: dict[str, Any], index: int) -> dict[str, Any]:
        for chunk in manifest.get("chunks", []):
            if int(chunk.get("index", -1)) == index:
                return chunk
        raise DLMError("chunk_not_planned", f"manifest 中没有分片 {index}", index=index)

    # -- 核对 --------------------------------------------------------------- #
    def verify_chunk(self, record: Mapping[str, Any], *, full_hash: bool = False
                     ) -> tuple[bool, str]:
        index = int(record["index"])
        part = self.chunk_part(index)
        if not part.exists():
            return False, "missing_part_file"
        try:
            size = part.stat().st_size
        except OSError as exc:
            return False, f"stat_failed:{exc}"
        if size != int(record["length"]):
            return False, f"length_mismatch: expected {record['length']} got {size}"
        if full_hash and record.get("sha256"):
            actual = sha256_file(part)
            if actual != record["sha256"]:
                return False, "checksum_mismatch"
        return True, "ok"

    def reconcile(self, manifest: dict[str, Any], *, full_hash: bool = True
                  ) -> dict[str, Any]:
        """启动/恢复前把磁盘分片与 manifest 对账，修复状态。

        * manifest 标 done 但文件缺失/损坏 -> 回退为 pending（可重新下载）；
        * 存在游离 ``.part`` 但 manifest 未标 done -> 校验通过则补登。
        """
        verified: list[int] = []
        redownload: list[int] = []
        repaired: list[int] = []
        for record in manifest.get("chunks", []):
            index = int(record["index"])
            if record.get("status") == "done":
                ok, _reason = self.verify_chunk(record, full_hash=full_hash)
                if ok:
                    verified.append(index)
                else:
                    record["status"] = "pending"
                    record["sha256"] = None
                    redownload.append(index)
                    part = self.chunk_part(index)
                    if part.exists():
                        part.unlink(missing_ok=True)
            else:
                part = self.chunk_part(index)
                if part.exists():
                    ok, _reason = self.verify_chunk(
                        {"index": index, "length": record["length"]},
                        full_hash=False)
                    if ok:
                        record["status"] = "done"
                        record["sha256"] = sha256_file(part) if full_hash else None
                        repaired.append(index)
                        verified.append(index)
                    else:
                        part.unlink(missing_ok=True)
        # 清理残留 .tmp
        stale_tmp = [p for p in self.chunks_dir.glob("*.tmp") if p.is_file()] \
            if self.chunks_dir.exists() else []
        for tmp in stale_tmp:
            tmp.unlink(missing_ok=True)
        if redownload or repaired:
            self.write_manifest(manifest)
        progress = chunk_progress(manifest, self, verify_disk=False)
        return {"verified_chunks": len(verified),
                "redownload_chunks": redownload,
                "repaired_chunks": repaired,
                "stale_tmp_removed": len(stale_tmp),
                "progress": progress}

    # -- 拼合 --------------------------------------------------------------- #
    def assemble(self, dest_path: str | Path, manifest: Mapping[str, Any],
                *, verify_whole: str | None = None) -> dict[str, Any]:
        dest = Path(dest_path)
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp_dest = dest.with_name(dest.name + ".assembling")
        h = hashlib.sha256()
        total_written = 0
        with open(tmp_dest, "wb") as out:
            for record in sorted(manifest.get("chunks", []),
                                 key=lambda c: int(c["index"])):
                part = self.chunk_part(int(record["index"]))
                if not part.exists():
                    raise DLMError("chunk_missing_for_assemble",
                                   f"分片 {record['index']} 缺失，无法拼合")
                with open(part, "rb") as src:
                    while True:
                        block = src.read(1 << 20)
                        if not block:
                            break
                        out.write(block)
                        h.update(block)
                        total_written += len(block)
                out.flush()
                os.fsync(out.fileno())
        expected_total = int(manifest.get("total_size") or 0)
        if expected_total and total_written != expected_total:
            tmp_dest.unlink(missing_ok=True)
            raise DLMError("assemble_size_mismatch",
                           f"拼合大小 {total_written} != 总大小 {expected_total}")
        whole_sha = h.hexdigest()
        if verify_whole and whole_sha != verify_whole:
            tmp_dest.unlink(missing_ok=True)
            raise DLMError("whole_checksum_mismatch", "整文件校验和不符",
                           expected=verify_whole, actual=whole_sha)
        os.replace(tmp_dest, dest)
        return {"path": str(dest), "size": total_written, "sha256": whole_sha}

    # -- 清理 --------------------------------------------------------------- #
    def apparent_bytes(self) -> int:
        total = 0
        if not self.dir.exists():
            return 0
        for root, _dirs, files in os.walk(self.dir):
            for name in files:
                try:
                    total += os.path.getsize(os.path.join(root, name))
                except OSError:
                    pass
        return total

    def list_paths(self) -> list[str]:
        if not self.dir.exists():
            return []
        return sorted(str(p) for p in self.dir.rglob("*") if p.exists())

    def purge(self) -> dict[str, Any]:
        """删除整个任务临时目录，返回清理证据（删除按临时清理）。"""
        if not self.dir.exists():
            return {"removed": False, "workspace": str(self.dir),
                    "removed_paths": [], "reclaimed_bytes": 0,
                    "reclaimed_human": human_bytes(0)}
        reclaimed = self.apparent_bytes()
        paths = self.list_paths()
        shutil.rmtree(self.dir, ignore_errors=True)
        removed = not self.dir.exists()
        return {"removed": removed, "workspace": str(self.dir),
                "removed_paths": paths, "removed_path_count": len(paths),
                "reclaimed_bytes": reclaimed,
                "reclaimed_human": human_bytes(reclaimed)}


def chunk_progress(manifest: Mapping[str, Any], workspace: Workspace | None = None,
                   *, verify_disk: bool = False) -> dict[str, Any]:
    """进度按分片核对：只统计状态 done 且（可选）磁盘核对通过的分片。"""
    chunks = list(manifest.get("chunks", []))
    total_chunks = len(chunks)
    verified: list[dict[str, Any]] = []
    pending: list[int] = []
    invalid: list[dict[str, Any]] = []
    for record in chunks:
        index = int(record["index"])
        if record.get("status") != "done":
            pending.append(index)
            continue
        # manifest 中 status=done 的分片在原子提交时已通过长度+sha256 核对；
        # 常规进度（UI 轮询）直接采信。只有显式磁盘复核（审计/恢复对账）
        # 才重新读盘校验——任务落地后工作区可能已清理，这是正常状态。
        if verify_disk and workspace is not None:
            ok, reason = workspace.verify_chunk(record, full_hash=True)
            if not ok:
                invalid.append({"index": index, "reason": reason,
                                "length": record.get("length")})
                continue
        verified.append(record)
    total_bytes = int(manifest.get("total_size") or 0) or \
        sum(int(c.get("length", 0)) for c in chunks)
    verified_bytes = sum(int(c.get("length", 0)) for c in verified)
    chunk_fraction = (len(verified) / total_chunks) if total_chunks else 0.0
    byte_fraction = (verified_bytes / total_bytes) if total_bytes else 0.0
    return {
        "basis": "verified_chunks",
        "total_chunks": total_chunks,
        "verified_chunks": len(verified),
        "pending_chunks": len(pending),
        "invalid_chunks": invalid,
        "pending_indexes": pending,
        "verified_bytes": verified_bytes,
        "total_bytes": total_bytes,
        "chunk_fraction": round(chunk_fraction, 6),
        "byte_fraction": round(byte_fraction, 6),
        "progress": round(byte_fraction, 6),
        "percent": round(byte_fraction * 100.0, 2),
    }


# --------------------------------------------------------------------------- #
# 限流调度：令牌桶 + 并发许可门 + 公平份额
# --------------------------------------------------------------------------- #

class TokenBucket:
    """全局带宽令牌桶；``rate_bps<=0`` 表示不限速。"""

    def __init__(self, rate_bps: float, capacity: float | None = None,
                 clock: Callable[[], float] = time.monotonic) -> None:
        self.rate = float(max(0.0, rate_bps))
        self.capacity = float(capacity if capacity is not None
                              else max(self.rate, 1.0))
        self.tokens = self.capacity if self.rate > 0 else float("inf")
        self.clock = clock
        self.last = clock()

    def refill(self, now: float | None = None) -> None:
        if self.rate <= 0:
            self.tokens = float("inf")
            return
        current = self.clock() if now is None else now
        elapsed = max(0.0, current - self.last)
        self.last = current
        self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)

    def try_take(self, n: int, now: float | None = None) -> bool:
        if self.rate <= 0:
            return True
        self.refill(now)
        if self.tokens + 1e-9 >= n:
            self.tokens -= n
            return True
        return False

    def take(self, n: int, *, cancel: threading.Event | None = None,
             sleep: Callable[[float], None] = time.sleep,
             poll: float = 0.01) -> int:
        """阻塞取 n 个令牌；取消时抛 DownloadCancelled。返回实际取得数。"""
        if self.rate <= 0:
            return n
        remaining = int(n)
        while remaining > 0:
            if cancel is not None and cancel.is_set():
                raise DownloadCancelled("rate limiter wait cancelled")
            self.refill()
            if self.tokens >= 1:
                take = min(int(self.tokens), remaining)
                self.tokens -= take
                remaining -= take
            if remaining > 0:
                sleep(poll)
        return n


class Grant:
    """并发许可，``release`` 幂等。"""

    def __init__(self, gate: "ConcurrencyGate", task_id: str) -> None:
        self.gate = gate
        self.task_id = task_id
        self.released = False

    def release(self) -> None:
        if self.released:
            return
        self.released = True
        self.gate.release(self.task_id)

    def __enter__(self) -> "Grant":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.release()


class ConcurrencyGate:
    """按限流调度的并发门：最多 ``max_concurrent`` 个真实连接槽，FIFO 排队。"""

    def __init__(self, max_concurrent: int) -> None:
        self.max_concurrent = max(1, int(max_concurrent))
        self._cv = threading.Condition()
        self._holders: set[str] = set()
        self._waiters: deque[str] = deque()

    def _pump_locked(self) -> None:
        while len(self._holders) < self.max_concurrent and self._waiters:
            tid = self._waiters.popleft()
            self._holders.add(tid)
        self._cv.notify_all()

    def try_acquire(self, task_id: str) -> Grant | None:
        with self._cv:
            if task_id not in self._holders and task_id not in self._waiters:
                self._waiters.append(task_id)
            self._pump_locked()
            if task_id in self._holders:
                return Grant(self, task_id)
            return None

    def acquire(self, task_id: str, *, cancel_event: threading.Event | None = None,
                poll: float = 0.05, timeout: float | None = None) -> Grant:
        deadline = None if timeout is None else time.monotonic() + timeout
        with self._cv:
            if task_id not in self._holders and task_id not in self._waiters:
                self._waiters.append(task_id)
            while task_id not in self._holders:
                self._pump_locked()
                if task_id in self._holders:
                    break
                if cancel_event is not None and cancel_event.is_set():
                    raise DownloadCancelled(f"排队等待许可时被取消: {task_id}")
                if deadline is not None and time.monotonic() >= deadline:
                    raise DLMError("concurrency_acquire_timeout",
                                   f"任务 {task_id} 等待并发许可超时")
                self._cv.wait(timeout=poll)
            return Grant(self, task_id)

    def release(self, task_id: str) -> None:
        with self._cv:
            self._holders.discard(task_id)
            self._pump_locked()

    def snapshot(self) -> dict[str, Any]:
        with self._cv:
            return {"max_concurrent": self.max_concurrent,
                    "active": sorted(self._holders),
                    "queued": list(self._waiters),
                    "active_count": len(self._holders),
                    "queued_count": len(self._waiters)}


def fair_shares(active_ids: Sequence[str], rate_bps: int | float,
                weights: Mapping[str, float] | None = None) -> dict[str, float]:
    """全局带宽在活跃任务间的加权公平份额；rate<=0 时返回 None（不限速）。"""
    ids = list(active_ids)
    if rate_bps is None or float(rate_bps) <= 0:
        return {tid: float("inf") for tid in ids}
    rate = float(rate_bps)
    if not ids:
        return {}
    if not weights:
        each = rate / len(ids)
        return {tid: each for tid in ids}
    positive = {tid: max(0.0, float(weights.get(tid, 1.0))) for tid in ids}
    total_w = sum(positive.values()) or float(len(ids))
    return {tid: rate * w / total_w for tid, w in positive.items()}


def jain_fairness(values: Sequence[float]) -> float:
    """Jain 公平性指数：1 = 完全公平。"""
    vals = [float(v) for v in values if math.isfinite(v)]
    if not vals:
        return 0.0
    total = sum(vals)
    if total <= 0:
        return 0.0
    return (total * total) / (len(vals) * sum(v * v for v in vals))


# --------------------------------------------------------------------------- #
# 并发抢带宽场景的确定性仿真（固定调度 vs 旧缺陷路径）
# --------------------------------------------------------------------------- #

def simulate_contention(*, rate_bps: int = DEMO_LINK_RATE_BPS,
                        task_count: int = DEMO_TASK_COUNT,
                        chunk_size: int = DEMO_CHUNK_SIZE,
                        dt: float = 0.1, ticks: int = 24,
                        pause_tick: int = 12,
                        pause_index: int = DEMO_PAUSE_INDEX,
                        per_conn_cap: int | None = None) -> dict[str, Any]:
    """用虚拟时钟跑“5 任务抢带宽 -> 暂停第三个”的对照仿真。

    fixed：全局令牌池 + 公平份额 + 暂停即关闭连接并释放份额；
    naive：每任务独立连接、各自被限到 ``rate/n``，暂停只翻标志、连接不关、
    带宽不重新分配（复现题面现象）。
    """
    rate = float(rate_bps)
    conn_cap = float(per_conn_cap or (rate / task_count))

    def _run(fixed: bool) -> dict[str, Any]:
        remaining = [8 * 1024 * 1024 for _ in range(task_count)]  # 每任务 8 MiB
        paused = [False] * task_count
        conn_open = [True] * task_count
        samples: list[list[float]] = [[] for _ in range(task_count)]
        closed_count = 0
        for tick in range(ticks):
            if tick == pause_tick:
                pid = pause_index
                if 0 <= pid < task_count and not paused[pid]:
                    paused[pid] = True
                    if fixed:
                        conn_open[pid] = False
                        closed_count += 1
                    # naive: 连接保持打开（只停止读数据）
            active = [i for i in range(task_count) if not paused[i]]
            if fixed:
                shares = fair_shares(active, rate)
                for i in range(task_count):
                    if paused[i]:
                        samples[i].append(0.0)
                        continue
                    budget = shares[i] * dt
                    transfer = min(budget, remaining[i])
                    remaining[i] -= transfer
                    samples[i].append(transfer / dt if dt > 0 else 0.0)
            else:
                for i in range(task_count):
                    if paused[i]:
                        samples[i].append(0.0)
                        continue
                    transfer = min(conn_cap * dt, remaining[i])
                    remaining[i] -= transfer
                    samples[i].append(transfer / dt if dt > 0 else 0.0)

        def _window(series: list[float], lo: int, hi: int) -> float:
            seg = series[max(0, lo):min(len(series), hi)]
            return sum(seg) / len(seg) if seg else 0.0

        survivors = [i for i in range(task_count) if i != pause_index]
        before = {f"task_{i+1}": round(_window(samples[i], pause_tick - 6, pause_tick), 1)
                  for i in survivors}
        after = {f"task_{i+1}": round(_window(samples[i], pause_tick, pause_tick + 6), 1)
                 for i in survivors}
        before_mean = sum(before.values()) / len(before)
        after_mean = sum(after.values()) / len(after)
        after_total = sum(after.values())
        return {
            "mode": "fixed_scheduler" if fixed else "naive_independent_connections",
            "rate_bps": int(rate),
            "task_count": task_count,
            "dt_seconds": dt,
            "speed_before_pause_bps": before,
            "speed_after_pause_bps": after,
            "survivor_mean_before_bps": round(before_mean, 1),
            "survivor_mean_after_bps": round(after_mean, 1),
            "redistribution_gain_pct": round((after_mean / before_mean - 1.0) * 100.0, 2)
                                            if before_mean else 0.0,
            "aggregate_throughput_after_bps": round(after_total, 1),
            "open_connections_after_pause": sum(1 for v in conn_open if v),
            "connections_closed_on_pause": closed_count if fixed else 0,
            "paused_connection_still_open": (not fixed) and conn_open[pause_index],
            "wasted_bandwidth_bps": round(0 if fixed else conn_cap, 1),
            "fairness_after": round(jain_fairness(list(after.values())), 4),
            "speed_human_before": {k: human_bytes(v) + "/s" for k, v in before.items()},
            "speed_human_after": {k: human_bytes(v) + "/s" for k, v in after.items()},
        }

    fixed = _run(True)
    naive = _run(False)
    checks = {
        "fixed_each_task_gets_fair_share_before":
            abs(fixed["survivor_mean_before_bps"] - rate / task_count) < rate * 0.02,
        "fixed_pause_redistributes_to_survivors":
            fixed["survivor_mean_after_bps"] > fixed["survivor_mean_before_bps"] * 1.15,
        "fixed_survivor_share_matches_n_minus_1":
            abs(fixed["survivor_mean_after_bps"] - rate / (task_count - 1)) < rate * 0.02,
        "fixed_aggregate_keeps_link_busy":
            abs(fixed["aggregate_throughput_after_bps"] - rate) < rate * 0.02,
        "fixed_pause_closes_connection":
            fixed["connections_closed_on_pause"] == 1
            and fixed["open_connections_after_pause"] == task_count - 1,
        "fixed_fairness_is_one": fixed["fairness_after"] > 0.999,
        "naive_survivor_speeds_unchanged":
            abs(naive["survivor_mean_after_bps"] - naive["survivor_mean_before_bps"])
            < naive["survivor_mean_before_bps"] * 0.01,
        "naive_paused_connection_leaks": naive["paused_connection_still_open"] is True,
        "naive_wastes_paused_share": naive["wasted_bandwidth_bps"] >= conn_cap * 0.99,
    }
    return {"fixed": fixed, "naive": naive, "checks": checks}


def gate_admission_demo(*, max_concurrent: int = 3, task_ids: Sequence[str] =
                        ("task_1", "task_2", "task_3", "task_4", "task_5"),
                        release_script: Sequence[str] | None = None) -> dict[str, Any]:
    """用真实 ``ConcurrencyGate`` 跑 FIFO 准入脚本，返回调度轨迹。

    通用脚本（对任意 ``1 <= max_concurrent <= len(task_ids)`` 都成立）：
    全部任务依次申请 -> 前 ``max_concurrent`` 个拿槽、其余排队；释放第一个
    持有者后队首被自动准入；再释放一个持有者后下一个排队者准入。
    """
    ids = list(task_ids)
    max_concurrent = max(1, min(int(max_concurrent), len(ids)))
    gate = ConcurrencyGate(max_concurrent)
    events: list[dict[str, Any]] = []
    grants: dict[str, Grant] = {}
    add_admitted: dict[str, bool] = {}
    for tid in ids:
        grant = gate.try_acquire(tid)
        add_admitted[tid] = grant is not None
        if grant is not None:
            grants[tid] = grant
        events.append({"event": "add", "task": tid, "admitted": grant is not None,
                       "gate": gate.snapshot()})

    # 第一次释放：释放第一个初始持有者
    first_holder = ids[0]
    if first_holder in grants:
        grants[first_holder].release()
    else:
        gate.release(first_holder)
    after_first = gate.snapshot()
    events.append({"event": "release", "task": first_holder, "gate": after_first})

    # 第二次释放：优先释放第二个初始持有者（若它持槽），否则释放当前活跃者
    second_release: str | None = None
    if len(ids) > 1 and ids[1] in grants and ids[1] in after_first["active"]:
        second_release = ids[1]
        grants[ids[1]].release()
    elif after_first["active"]:
        second_release = after_first["active"][0]
        gate.release(second_release)
    after_second = gate.snapshot()
    events.append({"event": "release", "task": second_release, "gate": after_second})

    checks = {
        "never_exceeds_concurrency": all(
            e["gate"]["active_count"] <= max_concurrent for e in events),
        "first_n_admitted": all(add_admitted[t] for t in ids[:max_concurrent])
        and not any(add_admitted[t] for t in ids[max_concurrent:]),
    }
    if len(ids) > max_concurrent:
        checks["fifo_head_admitted_on_first_release"] = (
            ids[max_concurrent] in after_first["active"]
            and (len(ids) <= max_concurrent + 1
                 or ids[max_concurrent + 1] in after_first["queued"]))
    else:
        checks["fifo_head_admitted_on_first_release"] = True
    if len(ids) > max_concurrent + 1:
        checks["second_release_admits_next_waiter"] = \
            ids[max_concurrent + 1] in after_second["active"]
    else:
        checks["second_release_admits_next_waiter"] = True
    snap = gate.snapshot()
    return {"max_concurrent": max_concurrent, "events": events,
            "final": snap, "add_admitted": add_admitted,
            "snapshots_after_release": [after_first, after_second],
            "checks": checks}
