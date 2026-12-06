"""下载引擎：连接登记、传输抽象、任务生命周期与调度接线。

入口报告里的确定性场景直接复用这里的真实类（文件落盘、分片提交、连接关闭）；
``tests/test_dlmanager_fixes.py`` 还用本机 HTTP 服务器做了端到端验证。
"""
from __future__ import annotations

import hashlib
import threading
import time
import urllib.error
import urllib.request
import uuid
from collections import deque
from pathlib import Path
from typing import Any, Callable, Mapping, Protocol

from .dlm_core import (
    ACTIVE_STATUSES, COMPLETED, COMPLETING, CONFLICT_RENAME, DELETED, FAILED,
    PAUSED, PAUSING, QUEUED, RUNNING, DLMConfig, DLMError, DownloadCancelled,
    ConcurrencyGate, TokenBucket, Workspace, chunk_progress, land_file,
    plan_chunks, safe_filename, sha256_bytes,
)

STATUS_LABELS = {
    QUEUED: "排队中",
    RUNNING: "下载中",
    "pausing": "暂停中",
    PAUSED: "已暂停",
    COMPLETING: "落地中",
    COMPLETED: "已完成",
    FAILED: "失败",
    DELETED: "已删除",
}


# --------------------------------------------------------------------------- #
# 连接登记：暂停 = 关闭句柄
# --------------------------------------------------------------------------- #

class ConnectionHandle:
    """一条被登记的连接（HTTP response / socket / 假连接）。"""

    def __init__(self, *, conn_id: str, task_id: str, kind: str,
                 close_cb: Callable[[], Any], meta: Mapping[str, Any] | None = None
                 ) -> None:
        self.conn_id = conn_id
        self.task_id = task_id
        self.kind = kind
        self._close_cb = close_cb
        self.meta = dict(meta or {})
        self.closed = False
        self.opened_monotonic = time.monotonic()

    def close(self) -> bool:
        if self.closed:
            return False
        self.closed = True
        try:
            self._close_cb()
        except Exception:  # 关闭路径必须吞掉异常，保证暂停流程继续
            pass
        return True

    def as_dict(self) -> dict[str, Any]:
        return {"conn_id": self.conn_id, "task_id": self.task_id, "kind": self.kind,
                "closed": self.closed, "meta": self.meta}


class ConnectionRegistry:
    def __init__(self) -> None:
        self._handles: dict[str, ConnectionHandle] = {}
        self._lock = threading.Lock()
        self._seq = 0

    def open(self, task_id: str, kind: str, close_cb: Callable[[], Any],
             **meta: Any) -> ConnectionHandle:
        with self._lock:
            self._seq += 1
            conn_id = f"conn-{self._seq:04d}"
            handle = ConnectionHandle(conn_id=conn_id, task_id=task_id, kind=kind,
                                     close_cb=close_cb, meta=meta)
            self._handles[conn_id] = handle
            return handle

    def close_task(self, task_id: str) -> list[dict[str, Any]]:
        """关闭某任务的全部活动连接，返回被关闭的句柄证据。"""
        closed: list[dict[str, Any]] = []
        with self._lock:
            handles = [h for h in self._handles.values() if h.task_id == task_id]
        for handle in handles:
            if handle.close():
                closed.append(handle.as_dict())
        return closed

    def close_all(self) -> int:
        with self._lock:
            handles = list(self._handles.values())
        n = 0
        for handle in handles:
            n += int(handle.close())
        return n

    def snapshot(self, task_id: str | None = None) -> list[dict[str, Any]]:
        with self._lock:
            handles = list(self._handles.values())
        if task_id is not None:
            handles = [h for h in handles if h.task_id == task_id]
        return [h.as_dict() for h in handles]

    def active_count(self, task_id: str | None = None) -> int:
        return sum(1 for h in self.snapshot(task_id) if not h["closed"])


# --------------------------------------------------------------------------- #
# 限速链（全局桶 + 每任务桶）
# --------------------------------------------------------------------------- #

class RateLimitChain:
    def __init__(self, buckets: Sequence[TokenBucket] | None = None) -> None:
        self.buckets = list(buckets or [])

    def take(self, n: int, *, cancel: threading.Event | None = None) -> int:
        for bucket in self.buckets:
            bucket.take(n, cancel=cancel)
        return n


# --------------------------------------------------------------------------- #
# 传输抽象
# --------------------------------------------------------------------------- #

class Transport(Protocol):
    def probe(self, url: str) -> dict[str, Any]: ...
    def fetch_range(self, url: str, start: int, end: int,
                    sink: Callable[[bytes], None], *, cancel: threading.Event,
                    registry: ConnectionRegistry, task_id: str,
                    limiter: RateLimitChain | None = None) -> int: ...


class FakeTransport:
    """内存源传输：确定性、可取消、会登记连接，供场景与测试使用。"""

    def __init__(self, sources: Mapping[str, bytes] | None = None, *,
                 piece_size: int = 4096, delay: float = 0.0) -> None:
        self.sources: dict[str, bytes] = dict(sources or {})
        self.piece_size = max(1, int(piece_size))
        self.delay = max(0.0, float(delay))
        self.bytes_served = 0
        self.range_requests: list[tuple[str, int, int]] = []

    def add_source(self, url: str, data: bytes) -> "FakeTransport":
        self.sources[url] = data
        return self

    def _source(self, url: str) -> bytes:
        if url not in self.sources:
            raise DLMError("unknown_source", f"FakeTransport 没有源: {url}")
        return self.sources[url]

    def probe(self, url: str) -> dict[str, Any]:
        data = self._source(url)
        return {"url": url, "total_size": len(data), "supports_range": True,
                "whole_sha256": sha256_bytes(data)}

    def fetch_range(self, url: str, start: int, end: int,
                    sink: Callable[[bytes], None], *, cancel: threading.Event,
                    registry: ConnectionRegistry, task_id: str,
                    limiter: RateLimitChain | None = None) -> int:
        data = self._source(url)
        if start < 0 or end > len(data) or start >= end:
            raise DLMError("bad_range", f"非法区间 [{start},{end}) / 总长 {len(data)}")
        self.range_requests.append((url, start, end))
        handle = registry.open(task_id, "fake", lambda: None,
                               range=[start, end], transport="fake")
        served = 0
        try:
            for off in range(start, end, self.piece_size):
                if cancel.is_set():
                    raise DownloadCancelled(f"分片传输中取消 {task_id} [{start},{end})")
                piece = data[off:min(off + self.piece_size, end)]
                if limiter is not None:
                    limiter.take(len(piece), cancel=cancel)
                sink(piece)
                served += len(piece)
                self.bytes_served += len(piece)
                if self.delay:
                    time.sleep(self.delay)
            return served
        finally:
            handle.close()


class HttpTransport:
    """真实 HTTP 传输：Range 分片、连接登记、暂停时关闭 response。"""

    def __init__(self, timeout: float = 30.0,
                 user_agent: str = "pairwise-dlm/1.0") -> None:
        self.timeout = timeout
        self.user_agent = user_agent

    def _request(self, url: str, headers: Mapping[str, str] | None = None
                 ) -> urllib.request.Request:
        hdrs = {"User-Agent": self.user_agent}
        if headers:
            hdrs.update(headers)
        return urllib.request.Request(url, headers=hdrs)

    def probe(self, url: str) -> dict[str, Any]:
        try:
            resp = urllib.request.urlopen(self._request(url, {"Range": "bytes=0-0"}),
                                         timeout=self.timeout)
        except urllib.error.HTTPError as exc:
            if exc.code not in (200, 206):
                raise DLMError("probe_failed", f"探测失败 HTTP {exc.code}", url=url) from exc
            resp = exc
        try:
            status = getattr(resp, "status", None) or getattr(resp, "code", 200)
            content_range = resp.headers.get("Content-Range", "")
            total = 0
            if content_range and "/" in content_range:
                try:
                    total = int(content_range.rsplit("/", 1)[1])
                except ValueError:
                    total = 0
            if not total:
                total = int(resp.headers.get("Content-Length") or 0)
            return {"url": url, "total_size": total,
                    "supports_range": status == 206 or bool(content_range),
                    "whole_sha256": None}
        finally:
            close = getattr(resp, "close", None)
            if callable(close):
                close()

    def fetch_range(self, url: str, start: int, end: int,
                    sink: Callable[[bytes], None], *, cancel: threading.Event,
                    registry: ConnectionRegistry, task_id: str,
                    limiter: RateLimitChain | None = None) -> int:
        # HTTP Range 是闭区间：[start, end) -> bytes=start-(end-1)
        req = self._request(url, {"Range": f"bytes={start}-{end - 1}"})
        try:
            resp = urllib.request.urlopen(req, timeout=self.timeout)
        except urllib.error.HTTPError as exc:
            raise DLMError("http_error", f"HTTP {exc.code} 拉取分片失败",
                           url=url, status=exc.code) from exc
        status = getattr(resp, "status", None) or getattr(resp, "code", 200)
        if status == 200 and start != 0:
            resp.close()
            raise DLMError("range_not_supported",
                           "服务器忽略 Range 头返回 200，无法按分片续传", url=url)
        if status not in (200, 206):
            resp.close()
            raise DLMError("http_error", f" unexpected status {status}", url=url)
        handle = registry.open(task_id, "http", resp.close,
                               range=[start, end], status=status)
        served = 0
        try:
            while True:
                if cancel.is_set():
                    raise DownloadCancelled(f"HTTP 分片传输中取消 {task_id}")
                block = resp.read(65536)
                if not block:
                    break
                if limiter is not None:
                    limiter.take(len(block), cancel=cancel)
                sink(block)
                served += len(block)
            return served
        finally:
            handle.close()


# --------------------------------------------------------------------------- #
# 下载任务
# --------------------------------------------------------------------------- #

class DownloadTask:
    def __init__(self, engine: "DownloadEngine", spec: Mapping[str, Any]) -> None:
        self.engine = engine
        self.config: DLMConfig = engine.config
        self.registry: ConnectionRegistry = engine.registry
        self.gate: ConcurrencyGate = engine.gate
        self.transport: Transport = engine.transport
        self.spec: dict[str, Any] = dict(spec)
        self.task_id = str(spec.get("task_id") or f"dlm-{uuid.uuid4().hex[:10]}")
        self.url = str(spec.get("url") or "")
        self.filename = safe_filename(spec.get("filename")
                                      or Path(self.url.split("?", 1)[0]).name
                                      or "download")
        self.target_dir = spec.get("target_dir") or self.config.target_dir
        self.chunk_size = int(spec.get("chunk_size") or self.config.chunk_size)
        self.whole_sha256 = spec.get("whole_sha256")
        self.workspace = Workspace.for_task(self.config.workspace_root(), self.task_id)
        self.cancel_event = threading.Event()
        self.thread: threading.Thread | None = None
        self.grant = None
        self.status: str = QUEUED
        self.error: dict[str, Any] | None = None
        self.manifest: dict[str, Any] | None = None
        self.final_path: str | None = None
        self.bytes_received = 0          # 朴素字节计数器（仅用于对照展示）
        self.connections_opened = 0
        self.pause_evidence: dict[str, Any] | None = None
        self.delete_report: dict[str, Any] | None = None
        self.reconcile_report: dict[str, Any] | None = None
        self.landing: dict[str, Any] | None = None
        self._speed_samples: deque[tuple[float, int]] = deque(maxlen=256)
        self._speed_lock = threading.Lock()
        per_task_bucket = TokenBucket(self.config.per_task_rate_bps) \
            if self.config.per_task_rate_bps > 0 else None
        buckets = [b for b in (engine.global_bucket, per_task_bucket) if b is not None]
        self.limiter = RateLimitChain(buckets) if buckets else None

    # -- 视图 --------------------------------------------------------------- #
    @property
    def speed_bps(self) -> float:
        now = time.monotonic()
        with self._speed_lock:
            while self._speed_samples and now - self._speed_samples[0][0] > 1.0:
                self._speed_samples.popleft()
            if len(self._speed_samples) < 2:
                return 0.0
            t0, b0 = self._speed_samples[0]
            t1, b1 = self._speed_samples[-1]
            dt = max(1e-6, t1 - t0)
            return max(0.0, (b1 - b0) / dt)

    def _account_bytes(self, n: int) -> None:
        self.bytes_received += n
        with self._speed_lock:
            self._speed_samples.append((time.monotonic(), self.bytes_received))

    def progress(self, *, verify_disk: bool = False) -> dict[str, Any]:
        manifest = self.manifest or self.workspace.read_manifest()
        if not manifest:
            return {"basis": "verified_chunks", "total_chunks": 0,
                    "verified_chunks": 0, "pending_chunks": 0, "invalid_chunks": [],
                    "pending_indexes": [], "verified_bytes": 0,
                    "total_bytes": int(self.spec.get("total_size") or 0),
                    "chunk_fraction": 0.0, "byte_fraction": 0.0, "progress": 0.0,
                    "percent": 0.0}
        return chunk_progress(manifest, self.workspace, verify_disk=verify_disk)

    def view(self) -> dict[str, Any]:
        prog = self.progress()
        return {
            "task_id": self.task_id,
            "name": self.filename,
            "url": self.url,
            "status": self.status,
            "status_label": STATUS_LABELS.get(self.status, self.status),
            "progress": prog["progress"],
            "percent": prog["percent"],
            "verified_chunks": prog["verified_chunks"],
            "total_chunks": prog["total_chunks"],
            "pending_chunks": prog["pending_chunks"],
            "invalid_chunks": len(prog["invalid_chunks"]),
            "verified_bytes": prog["verified_bytes"],
            "total_bytes": prog["total_bytes"],
            "speed_bps": round(self.speed_bps, 1),
            "speed_human": f"{self.speed_bps / 1024:.1f} KiB/s" if self.speed_bps else "0 B/s",
            "connections_open": self.registry.active_count(self.task_id),
            "connections_recorded": len(self.registry.snapshot(self.task_id)),
            "bytes_received_counter": self.bytes_received,
            "final_path": self.final_path,
            "error": self.error,
        }

    # -- 生命周期 ----------------------------------------------------------- #
    def start(self) -> "DownloadTask":
        if self.thread is not None and self.thread.is_alive():
            return self
        self.cancel_event.clear()
        self.thread = threading.Thread(target=self._worker, name=f"dlm-{self.task_id}",
                                        daemon=True)
        self.thread.start()
        return self

    def pause(self, *, join_timeout: float = 8.0) -> dict[str, Any]:
        """暂停按释放连接：置取消位 + 立即关闭该任务全部连接 + 等工作线程退出。"""
        if self.status == COMPLETED or self.status == DELETED:
            return {"paused": False, "reason": f"status_{self.status}",
                    "connections_closed": [], "connections_closed_count": 0}
        self.cancel_event.set()
        closed = self.registry.close_task(self.task_id)
        if self.thread is not None and self.thread.is_alive():
            self.thread.join(timeout=join_timeout)
        if self.status in (QUEUED, RUNNING, "pausing"):
            self.status = PAUSED
        self._persist_status(PAUSED)
        self.pause_evidence = {
            "paused": True,
            "connections_closed": closed,
            "connections_closed_count": len(closed),
            "connections_still_open": self.registry.active_count(self.task_id),
            "workspace_preserved": self.workspace.exists(),
            "progress_after_pause": self.progress(),
        }
        return self.pause_evidence

    def resume(self) -> dict[str, Any]:
        """恢复按分片续传：重新对账磁盘分片后继续，已验证分片不重下。"""
        if self.status != PAUSED:
            return {"resumed": False, "reason": f"status_{self.status}"}
        self.error = None
        self.status = QUEUED
        self.cancel_event.clear()
        self.start()
        return {"resumed": True, "task_id": self.task_id,
                "resume_basis": "verified_chunks",
                "progress_before_resume": self.progress()}

    def delete(self, *, join_timeout: float = 8.0) -> dict[str, Any]:
        """删除按临时清理：停线程、关连接、释放许可、删整个临时目录。"""
        self.cancel_event.set()
        closed = self.registry.close_task(self.task_id)
        if self.thread is not None and self.thread.is_alive():
            self.thread.join(timeout=join_timeout)
        if self.grant is not None:
            self.grant.release()
            self.grant = None
        report = self.workspace.purge()
        self.status = DELETED
        self.delete_report = report
        return {"deleted": True, "task_id": self.task_id, **report,
                "connections_closed": closed,
                "connections_closed_count": len(closed)}

    # -- 工作线程 ----------------------------------------------------------- #
    def _manifest_spec(self) -> dict[str, Any]:
        return {"task_id": self.task_id, "url": self.url, "filename": self.filename,
                "target_dir": self.target_dir,
                "total_size": int(self.spec.get("total_size") or 0),
                "chunk_size": self.chunk_size,
                "whole_sha256": self.whole_sha256, "status": QUEUED}

    def _prepare(self) -> None:
        info = self.transport.probe(self.url)
        total = int(self.spec.get("total_size") or info.get("total_size") or 0)
        self.manifest = self.workspace.initialize({
            **self._manifest_spec(), "total_size": total,
            "whole_sha256": self.whole_sha256 or info.get("whole_sha256"),
        })
        # 旧 manifest 若缺少分片计划（或大小变化），按当前分片大小补全。
        if total and (not self.manifest.get("chunks")
                      or int(self.manifest.get("total_size") or 0) != total):
            self.manifest["total_size"] = total
            self.manifest["chunk_size"] = self.chunk_size
            self.manifest["chunks"] = [
                {"index": c["index"], "start": c["start"], "end": c["end"],
                 "length": c["length"], "status": "pending", "sha256": None,
                 "attempts": 0}
                for c in plan_chunks(total, self.chunk_size)]
            self.workspace.write_manifest(self.manifest)
        self.reconcile_report = self.workspace.reconcile(self.manifest, full_hash=True)

    def _download_chunk(self, record: dict[str, Any]) -> dict[str, Any]:
        index = int(record["index"])
        tmp = self.workspace.chunk_tmp(index)
        hasher = hashlib.sha256()
        written = 0

        def sink(piece: bytes) -> None:
            nonlocal written
            fh.write(piece)
            hasher.update(piece)
            written += len(piece)
            self._account_bytes(len(piece))

        with open(tmp, "wb") as fh:
            try:
                served = self.transport.fetch_range(
                    self.url, int(record["start"]), int(record["end"]), sink,
                    cancel=self.cancel_event, registry=self.registry,
                    task_id=self.task_id, limiter=self.limiter)
                fh.flush()
                import os
                os.fsync(fh.fileno())
            except DownloadCancelled:
                raise
            except Exception as exc:
                if self.cancel_event.is_set():
                    raise DownloadCancelled(str(exc)) from exc
                raise DLMError("chunk_fetch_failed",
                               f"分片 {index} 拉取失败: {exc}", index=index) from exc
        if written != int(record["length"]):
            tmp.unlink(missing_ok=True)
            raise DLMError("chunk_length_mismatch",
                           f"分片 {index} 写入 {written} != 期望 {record['length']}")
        record["sha256"] = hasher.hexdigest()
        return self.workspace.commit_chunk_file(index, tmp, self.manifest,
                                                expected_sha=record.get("expected_sha256"))

    def _finish(self) -> dict[str, Any]:
        self.status = COMPLETING
        self._persist_status(COMPLETING)
        target = Path(self.target_dir or self.config.target_dir
                      or Path.cwd() / "Downloads")
        target.mkdir(parents=True, exist_ok=True)
        staging = target / f".dlm-staging-{self.task_id}-{self.filename}"
        assembled = self.workspace.assemble(
            staging, self.manifest,
            verify_whole=self.manifest.get("whole_sha256"))
        landing = land_file(staging, target, self.filename,
                             policy=self.config.conflict_policy)
        self.landing = landing
        self.final_path = landing["final_path"]
        self.manifest["status"] = COMPLETED
        self.manifest["final_path"] = self.final_path
        self.manifest["landing"] = {k: v for k, v in landing.items()
                                    if k not in ("old_sha256_before", "old_sha256_after",
                                                  "landed_sha256")}
        try:
            self.workspace.write_manifest(self.manifest)
        except OSError:
            pass
        self.workspace.purge()  # 落地成功后临时分片全部清理
        self.status = COMPLETED
        return landing

    def _persist_status(self, status: str) -> None:
        try:
            manifest = self.manifest or self.workspace.read_manifest()
            if isinstance(manifest, dict):
                manifest["status"] = status
                self.workspace.write_manifest(manifest)
        except OSError:
            pass

    def _mark_paused(self) -> None:
        self.status = PAUSED
        self._persist_status(PAUSED)

    def _mark_failed(self, exc: BaseException) -> None:
        self.status = FAILED
        self.error = {"code": getattr(exc, "code", "download_failed"),
                      "message": str(exc)}
        self._persist_status(FAILED)

    def _worker(self) -> None:
        try:
            self.grant = self.gate.acquire(self.task_id,
                                            cancel_event=self.cancel_event)
            if self.cancel_event.is_set():
                self._mark_paused()
                return
            self.status = RUNNING
            self._prepare()
            assert self.manifest is not None
            for record in self.manifest["chunks"]:
                if self.cancel_event.is_set():
                    raise DownloadCancelled("分片循环前检测到取消")
                if record.get("status") == "done":
                    ok, _reason = self.workspace.verify_chunk(record)
                    if ok:
                        continue
                self._download_chunk(record)
            self._finish()
        except DownloadCancelled:
            self._mark_paused()
        except Exception as exc:  # 工作线程不能把异常吞掉成无声失败
            self._mark_failed(exc)
        finally:
            if self.grant is not None:
                self.grant.release()
                self.grant = None


# --------------------------------------------------------------------------- #
# 引擎
# --------------------------------------------------------------------------- #

class DownloadEngine:
    def __init__(self, config: DLMConfig | Mapping[str, Any] | None = None,
                 transport: Transport | None = None) -> None:
        if config is None:
            self.config = DLMConfig()
        elif isinstance(config, DLMConfig):
            self.config = config
        else:
            from .dlm_core import validate_config
            cfg, errors = validate_config(config)
            if errors or cfg is None:
                raise DLMError("bad_config", "配置校验失败", errors=errors)
            self.config = cfg
        self.transport: Transport = transport or HttpTransport()
        self.registry = ConnectionRegistry()
        self.gate = ConcurrencyGate(self.config.max_concurrent)
        self.global_bucket = TokenBucket(self.config.global_rate_bps) \
            if self.config.global_rate_bps > 0 else None
        self.tasks: dict[str, DownloadTask] = {}

    def add(self, spec: Mapping[str, Any]) -> DownloadTask:
        from .dlm_core import validate_spec
        errors = validate_spec(spec)
        if errors:
            raise DLMError("invalid_spec", "任务规格非法", errors=errors)
        task = DownloadTask(self, spec)
        self.tasks[task.task_id] = task
        return task

    def get(self, task_id: str) -> DownloadTask:
        if task_id not in self.tasks:
            raise DLMError("task_not_found", f"没有任务 {task_id}", task_id=task_id)
        return self.tasks[task_id]

    def pause(self, task_id: str) -> dict[str, Any]:
        return self.get(task_id).pause()

    def resume(self, task_id: str) -> dict[str, Any]:
        return self.get(task_id).resume()

    def delete(self, task_id: str) -> dict[str, Any]:
        return self.get(task_id).delete()

    def views(self) -> list[dict[str, Any]]:
        return [t.view() for t in self.tasks.values()]

    def load_persisted(self) -> list[dict[str, Any]]:
        """扫描 workspace_root 下的 manifest，恢复为可续传的 PAUSED 任务。"""
        root = self.config.workspace_root()
        restored: list[dict[str, Any]] = []
        if not root.exists():
            return restored
        for manifest_path in sorted(root.glob("*/manifest.json")):
            task_dir = manifest_path.parent
            try:
                import json
                manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError, ValueError):
                continue
            if not isinstance(manifest, dict) or not manifest.get("chunks"):
                continue
            task_id = str(manifest.get("task_id") or task_dir.name)
            if task_id in self.tasks:
                continue
            task = DownloadTask(self, {
                "task_id": task_id,
                "url": manifest.get("url", ""),
                "filename": manifest.get("filename", task_dir.name),
                "target_dir": manifest.get("target_dir"),
                "total_size": manifest.get("total_size", 0),
                "chunk_size": manifest.get("chunk_size", self.config.chunk_size),
                "whole_sha256": manifest.get("whole_sha256"),
            })
            task.manifest = manifest
            task.workspace = Workspace(task_dir)
            task.status = PAUSED if manifest.get("status") in (RUNNING, QUEUED, PAUSING,
                                                               COMPLETING, PAUSED) \
                else str(manifest.get("status") or PAUSED)
            self.tasks[task_id] = task
            rec = task.workspace.reconcile(manifest, full_hash=True)
            task.reconcile_report = rec
            restored.append(task.view())
        return restored

    def shutdown(self, *, delete_temp: bool = False) -> None:
        self.registry.close_all()
        for task in list(self.tasks.values()):
            if task.thread is not None and task.thread.is_alive():
                task.cancel_event.set()
                task.thread.join(timeout=3.0)
        if delete_temp:
            for task in list(self.tasks.values()):
                task.workspace.purge()
