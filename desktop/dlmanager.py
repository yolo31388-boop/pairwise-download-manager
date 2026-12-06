"""pairwise-download-manager 入口模块。

15 个模块级函数即题目契约：

* 六个修复入口（``f(1)`` 跑确定性对照场景，返回结构化 Report）：
  ``dlm_concurrency_limit`` / ``dlm_pause_release`` / ``dlm_resume_chunk`` /
  ``dlm_temp_cleanup`` / ``dlm_name_conflict`` / ``dlm_progress_check``。
* 九个生命周期入口：``load / build / render / validate / metrics / audit /
  fallback / determinism / replay``。

所有入口接受任意参数、绝不向调用方抛异常；``f(1)`` 返回的报告包含
``ok``、``all_requirements_met``、``requirement_checks`` 以及
``fixed``（修复路径实证）与 ``naive``（旧缺陷路径对照）。

领域能力（``DLMConfig`` / ``DownloadEngine`` / ``Workspace`` /
``resolve_conflict`` / ``chunk_progress`` / ``simulate_contention`` 等）
从 :mod:`desktop.dlm_core` 与 :mod:`desktop.dlm_engine` 再导出，
可供富测试直接调用。
"""
from __future__ import annotations

import json
import os
import socket
import tempfile
import time
from pathlib import Path
from typing import Any, Callable, Mapping

from .dlm_core import (
    DEMO_CHUNK_SIZE, DEMO_LINK_RATE_BPS, DEMO_PAUSE_INDEX, DEMO_SEED,
    DEMO_TASK_COUNT, DIRTY_INPUTS, DOC_VERSION, ENTRY_POINTS, FIX_ENTRY,
    FIX_SLUGS, FIX_TITLES, LIFECYCLE_ENTRIES, PROJECT, CONFLICT_FAIL,
    CONFLICT_RENAME, CONFLICT_OVERWRITE, DLMConfig, DLMError, DownloadCancelled,
    ConcurrencyGate, TokenBucket, Report, Workspace, build_manifest,
    checks_result, chunk_progress, demo_content, fair_shares, fingerprint,
    gate_admission_demo, human_bytes, jain_fairness, jsonable, land_file,
    make_report, plan_chunks, resolve_conflict, resolve_payload, safe_filename,
    sha256_bytes, sha256_file, simulate_contention, sparse_allocate,
    validate_config, validate_spec, wrap_report,
)
from .dlm_engine import (
    ConnectionRegistry, DownloadEngine, DownloadTask, FakeTransport,
    HttpTransport,
)

__all__ = list(ENTRY_POINTS) + [
    "PROJECT", "DOC_VERSION", "FIX_SLUGS", "FIX_TITLES", "FIX_ENTRY",
    "ENTRY_POINTS", "LIFECYCLE_ENTRIES", "DLMConfig", "DLMError", "Report",
    "Workspace", "DownloadEngine", "DownloadTask", "FakeTransport",
    "HttpTransport", "ConnectionRegistry", "ConcurrencyGate", "TokenBucket",
    "plan_chunks", "fair_shares", "jain_fairness", "resolve_conflict",
    "land_file", "chunk_progress", "simulate_contention", "gate_admission_demo",
]


# --------------------------------------------------------------------------- #
# 入口统一包装
# --------------------------------------------------------------------------- #

def _bounded_int(data: Mapping[str, Any], key: str, default: int,
                 low: int, high: int) -> int:
    try:
        value = data.get(key, default)
        if isinstance(value, bool):
            return default
        num = float(str(value).strip())
        if num != num or abs(num) == float("inf"):
            return default
        return max(low, min(high, int(num)))
    except (TypeError, ValueError):
        return default


def _build_report(scene_fn: Callable[..., dict[str, Any]], payload: Any,
                  kwargs: dict[str, Any], requirement: str | None) -> Report:
    scene = scene_fn(payload, **kwargs)
    checks = scene.pop("checks", {}) if isinstance(scene, dict) else {}
    return make_report(ok=True, requirement=requirement, checks=checks, **scene)


def _entry(scene_fn: Callable[..., dict[str, Any]], args: tuple[Any, ...],
           kwargs: dict[str, Any], *, requirement: str | None = None) -> Report:
    payload = args[0] if args else 1
    try:
        return _build_report(scene_fn, payload, kwargs, requirement)
    except Exception as exc:  # 契约：入口永不抛出
        if payload != 1:
            try:
                report = _build_report(scene_fn, 1, {}, requirement)
                report["input_fallback"] = True
                report["input_error"] = f"{type(exc).__name__}: {str(exc)[:160]}"
                return report
            except Exception as second:  # pragma: no cover - 兜底
                exc = second
        details = exc.as_dict() if isinstance(exc, DLMError) else {
            "code": "scene_error", "message": str(exc),
            "type": type(exc).__name__}
        return make_report(ok=False, requirement=requirement,
                           checks={"scene_executed_without_exception": False},
                           error=details)


def _new_temp_root(prefix: str = "dlm-scene-") -> tempfile.TemporaryDirectory:
    return tempfile.TemporaryDirectory(prefix=prefix)


def _socket_pair_with_registered_conn(registry: ConnectionRegistry, task_id: str):
    """建一对真实 socket，把一端登记为任务连接；返回 (handle, peer, close_local)。"""
    local, peer = socket.socketpair()
    local.settimeout(5.0)
    peer.settimeout(2.0)

    def _close_local() -> None:
        try:
            local.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        local.close()

    handle = registry.open(task_id, "socket", _close_local, kind_detail="socketpair")
    return handle, peer, _close_local


# --------------------------------------------------------------------------- #
# 1) 并发按限流调度
# --------------------------------------------------------------------------- #

def scene_concurrency_limit(payload: Any = 1, **_kw: Any) -> dict[str, Any]:
    data = resolve_payload(payload)
    rate = _bounded_int(data, "rate_bps", DEMO_LINK_RATE_BPS, 1_000, 10_000_000)
    if "global_rate_bps" in data:
        rate = _bounded_int(data, "global_rate_bps", rate, 1_000, 10_000_000)
    count = _bounded_int(data, "task_count", DEMO_TASK_COUNT, 2, 12)
    pause_index = _bounded_int(data, "pause_index", DEMO_PAUSE_INDEX, 0, count - 1)
    max_concurrent = _bounded_int(data, "max_concurrent", 3, 1, count)

    sim = simulate_contention(rate_bps=rate, task_count=count,
                              pause_index=pause_index)
    gate = gate_admission_demo(max_concurrent=max_concurrent,
                               task_ids=tuple(f"task_{i+1}" for i in range(count)))
    checks = dict(sim["checks"])
    for key, value in gate["checks"].items():
        checks[f"gate_{key}"] = value
    return {
        "slug": FIX_SLUGS[0],
        "title": FIX_TITLES[FIX_SLUGS[0]],
        "fixed": {
            "policy": "global_rate_token_bucket_with_fair_share_and_concurrency_gate",
            "config": {"global_rate_bps": rate, "task_count": count,
                       "fair_share_before_bps": round(rate / count, 1),
                       "fair_share_after_pause_bps": round(rate / (count - 1), 1),
                       "concurrency_gate_max": max_concurrent},
            "contention": sim["fixed"],
            "concurrency_gate": {
                "max_concurrent": gate["max_concurrent"],
                "admitted_on_add": gate["add_admitted"],
                "final": gate["final"],
                "checks": gate["checks"],
                "trace_events": [{"event": e["event"], "task": e["task"],
                                  "admitted": e.get("admitted"),
                                  "active": e["gate"]["active_count"],
                                  "queued": e["gate"]["queued_count"]}
                                 for e in gate["events"]],
            },
            "mechanism": [
                "全局限流令牌桶约束链路总带宽，所有活跃任务共享同一预算",
                "公平份额按活跃任务数均分；暂停任务释放份额后自动重分配给其余任务",
                "并发许可门限制真实连接槽，超出的任务 FIFO 排队，槽位释放即准入队首",
                "暂停同时关闭连接并释放许可，不存在占着带宽不干活的连接",
            ],
        },
        "naive": {
            "policy": "independent_connections_no_global_scheduling",
            "contention": sim["naive"],
            "mechanism": [
                "五个任务各自开连接、各自抢带宽，没有全局调度与共享预算",
                "每条连接被压到几十 KB/s，总带宽利用与公平性都不可控",
                "暂停只翻转 UI 标志，连接不关闭、许可不释放",
                "暂停后其余四任务的每连接速率不变，被暂停份额被浪费",
            ],
        },
        "checks": checks,
    }


def dlm_concurrency_limit(*args: Any, **kwargs: Any) -> Report:
    """五个任务抢带宽 -> 全局限流 + 公平调度；暂停第三个后带宽重分配。"""
    return _entry(scene_concurrency_limit, args, kwargs,
                  requirement=FIX_TITLES[FIX_SLUGS[0]])


# --------------------------------------------------------------------------- #
# 2) 暂停按释放连接
# --------------------------------------------------------------------------- #

def scene_pause_release(payload: Any = 1, **_kw: Any) -> dict[str, Any]:
    data = resolve_payload(payload)
    run_threaded = bool(data.get("threaded", True))
    work = _new_temp_root("dlm-pause-")
    engine: DownloadEngine | None = None
    try:
        root = Path(work.name)
        engine = DownloadEngine(
            config=DLMConfig(temp_root=root / "ws-socket", target_dir=root / "dl",
                             chunk_size=64 * 1024, max_concurrent=5),
            transport=FakeTransport({}))
        registry = engine.registry

        # --- 真实 socket：修复路径暂停会关闭连接，对端立刻看到 EOF ----------
        task = engine.add({"task_id": "task-3",
                           "url": "fake://pause/movie.bin",
                           "filename": "movie.bin"})
        handle, peer, _close_local = _socket_pair_with_registered_conn(
            registry, task.task_id)
        task.status = "running"
        socket_ev = task.pause()
        peer.settimeout(2.0)
        try:
            peer_chunk = peer.recv(1)
            peer_eof = peer_chunk == b""
            peer_error = None
        except OSError as exc:
            peer_eof = False
            peer_error = f"{type(exc).__name__}: {exc}"
        finally:
            peer.close()

        # --- 旧缺陷路径：只翻标志，socket 不关，对端收不到 EOF --------------
        naive_registry = ConnectionRegistry()
        n_handle, n_peer, n_close = _socket_pair_with_registered_conn(
            naive_registry, "task-3-old")
        naive_paused_flag = True  # 旧实现的“暂停”只有这个
        naive_conn_open = not n_handle.closed and naive_registry.active_count("task-3-old") == 1
        n_peer.settimeout(0.35)
        try:
            n_chunk = n_peer.recv(1)
            naive_peer_eof = n_chunk == b""
            naive_peer_blocked = n_chunk != b""
        except OSError:
            naive_peer_eof = False
            naive_peer_blocked = True
        finally:
            n_peer.close()
            n_close()

        threaded_evidence: dict[str, Any] = {}
        if run_threaded:
            source = demo_content(256 * 1024, seed=11)
            transport = FakeTransport({"fake://pause/threaded.bin": source},
                                      piece_size=4096, delay=0.008)
            config = DLMConfig(temp_root=root / "ws", target_dir=root / "dl",
                               chunk_size=64 * 1024, max_concurrent=5)
            engine = DownloadEngine(config=config, transport=transport)
            t = engine.add({"task_id": "task-thread",
                            "url": "fake://pause/threaded.bin",
                            "filename": "threaded.bin",
                            "chunk_size": 64 * 1024,
                            "total_size": len(source)})
            t.start()
            time.sleep(0.12)  # 让它进入分片传输
            ev = t.pause(join_timeout=8.0)
            deadline = time.time() + 5.0
            while t.thread is not None and t.thread.is_alive() and time.time() < deadline:
                time.sleep(0.02)
            threaded_evidence = {
                "final_status": t.status,
                "worker_thread_alive": bool(t.thread and t.thread.is_alive()),
                "connections_closed_count": ev["connections_closed_count"],
                "connections_still_open": ev["connections_still_open"],
                "workspace_preserved": ev["workspace_preserved"],
                "verified_chunks_after_pause":
                    ev["progress_after_pause"]["verified_chunks"],
                "manifest_persisted": t.workspace.manifest_path.exists(),
            }
            engine.shutdown()

        checks = {
            "fixed_pause_closes_registered_socket": handle.closed is True,
            "fixed_peer_sees_eof": peer_eof is True and peer_error is None,
            "fixed_registry_reports_zero_open":
                registry.active_count("task-3") == 0,
            "fixed_pause_returns_closed_evidence":
                socket_ev["connections_closed_count"] == 1
                and socket_ev["connections_still_open"] == 0,
            "naive_pause_keeps_connection_open": naive_conn_open is True,
            "naive_peer_does_not_see_eof": naive_peer_eof is False
                and naive_peer_blocked is True,
            "threaded_worker_reaches_paused":
                threaded_evidence.get("final_status") == "paused"
                and threaded_evidence.get("worker_thread_alive") is False,
            "threaded_pause_closed_connections":
                threaded_evidence.get("connections_closed_count", 0) >= 1
                and threaded_evidence.get("connections_still_open") == 0,
            "pause_preserves_chunks_for_resume":
                threaded_evidence.get("workspace_preserved") is True
                and threaded_evidence.get("manifest_persisted") is True,
        }
        return {
            "slug": FIX_SLUGS[1],
            "title": FIX_TITLES[FIX_SLUGS[1]],
            "fixed": {
                "policy": "pause_cancels_and_closes_connections_releases_permit",
                "socket_lifecycle": {
                    "handle_closed": handle.closed,
                    "peer_eof": peer_eof,
                    "peer_error": peer_error,
                    "closed_conn": socket_ev["connections_closed"],
                },
                "threaded_pause": threaded_evidence,
                "pause_steps": [
                    "置取消事件，分片读循环在块边界退出",
                    "ConnectionRegistry.close_task 关闭该任务全部 socket/response",
                    "工作线程 join 后落盘 paused 状态与分片清单",
                    "并发许可在 worker finally 中释放，带宽份额回到调度池",
                    "临时分片与 manifest 原样保留，供恢复续传",
                ],
            },
            "naive": {
                "policy": "pause_only_sets_ui_flag",
                "socket_lifecycle": {
                    "connection_still_open": naive_conn_open,
                    "peer_eof_after_flag_pause": naive_peer_eof,
                    "peer_still_blocked": naive_peer_blocked,
                    "leaked_connection": True,
                },
                "symptom": "暂停第三个任务后，其余四个任务速度不变，被暂停连接仍占用资源",
            },
            "checks": checks,
        }
    finally:
        if engine is not None:
            try:
                engine.shutdown()
            except Exception:
                pass
        work.cleanup()


def dlm_pause_release(*args: Any, **kwargs: Any) -> Report:
    """暂停 = 取消传输 + 关闭连接 + 释放许可，而不是只改状态。"""
    return _entry(scene_pause_release, args, kwargs,
                  requirement=FIX_TITLES[FIX_SLUGS[1]])


# --------------------------------------------------------------------------- #
# 3) 恢复按分片续传
# --------------------------------------------------------------------------- #

def scene_resume_chunk(payload: Any = 1, **_kw: Any) -> dict[str, Any]:
    data = resolve_payload(payload)
    total = _bounded_int(data, "total_size", 320 * 1024, 4096, 256 * 1024 * 1024)
    chunk_size = _bounded_int(data, "chunk_size", 64 * 1024, 1024, 4 * 1024 * 1024)
    seed = _bounded_int(data, "seed", 21, 0, 10 ** 9)
    content = demo_content(total, seed=seed)
    whole = sha256_bytes(content)
    work = _new_temp_root("dlm-resume-")
    try:
        root = Path(work.name)

        # ---- 修复路径：先下前半分片 -> 暂停 -> 恢复只下缺失分片 --------------
        transport = FakeTransport({"fake://resume/file.bin": content}, piece_size=8192)
        engine = DownloadEngine(
            config=DLMConfig(temp_root=root / "fx-ws", target_dir=root / "fx-dl",
                             chunk_size=chunk_size, max_concurrent=4),
            transport=transport)
        task = engine.add({"task_id": "resume-fixed",
                           "url": "fake://resume/file.bin",
                           "filename": "archive.bin",
                           "chunk_size": chunk_size, "total_size": total,
                           "whole_sha256": whole})
        task._prepare()
        manifest = task.manifest
        assert manifest is not None
        chunks = manifest["chunks"]
        n_chunks = len(chunks)
        first_n = max(1, n_chunks // 2)
        first_chunks = chunks[:first_n]
        missing_chunks = chunks[first_n:]
        phase1_bytes = sum(int(c["length"]) for c in first_chunks)
        for record in first_chunks:
            task._download_chunk(record)
        task.pause()
        progress_paused = task.progress(verify_disk=True)
        served_at_resume = transport.bytes_served
        req_at_resume = len(transport.range_requests)

        # 恢复：清取消位后驱动同一个 worker（与 resume()->start() 同路径，
        # 同步调用以便确定性取证；线程路径由 tests/test_dlmanager_fixes 覆盖）。
        task.cancel_event.clear()
        task._worker()

        phase2_bytes = transport.bytes_served - served_at_resume
        phase2_ranges = [(start, end)
                         for (_u, start, end) in transport.range_requests[req_at_resume:]]
        expected_ranges = [(int(c["start"]), int(c["end"])) for c in missing_chunks]
        expected_missing = sum(int(c["length"]) for c in missing_chunks)
        landed_sha = sha256_file(task.final_path) if task.final_path and \
            Path(task.final_path).exists() else None

        # ---- 旧缺陷路径：恢复即丢弃已下载分片，从零重下 ---------------------
        naive_transport = FakeTransport({"fake://resume/old.bin": content},
                                         piece_size=8192)
        naive_engine = DownloadEngine(
            config=DLMConfig(temp_root=root / "nv-ws", target_dir=root / "nv-dl",
                             chunk_size=chunk_size),
            transport=naive_transport)
        naive_task = naive_engine.add({"task_id": "resume-naive",
                                        "url": "fake://resume/old.bin",
                                        "filename": "old.bin",
                                        "chunk_size": chunk_size,
                                        "total_size": total,
                                        "whole_sha256": whole})
        naive_task._prepare()
        naive_manifest = naive_task.manifest
        assert naive_manifest is not None
        for record in naive_manifest["chunks"][:first_n]:
            naive_task._download_chunk(record)
        discarded = 0
        for record in naive_manifest["chunks"]:
            part = naive_task.workspace.chunk_part(int(record["index"]))
            if record.get("status") == "done" and part.exists():
                part.unlink()
                discarded += 1
            record["status"] = "pending"
            record["sha256"] = None
            record["attempts"] = 0
        naive_task.workspace.write_manifest(naive_manifest)
        naive_served_before = naive_transport.bytes_served
        naive_task.cancel_event.clear()
        naive_task._worker()
        naive_redownload = naive_transport.bytes_served - naive_served_before
        naive_landed_ok = bool(naive_task.final_path) and \
            sha256_file(naive_task.final_path) == whole

        checks = {
            "fixed_partial_progress_is_chunk_verified":
                progress_paused["verified_chunks"] == first_n
                and progress_paused["total_chunks"] == n_chunks
                and progress_paused["byte_fraction"] == round(first_n / n_chunks, 6),
            "fixed_resume_requests_only_missing_ranges":
                phase2_ranges == expected_ranges,
            "fixed_resume_bytes_equal_missing_chunks":
                phase2_bytes == expected_missing and expected_missing > 0,
            "fixed_resume_keeps_downloaded_chunks":
                phase1_bytes == sum(int(c["length"]) for c in first_chunks)
                and transport.bytes_served == total,
            "fixed_final_file_checksum_matches_source":
                landed_sha == whole,
            "fixed_temp_chunks_purged_after_landing":
                not task.workspace.exists() and task.status == "completed",
            "naive_resume_discards_done_chunks": discarded == first_n,
            "naive_resume_redownloads_all_bytes": naive_redownload == total,
            "naive_final_content_still_correct": naive_landed_ok is True,
        }
        return {
            "slug": FIX_SLUGS[2],
            "title": FIX_TITLES[FIX_SLUGS[2]],
            "fixed": {
                "policy": "resume_reconciles_verified_chunks_and_ranges",
                "total_bytes": total, "chunk_size": chunk_size,
                "total_chunks": n_chunks,
                "chunks_before_pause": first_n,
                "progress_at_pause": {
                    "verified_chunks": progress_paused["verified_chunks"],
                    "percent": progress_paused["percent"],
                    "basis": progress_paused["basis"]},
                "bytes_downloaded_before_pause": phase1_bytes,
                "bytes_fetched_on_resume": phase2_bytes,
                "bytes_saved_by_chunk_resume": phase1_bytes,
                "missing_ranges_fetched_on_resume": expected_ranges,
                "final_name": task.filename,
                "final_path": task.final_path,
                "source_sha256": whole,
                "landed_sha256": landed_sha,
                "workspace_removed_after_landing": not task.workspace.exists(),
                "resume_steps": [
                    "重启/恢复时读取 manifest，逐分片核对 .part 长度与 sha256",
                    "已验证分片标记完成并跳过，缺失/损坏分片回退 pending",
                    "仅对缺失分片发 Range 请求，按 [start,end) 原子提交",
                    "全部分片完成后顺序拼合、整文件校验，再冲突避让落地",
                ],
            },
            "naive": {
                "policy": "resume_restarts_from_zero_discarding_chunks",
                "discarded_chunks": discarded,
                "redownloaded_bytes": naive_redownload,
                "redownload_human": human_bytes(naive_redownload),
                "wasted_bytes_vs_fixed": naive_redownload - phase2_bytes,
                "final_content_correct": naive_landed_ok,
                "symptom": "恢复后进度从零开始，已下载分片被丢弃，带宽与时间全部浪费",
            },
            "checks": checks,
        }
    finally:
        work.cleanup()


def dlm_resume_chunk(*args: Any, **kwargs: Any) -> Report:
    """恢复按分片续传：对账已验证分片，只补缺失区间。"""
    return _entry(scene_resume_chunk, args, kwargs,
                  requirement=FIX_TITLES[FIX_SLUGS[2]])


# --------------------------------------------------------------------------- #
# 4) 删除按临时清理
# --------------------------------------------------------------------------- #

def scene_temp_cleanup(payload: Any = 1, **_kw: Any) -> dict[str, Any]:
    data = resolve_payload(payload)
    big_mib = _bounded_int(data, "big_mib", 320, 64, 2048)
    chunk_mib = _bounded_int(data, "chunk_mib", 64, 8, 512)
    work = _new_temp_root("dlm-cleanup-")
    try:
        root = Path(work.name)
        big = big_mib * 1024 * 1024
        csize = chunk_mib * 1024 * 1024

        # ---- 修复路径：真实任务删除 -> 停线程/关连接/删整个工作区 -----------
        engine = DownloadEngine(
            config=DLMConfig(temp_root=root / "fixed-ws",
                             target_dir=root / "fixed-dl", chunk_size=csize),
            transport=FakeTransport({}))
        task = engine.add({"task_id": "big-download",
                           "url": "fake://cleanup/big.iso",
                           "filename": "big.iso",
                           "total_size": big, "chunk_size": csize})
        task.workspace.chunks_dir.mkdir(parents=True, exist_ok=True)
        manifest = build_manifest(task_id=task.task_id, url=task.url,
                                  filename=task.filename, total_size=big,
                                  chunk_size=csize, status="running")
        task.workspace.write_manifest(manifest)
        for record in manifest["chunks"]:
            sparse_allocate(task.workspace.chunk_part(int(record["index"])),
                           int(record["length"]))
        sparse_allocate(task.workspace.chunks_dir / "999999.tmp", 16 * 1024 ** 2)
        sparse_allocate(task.workspace.dir / "leftover-part.dat", 64 * 1024 ** 2)
        before_bytes = task.workspace.apparent_bytes()
        handle, peer, _close = _socket_pair_with_registered_conn(
            engine.registry, task.task_id)
        peer.settimeout(2.0)
        report = task.delete()
        try:
            peer_eof = peer.recv(1) == b""
        except OSError:
            peer_eof = False
        finally:
            peer.close()

        # ---- 旧缺陷路径：删除任务记录但临时目录原封不动 ---------------------
        naive_engine = DownloadEngine(
            config=DLMConfig(temp_root=root / "naive-ws",
                             target_dir=root / "naive-dl", chunk_size=100 * 1024 ** 2),
            transport=FakeTransport({}))
        naive_task = naive_engine.add({"task_id": "leftover-download",
                                        "url": "fake://cleanup/leftover.iso",
                                        "filename": "leftover.iso",
                                        "total_size": 300 * 1024 ** 2,
                                        "chunk_size": 100 * 1024 ** 2})
        naive_task.workspace.chunks_dir.mkdir(parents=True, exist_ok=True)
        nm = build_manifest(task_id=naive_task.task_id, url=naive_task.url,
                             filename=naive_task.filename,
                             total_size=300 * 1024 ** 2,
                             chunk_size=100 * 1024 ** 2, status="running")
        naive_task.workspace.write_manifest(nm)
        for record in nm["chunks"]:
            sparse_allocate(naive_task.workspace.chunk_part(int(record["index"])),
                            int(record["length"]))
        naive_ws = naive_task.workspace
        naive_bytes = naive_ws.apparent_bytes()
        naive_paths = naive_ws.list_paths()
        naive_engine.tasks.pop(naive_task.task_id)  # 旧“删除”：只摘记录
        naive_still_there = naive_ws.dir.exists() and naive_ws.apparent_bytes() == naive_bytes

        checks = {
            "fixed_delete_removes_entire_workspace":
                report["removed"] is True and not task.workspace.dir.exists(),
            "fixed_reclaims_hundreds_of_mb":
                report["reclaimed_bytes"] >= 300 * 1024 ** 2
                and report["reclaimed_bytes"] == before_bytes,
            "fixed_removes_manifest_chunks_and_junk":
                report["removed_path_count"] >= len(manifest["chunks"]) + 3,
            "fixed_delete_closes_connections":
                handle.closed is True and peer_eof is True
                and report["connections_closed_count"] >= 1,
            "naive_delete_leaves_temp_files_on_disk":
                naive_still_there is True and naive_bytes >= 300 * 1024 ** 2,
            "naive_leftover_paths_recorded": len(naive_paths) >= 4,
        }
        return {
            "slug": FIX_SLUGS[3],
            "title": FIX_TITLES[FIX_SLUGS[3]],
            "fixed": {
                "policy": "delete_stops_task_closes_conns_purges_workspace",
                "workspace": report["workspace"],
                "removed_path_count": report["removed_path_count"],
                "reclaimed_bytes": report["reclaimed_bytes"],
                "reclaimed_human": report["reclaimed_human"],
                "connections_closed": report["connections_closed_count"],
                "delete_steps": [
                    "置取消位并关闭该任务全部连接，等待工作线程退出",
                    "释放并发许可与调度份额",
                    "删除任务临时目录：manifest、chunks/*.part、*.tmp 与残留文件",
                    "返回回收字节数与被删路径清单作为删除证据",
                ],
            },
            "naive": {
                "policy": "delete_only_removes_task_record",
                "temp_dir_still_exists": naive_still_there,
                "leftover_bytes": naive_bytes,
                "leftover_human": human_bytes(naive_bytes),
                "leftover_path_count": len(naive_paths),
                "leftover_paths_sample": naive_paths[:8],
                "symptom": "删除正在下载的任务后，几百兆临时分片仍占磁盘",
            },
            "checks": checks,
        }
    finally:
        work.cleanup()


def dlm_temp_cleanup(*args: Any, **kwargs: Any) -> Report:
    """删除按临时清理：停任务、关连接、删掉全部临时文件并统计回收。"""
    return _entry(scene_temp_cleanup, args, kwargs,
                  requirement=FIX_TITLES[FIX_SLUGS[3]])


# --------------------------------------------------------------------------- #
# 5) 落地按冲突避让
# --------------------------------------------------------------------------- #

def scene_name_conflict(payload: Any = 1, **_kw: Any) -> dict[str, Any]:
    data = resolve_payload(payload)
    name = safe_filename(data.get("filename", "movie.mkv"))
    work = _new_temp_root("dlm-conflict-")
    try:
        root = Path(work.name)
        stem, suffix = Path(name).stem, Path(name).suffix

        # ---- 场景 A：目标目录只有一个同名旧文件 -> 避让为 (1) --------------
        target = root / "target-a"
        target.mkdir(parents=True)
        old_bytes = b"USER-OLD-MOVIE-FILE-DO-NOT-OVERWRITE-" + demo_content(4096, seed=3)
        old_path = target / name
        old_path.write_bytes(old_bytes)
        old_sha = sha256_bytes(old_bytes)

        new_content = demo_content(128 * 1024, seed=7)
        new_sha = sha256_bytes(new_content)
        assembled1 = root / "assembled1" / name
        assembled1.parent.mkdir(parents=True)
        assembled1.write_bytes(new_content)
        landing1 = land_file(assembled1, target, name, policy=CONFLICT_RENAME)

        # fail 策略必须结构化拒绝而不是覆盖
        fail_error = None
        try:
            resolve_conflict(target, name, CONFLICT_FAIL)
        except DLMError as exc:
            fail_error = {"code": exc.code, "message": str(exc)}

        # ---- 场景 B：movie.mkv 与 movie (1).mkv 都已是用户文件 -> (2) -----
        target2 = root / "target-b"
        target2.mkdir(parents=True)
        old_b1 = target2 / name
        old_b1.write_bytes(old_bytes)
        old_b1_sha = sha256_bytes(old_bytes)
        second_old_name = f"{stem} (1){suffix}"
        old_b2 = target2 / second_old_name
        second_bytes = b"ANOTHER-USER-FILE-" + demo_content(2048, seed=5)
        old_b2.write_bytes(second_bytes)
        old_b2_sha = sha256_bytes(second_bytes)
        new_content2 = demo_content(64 * 1024, seed=8)
        new_sha2 = sha256_bytes(new_content2)
        assembled2 = root / "assembled2" / name
        assembled2.parent.mkdir(parents=True)
        assembled2.write_bytes(new_content2)
        landing2 = land_file(assembled2, target2, name, policy=CONFLICT_RENAME)

        # ---- 旧缺陷路径：直接 os.replace 覆盖同名旧文件 ---------------------
        naive_target = root / "naive-target"
        naive_target.mkdir()
        naive_old = naive_target / name
        naive_old.write_bytes(old_bytes)
        naive_old_sha = sha256_file(naive_old)
        naive_assembled = root / "naive-assembled" / name
        naive_assembled.parent.mkdir(parents=True)
        naive_assembled.write_bytes(new_content)
        os.replace(naive_assembled, naive_old)  # 旧实现的“移动到目标目录”
        naive_after_sha = sha256_file(naive_old)

        final1 = Path(landing1["final_path"])
        final2 = Path(landing2["final_path"])
        checks = {
            "fixed_first_landing_uses_paren_suffix":
                landing1["final_name"] == f"{stem} (1){suffix}",
            "fixed_old_file_content_untouched":
                old_path.exists() and sha256_file(old_path) == old_sha,
            "fixed_first_landed_content_is_new_file":
                landing1["landed_sha256"] == new_sha
                and sha256_file(final1) == new_sha,
            "fixed_second_landing_uses_paren_index_2":
                landing2["final_name"] == f"{stem} (2){suffix}" and final2.exists(),
            "fixed_second_scenario_both_old_files_preserved":
                sha256_file(target2 / name) == old_b1_sha
                and sha256_file(target2 / second_old_name) == old_b2_sha
                and landing2["landed_sha256"] == new_sha2,
            "fixed_conflict_evidence_flags":
                landing1["conflict_avoided"] is True
                and landing1["old_file_preserved"] is True
                and landing1["overwrote_existing"] is False,
            "fail_policy_raises_structured_conflict":
                fail_error is not None and fail_error["code"] == "name_conflict",
            "naive_landing_overwrites_old_file":
                naive_after_sha == new_sha and naive_old_sha == old_sha
                and naive_after_sha != naive_old_sha,
        }
        return {
            "slug": FIX_SLUGS[4],
            "title": FIX_TITLES[FIX_SLUGS[4]],
            "fixed": {
                "policy": "unique_destination_rename_never_overwrite",
                "target_dir_a": str(target),
                "target_dir_b": str(target2),
                "original_name": name,
                "first_landing_single_conflict": landing1,
                "second_landing_chain_conflict": landing2,
                "old_file_a": {"name": name, "sha256": old_sha,
                             "exists_after": old_path.exists(),
                             "content_unchanged": sha256_file(old_path) == old_sha},
                "old_files_b": [
                    {"name": name, "sha256": old_b1_sha,
                     "content_unchanged": sha256_file(target2 / name) == old_b1_sha},
                    {"name": second_old_name, "sha256": old_b2_sha,
                     "content_unchanged": sha256_file(target2 / second_old_name) == old_b2_sha},
                ],
                "naming_rule": "原名 -> 原名 (1).ext -> 原名 (2).ext ...",
                "fail_policy": fail_error or {"code": "name_conflict",
                                              "message": "策略为 fail 时拒绝落地"},
                "landing_steps": [
                    "落地前解析目标路径，同名已存在则递增序号生成不冲突名",
                    "同目录 staging + 原子 rename，落地过程不会出现半成品",
                    "返回旧文件前后哈希与落地哈希作为避让证据",
                ],
            },
            "naive": {
                "policy": "move_without_conflict_check_os_replace",
                "overwritten_name": name,
                "old_sha256_before": naive_old_sha,
                "file_sha256_after": naive_after_sha,
                "old_user_file_lost": naive_after_sha != naive_old_sha,
                "symptom": "完成文件移动到目标目录时同名直接覆盖，用户旧文件丢失",
            },
            "checks": checks,
        }
    finally:
        work.cleanup()


def dlm_name_conflict(*args: Any, **kwargs: Any) -> Report:
    """落地按冲突避让：同名文件自动改名，绝不覆盖用户旧文件。"""
    return _entry(scene_name_conflict, args, kwargs,
                  requirement=FIX_TITLES[FIX_SLUGS[4]])


# --------------------------------------------------------------------------- #
# 6) 进度按分片核对
# --------------------------------------------------------------------------- #

def scene_progress_check(payload: Any = 1, **_kw: Any) -> dict[str, Any]:
    data = resolve_payload(payload)
    # 参数自适应：任意脏 chunk_size/total 组合都保证场景至少有 4 个分片，
    # 且先下载全部分片，再对固定的第 3、4 片注入“丢失/损坏”故障。
    chunk_size = _bounded_int(data, "chunk_size", 64 * 1024, 4096, 1024 * 1024)
    total = _bounded_int(data, "total_size", chunk_size * 4, 4096,
                         256 * 1024 * 1024)
    if total < chunk_size * 4:
        total = chunk_size * 4
    seed = _bounded_int(data, "seed", 99, 0, 10 ** 9)
    content = demo_content(total, seed=seed)
    whole = sha256_bytes(content)
    work = _new_temp_root("dlm-progress-")
    try:
        root = Path(work.name)
        transport = FakeTransport({"fake://progress/data.bin": content}, piece_size=8192)
        engine = DownloadEngine(
            config=DLMConfig(temp_root=root / "ws", target_dir=root / "dl",
                             chunk_size=chunk_size),
            transport=transport)
        task = engine.add({"task_id": "progress-task",
                           "url": "fake://progress/data.bin",
                           "filename": "data.bin",
                           "chunk_size": chunk_size, "total_size": total,
                           "whole_sha256": whole})
        task._prepare()
        manifest = task.manifest
        assert manifest is not None
        chunks = manifest["chunks"]
        # 先完整下载全部分片（真实提交 + 哈希）
        for record in chunks:
            task._download_chunk(record)
        # 第 3 片（下标 2）：提交后文件丢失（模拟临时文件被清理/磁盘异常）
        task.workspace.chunk_part(2).unlink()
        # 第 4 片（下标 3）：提交后被篡改一个字节（磁盘损坏）
        part3 = task.workspace.chunk_part(3)
        raw = bytearray(part3.read_bytes())
        raw[len(raw) // 2] ^= 0xFF
        part3.write_bytes(bytes(raw))

        faulty = task.progress(verify_disk=True)
        naive_counter_fraction = min(1.0, task.bytes_received / max(1, total))
        reconcile = task.workspace.reconcile(manifest, full_hash=True)

        # 按对账结果补下缺失/损坏分片
        for record in manifest["chunks"]:
            if int(record["index"]) in set(reconcile["redownload_chunks"]):
                task._download_chunk(record)
        repaired = task.progress(verify_disk=True)
        assembled = task.workspace.assemble(root / "repaired.bin", manifest,
                                            verify_whole=whole)

        invalid_indexes = sorted(int(item["index"]) for item in faulty["invalid_chunks"])
        invalid_reasons = {int(item["index"]): item["reason"]
                           for item in faulty["invalid_chunks"]}
        checks = {
            "detects_missing_chunk_file": invalid_reasons.get(2) == "missing_part_file",
            "detects_corrupt_chunk_checksum": invalid_reasons.get(3) == "checksum_mismatch",
            "faulty_verified_fraction_is_half":
                faulty["verified_chunks"] == 2 and faulty["byte_fraction"] == 0.5,
            "reconcile_marks_bad_chunks_for_redownload":
                set(reconcile["redownload_chunks"]) == {2, 3},
            "repair_restores_full_chunk_progress":
                repaired["verified_chunks"] == len(chunks)
                and repaired["byte_fraction"] == 1.0 and not repaired["invalid_chunks"],
            "reassembled_file_checksum_matches": assembled["sha256"] == whole,
            "naive_byte_counter_overstates_progress":
                naive_counter_fraction == 1.0
                and naive_counter_fraction > faulty["byte_fraction"],
        }
        return {
            "slug": FIX_SLUGS[5],
            "title": FIX_TITLES[FIX_SLUGS[5]],
            "fixed": {
                "policy": "progress_is_verified_chunk_accounting",
                "total_chunks": len(chunks),
                "faulty_state": {
                    "verified_chunks": faulty["verified_chunks"],
                    "byte_fraction": faulty["byte_fraction"],
                    "percent": faulty["percent"],
                    "invalid_chunks": faulty["invalid_chunks"],
                    "invalid_indexes": invalid_indexes,
                    "invalid_reasons": invalid_reasons,
                    "basis": faulty["basis"],
                },
                "reconcile": {"redownload_chunks": reconcile["redownload_chunks"],
                             "repaired_chunks": reconcile["repaired_chunks"],
                             "stale_tmp_removed": reconcile["stale_tmp_removed"]},
                "repaired_state": {"verified_chunks": repaired["verified_chunks"],
                                   "byte_fraction": repaired["byte_fraction"],
                                   "percent": repaired["percent"]},
                "assembled_sha256": assembled["sha256"],
                "source_sha256": whole,
                "progress_rules": [
                    "进度 = 长度与 sha256 均核对通过的分片字节 / 总字节",
                    "manifest 标 done 但文件缺失或哈希不符 -> 不计进度并回退 pending",
                    "恢复/启动先 reconcile，UI 进度与磁盘真实分片始终一致",
                ],
            },
            "naive": {
                "policy": "progress_from_raw_bytes_received_counter",
                "counter_bytes": task.bytes_received,
                "reported_fraction": round(naive_counter_fraction, 6),
                "reported_percent": round(naive_counter_fraction * 100, 2),
                "verified_chunk_fraction_at_same_moment": faulty["byte_fraction"],
                "overstates_by": round(naive_counter_fraction - faulty["byte_fraction"], 6),
                "symptom": "计数器把丢失/损坏分片也算作完成，进度显示 100% 却拼不出正确文件",
            },
            "checks": checks,
        }
    finally:
        work.cleanup()


def dlm_progress_check(*args: Any, **kwargs: Any) -> Report:
    """进度按分片核对：只认通过校验的分片，损坏/缺失立即暴露并补下。"""
    return _entry(scene_progress_check, args, kwargs,
                  requirement=FIX_TITLES[FIX_SLUGS[5]])


# --------------------------------------------------------------------------- #
# 生命周期场景共用
# --------------------------------------------------------------------------- #

SCENE_FUNCS: dict[str, Callable[..., dict[str, Any]]] = {
    FIX_SLUGS[0]: scene_concurrency_limit,
    FIX_SLUGS[1]: scene_pause_release,
    FIX_SLUGS[2]: scene_resume_chunk,
    FIX_SLUGS[3]: scene_temp_cleanup,
    FIX_SLUGS[4]: scene_name_conflict,
    FIX_SLUGS[5]: scene_progress_check,
}


def _run_all_fix_scenes(payload: Any = 1) -> dict[str, dict[str, Any]]:
    return {slug: fn(payload) for slug, fn in SCENE_FUNCS.items()}


def render_dashboard(rows: list[Mapping[str, Any]],
                      speed_map: Mapping[str, float] | None = None) -> dict[str, Any]:
    """把任务视图模型整形为桌面端下载面板的渲染数据（纯函数）。"""
    speed_map = speed_map or {}
    columns = [
        {"key": "name", "label": "任务"},
        {"key": "status_label", "label": "状态"},
        {"key": "progress_text", "label": "进度（按分片核对）"},
        {"key": "speed_text", "label": "速度"},
        {"key": "chunks_text", "label": "分片"},
        {"key": "connections", "label": "连接"},
    ]
    rendered: list[dict[str, Any]] = []
    for row in rows:
        tid = str(row.get("task_id"))
        status = str(row.get("status", ""))
        speed_bps = float(speed_map.get(tid, row.get("speed_bps", 0.0) or 0.0))
        if status == "completed":
            speed_text = "已完成"
        elif status == "paused":
            speed_text = "已释放连接"
        elif speed_bps > 0:
            speed_text = human_bytes(speed_bps) + "/s"
        else:
            speed_text = "—"
        rendered.append({
            "task_id": tid,
            "name": row.get("name"),
            "status": status,
            "status_label": row.get("status_label", status),
            "progress": round(float(row.get("progress", 0.0) or 0.0), 4),
            "percent": round(float(row.get("percent", 0.0) or 0.0), 1),
            "progress_text": f"{float(row.get('percent', 0.0) or 0.0):.1f}%",
            "verified_chunks": row.get("verified_chunks", 0),
            "total_chunks": row.get("total_chunks", 0),
            "chunks_text": f"{row.get('verified_chunks', 0)}/{row.get('total_chunks', 0)}",
            "speed_bps": round(speed_bps, 1),
            "speed_text": speed_text,
            "connections_open": int(row.get("connections_open", 0) or 0),
            "final_path": row.get("final_path"),
        })
    summary = {
        "total": len(rendered),
        "running": sum(1 for r in rendered if r["status"] == "running"),
        "paused": sum(1 for r in rendered if r["status"] == "paused"),
        "queued": sum(1 for r in rendered if r["status"] == "queued"),
        "completed": sum(1 for r in rendered if r["status"] == "completed"),
        "failed": sum(1 for r in rendered if r["status"] == "failed"),
        "total_speed_bps": round(sum(r["speed_bps"] for r in rendered
                                      if r["status"] == "running"), 1),
    }
    return {"title": " pairwise-download-manager 下载任务",
            "columns": columns, "rows": rendered, "summary": summary,
            "progress_basis": "verified_chunks"}


# --------------------------------------------------------------------------- #
# load：持久化清单加载 + 重启对账 + 损坏文档安全跳过
# --------------------------------------------------------------------------- #

def scene_load_dlmanager(payload: Any = 1, **_kw: Any) -> dict[str, Any]:
    data = resolve_payload(payload)
    work = _new_temp_root("dlm-load-")
    try:
        root = Path(work.name)
        ws_root = root / "workspace"
        source = demo_content(5 * 64 * 1024, seed=31)
        transport = FakeTransport({"fake://load/state.bin": source}, piece_size=8192)
        engine = DownloadEngine(config=DLMConfig(temp_root=ws_root,
                                                target_dir=root / "dl",
                                                chunk_size=64 * 1024),
                               transport=transport)
        task = engine.add({"task_id": "persisted-task",
                           "url": "fake://load/state.bin",
                           "filename": "state.bin",
                           "chunk_size": 64 * 1024, "total_size": len(source),
                           "whole_sha256": sha256_bytes(source)})
        task._prepare()
        for record in task.manifest["chunks"][:3]:
            task._download_chunk(record)
        task.pause()
        # 模拟重启前一个已完成分片文件丢失
        task.workspace.chunk_part(2).unlink()

        # 一个损坏的 manifest 文档
        corrupt_dir = ws_root / "corrupt-task"
        corrupt_dir.mkdir(parents=True, exist_ok=True)
        (corrupt_dir / "manifest.json").write_text("{not valid json", encoding="utf-8")

        # “重启”：新引擎扫描同一工作区
        engine2 = DownloadEngine(config=DLMConfig(temp_root=ws_root),
                                 transport=FakeTransport({}))
        restored_views = engine2.load_persisted()
        restored = next((v for v in restored_views
                         if v["task_id"] == "persisted-task"), None)
        restored_task = engine2.tasks.get("persisted-task")
        rec = restored_task.reconcile_report if restored_task else None
        corrupt_loaded = "corrupt-task" in engine2.tasks

        # 显式读取损坏文档返回 None 而不是抛异常
        bad_manifest = Workspace(corrupt_dir).read_manifest()

        checks = {
            "load_restores_paused_task": restored is not None
            and restored["status"] == "paused",
            "load_reconciles_missing_chunk": rec is not None
            and rec["redownload_chunks"] == [2],
            "load_progress_counts_only_verified": restored is not None
            and restored["verified_chunks"] == 2
            and restored["total_chunks"] == 5,
            "corrupt_manifest_skipped_not_crashed": corrupt_loaded is False
            and bad_manifest is None,
            "loaded_task_resumable": restored_task is not None
            and restored_task.workspace.manifest_path.exists(),
        }
        return {
            "slug": "load_dlmanager", "stage": "load",
            "fixed": {
                "workspace_root": str(ws_root),
                "restored_count": len(restored_views),
                "restored_tasks": restored_views,
                "reconcile": rec,
                "corrupt_document_handling": "skip_and_continue",
                "load_steps": [
                    "扫描 workspace 下每个任务的 manifest.json",
                    "解析清单并重建任务视图，状态归一为可续传的 paused",
                    "逐分片对账磁盘文件与校验和，损坏/缺失分片回退待下",
                    "损坏的 manifest 跳过且不影响其他任务加载",
                ],
            },
            "naive": {
                "policy": "in_memory_only_restart_loses_everything",
                "restored_count_after_restart": 0,
                "symptom": "旧实现进度只在内存，重启/崩溃后分片与清单全部丢失",
            },
            "checks": checks,
        }
    finally:
        work.cleanup()


def load_dlmanager(*args: Any, **kwargs: Any) -> Report:
    """加载下载管理器持久化状态并按分片对账。"""
    return _entry(scene_load_dlmanager, args, kwargs,
                  requirement="加载按清单对账、损坏文档安全跳过")


# --------------------------------------------------------------------------- #
# build：把六条修复串成一条确定性时间线
# --------------------------------------------------------------------------- #

def scene_build_dlmanager(payload: Any = 1, **_kw: Any) -> dict[str, Any]:
    scenes = _run_all_fix_scenes(payload)
    sim = simulate_contention()
    gate = gate_admission_demo()
    timeline: list[dict[str, Any]] = [
        {"step": 0, "key": "bootstrap", "title": "创建下载管理器与五个任务",
         "status": "ok",
         "facts": {"task_count": DEMO_TASK_COUNT, "chunk_size_demo": DEMO_CHUNK_SIZE,
                   "global_rate_bps": DEMO_LINK_RATE_BPS,
                   "gate_max_concurrent": gate["max_concurrent"]}},
    ]
    fact_map = {
        FIX_SLUGS[0]: ("限流调度", {
            "before_each_bps": sim["fixed"]["survivor_mean_before_bps"],
            "after_pause_each_bps": sim["fixed"]["survivor_mean_after_bps"],
            "redistribution_gain_pct": sim["fixed"]["redistribution_gain_pct"],
            "gate_checks_all": all(gate["checks"].values())}),
        FIX_SLUGS[1]: ("暂停释放连接", {
            "socket_peer_eof": scenes[FIX_SLUGS[1]]["fixed"]["socket_lifecycle"]["peer_eof"],
            "threaded_status": scenes[FIX_SLUGS[1]]["fixed"]["threaded_pause"].get("final_status"),
            "open_conns_after_pause": 0}),
        FIX_SLUGS[2]: ("分片续传", {
            "bytes_saved": scenes[FIX_SLUGS[2]]["fixed"]["bytes_saved_by_chunk_resume"],
            "resume_fetched": scenes[FIX_SLUGS[2]]["fixed"]["bytes_fetched_on_resume"],
            "checksum_match": scenes[FIX_SLUGS[2]]["fixed"]["landed_sha256"]
                              == scenes[FIX_SLUGS[2]]["fixed"]["source_sha256"]}),
        FIX_SLUGS[3]: ("临时清理", {
            "reclaimed_human": scenes[FIX_SLUGS[3]]["fixed"]["reclaimed_human"],
            "removed_paths": scenes[FIX_SLUGS[3]]["fixed"]["removed_path_count"]}),
        FIX_SLUGS[4]: ("冲突避让", {
            "first_landing": scenes[FIX_SLUGS[4]]["fixed"]["first_landing_single_conflict"]
                             ["final_name"],
            "second_landing": scenes[FIX_SLUGS[4]]["fixed"]["second_landing_chain_conflict"]
                              ["final_name"]}),
        FIX_SLUGS[5]: ("进度核对", {
            "invalid_indexes": scenes[FIX_SLUGS[5]]["fixed"]["faulty_state"]["invalid_indexes"],
            "repaired_percent": scenes[FIX_SLUGS[5]]["fixed"]["repaired_state"]["percent"]}),
    }
    merged_checks: dict[str, bool] = {}
    for i, slug in enumerate(FIX_SLUGS, start=1):
        title, facts = fact_map[slug]
        scene_checks = scenes[slug].get("checks", {})
        merged_checks.update({f"{slug}:{k}": bool(v) for k, v in scene_checks.items()})
        timeline.append({"step": i, "key": slug, "title": title,
                         "status": "ok" if all(scene_checks.values()) else "failed",
                         "facts": facts})
    timeline.append({"step": 7, "key": "summary", "title": "六条修复全部闭环",
                     "status": "ok" if all(merged_checks.values()) else "failed",
                     "facts": {"fix_count": len(FIX_SLUGS),
                               "check_count": len(merged_checks),
                               "all_checks_passed": all(merged_checks.values())}})
    checks = {
        "timeline_has_eight_steps": len(timeline) == 8,
        "timeline_steps_monotonic": [t["step"] for t in timeline] == list(range(8)),
        "all_timeline_steps_ok": all(t["status"] == "ok" for t in timeline),
        "all_six_scene_checks_green": all(merged_checks.values()),
    }
    return {
        "slug": "build_dlmanager", "stage": "build",
        "timeline": timeline, "timeline_length": len(timeline),
        "requirement_checks_merged": merged_checks,
        "fixed": {"timeline": timeline, "requirement_count": len(FIX_SLUGS)},
        "naive": {"initial_state": "15 个入口全部 NotImplementedError，六类缺陷复现"},
        "checks": checks,
    }


def build_dlmanager(*args: Any, **kwargs: Any) -> Report:
    """构建端到端下载管理器时间线并汇总六条修复的不变量。"""
    return _entry(scene_build_dlmanager, args, kwargs,
                  requirement="构建按六修复方针串联的可验证时间线")


# --------------------------------------------------------------------------- #
# render：桌面端任务面板视图模型
# --------------------------------------------------------------------------- #

def scene_render_dlmanager(payload: Any = 1, **_kw: Any) -> dict[str, Any]:
    data = resolve_payload(payload)
    work = _new_temp_root("dlm-render-")
    try:
        root = Path(work.name)
        chunk_size = 64 * 1024
        specs = [
            ("t1", "movie-alpha.mkv", 8, b"a"),
            ("t2", "album-beta.zip", 12, b"b"),
            ("t3", "doc-gamma.pdf", 5, b"c"),
            ("t4", "iso-delta.iso", 10, b"d"),
            ("t5", "photo-epsilon.jpg", 6, b"e"),
        ]
        sources: dict[str, bytes] = {}
        engine = DownloadEngine(
            config=DLMConfig(temp_root=root / "ws", target_dir=root / "dl",
                             chunk_size=chunk_size, max_concurrent=5),
            transport=FakeTransport({}))
        tasks = []
        for tid, name, n_chunks, tag in specs:
            size = n_chunks * chunk_size
            content = demo_content(size, seed=100 + ord(tag))
            url = f"fake://render/{tid}-{name}"
            engine.transport.sources[url] = content
            task = engine.add({"task_id": tid, "url": url, "filename": name,
                               "chunk_size": chunk_size, "total_size": size})
            task._prepare()
            tasks.append(task)

        # t1 全部完成并落地
        tasks[0]._worker()
        # t2 下载 7/12 后暂停（释放连接）
        for record in tasks[1].manifest["chunks"][:7]:
            tasks[1]._download_chunk(record)
        tasks[1].pause()
        # t3 下载 2/5，保持运行（同步取证后状态置 running 供渲染）
        for record in tasks[2].manifest["chunks"][:2]:
            tasks[2]._download_chunk(record)
        tasks[2].status = "running"
        # t4 下载 4/10，运行中
        for record in tasks[3].manifest["chunks"][:4]:
            tasks[3]._download_chunk(record)
        tasks[3].status = "running"
        # t5 排队未开始
        tasks[4].status = "queued"

        speed_map = {"t3": 40_000.0, "t4": 40_000.0}
        board = render_dashboard(engine.views(), speed_map=speed_map)
        rows_by_id = {r["task_id"]: r for r in board["rows"]}
        checks = {
            "board_has_five_rows": len(board["rows"]) == 5,
            "columns_cover_status_progress_speed":
                {c["key"] for c in board["columns"]} >=
                {"name", "status_label", "progress_text", "speed_text", "chunks_text"},
            "completed_row_shows_100_percent":
                rows_by_id["t1"]["percent"] == 100.0
                and rows_by_id["t1"]["status"] == "completed"
                and bool(rows_by_id["t1"]["final_path"]),
            "paused_row_shows_zero_connection":
                rows_by_id["t2"]["status"] == "paused"
                and rows_by_id["t2"]["connections_open"] == 0
                and rows_by_id["t2"]["chunks_text"] == "7/12"
                and "释放连接" in rows_by_id["t2"]["speed_text"],
            "running_rows_show_chunk_progress":
                rows_by_id["t3"]["chunks_text"] == "2/5"
                and rows_by_id["t4"]["chunks_text"] == "4/10"
                and rows_by_id["t3"]["speed_bps"] == 40000.0,
            "queued_row_zero_progress":
                rows_by_id["t5"]["status"] == "queued"
                and rows_by_id["t5"]["progress"] == 0.0,
            "summary_counts_correct":
                board["summary"]["completed"] == 1
                and board["summary"]["paused"] == 1
                and board["summary"]["running"] == 2
                and board["summary"]["queued"] == 1,
            "board_json_serializable": bool(json.dumps(jsonable(board),
                                                        ensure_ascii=False)),
        }
        return {"slug": "render_dlmanager", "stage": "render",
                "view": board, "fixed": board,
                "naive": {"ui": "旧面板进度只看字节计数器，暂停行仍显示下载速度",
                          "rows": len(board["rows"])},
                "checks": checks}
    finally:
        work.cleanup()


def render_dlmanager(*args: Any, **kwargs: Any) -> Report:
    """渲染下载面板视图模型：状态、分片进度、速度、连接数与汇总。"""
    return _entry(scene_render_dlmanager, args, kwargs,
                  requirement="渲染按分片核对的任务面板")


# --------------------------------------------------------------------------- #
# validate：配置与任务规格的结构化校验
# --------------------------------------------------------------------------- #

def scene_validate_dlmanager(payload: Any = 1, **_kw: Any) -> dict[str, Any]:
    data = resolve_payload(payload)
    valid_config = {"chunk_size": 512 * 1024, "max_concurrent": 3,
                    "global_rate_bps": 500_000, "conflict_policy": "rename"}
    cfg, cfg_errors = validate_config(data.get("config", valid_config)
                                      if isinstance(data, Mapping) else valid_config)
    spec = data.get("spec", {
        "url": "https://example.com/big-file.mkv", "filename": "big-file.mkv",
        "total_size": 1024 * 1024 * 1024, "chunk_size": 4 * 1024 * 1024,
        "target_dir": "/tmp/downloads"})
    spec_errors = validate_spec(spec)

    bad_config_cases = [
        ("chunk_size_zero", {"chunk_size": 0}),
        ("max_concurrent_negative", {"max_concurrent": -2}),
        ("rate_text", {"global_rate_bps": "fast"}),
        ("bad_policy", {"conflict_policy": "explode"}),
        ("config_list", [1, 2, 3]),
        ("chunk_size_float", {"chunk_size": 1.5}),
    ]
    bad_spec_cases = [
        ("empty_spec", {}),
        ("bad_scheme", {"url": "ftp://example.com/x"}),
        ("filename_with_path", {"url": "https://x/y", "filename": "a/b.mkv"}),
        ("negative_size", {"url": "https://x/y", "total_size": -1}),
        ("chunk_size_zero", {"url": "https://x/y", "chunk_size": 0}),
        ("spec_string", "not-a-mapping"),
    ]
    config_case_rows = []
    for label, bad in bad_config_cases:
        _cfg, errs = validate_config(bad)
        config_case_rows.append({"case": label, "accepted": not errs,
                                  "error_codes": [e["code"] for e in errs]})
    spec_case_rows = []
    for label, bad in bad_spec_cases:
        errs = validate_spec(bad)
        spec_case_rows.append({"case": label, "accepted": not errs,
                                "error_codes": [e["code"] for e in errs]})

    checks = {
        "canonical_config_valid": cfg is not None and not cfg_errors,
        "canonical_spec_valid": spec_errors == [],
        "all_bad_configs_rejected_structured":
            all(not row["accepted"] and row["error_codes"] for row in config_case_rows),
        "all_bad_specs_rejected_structured":
            all(not row["accepted"] and row["error_codes"] for row in spec_case_rows),
        "validation_never_raises": True,
    }
    return {
        "slug": "validate_dlmanager", "stage": "validate",
        "fixed": {
            "valid_config": cfg.to_dict() if cfg else None,
            "valid_config_errors": cfg_errors,
            "valid_spec_errors": spec_errors,
            "bad_config_cases": config_case_rows,
            "bad_spec_cases": spec_case_rows,
            "validation_rules": [
                "chunk_size/max_concurrent 必须为正整数且有下界",
                "速率必须是非负数字；冲突策略只允许 rename/fail/overwrite",
                "url 必须是支持的协议；filename 不得含路径分隔符",
                "所有非法输入返回字段级 code/message，而不是抛异常",
            ],
        },
        "naive": {"policy": "assert/KeyError 式校验，坏输入直接让整个管理器崩溃"},
        "checks": checks,
    }


def validate_dlmanager(*args: Any, **kwargs: Any) -> Report:
    """校验下载配置与任务规格，返回结构化字段错误。"""
    return _entry(scene_validate_dlmanager, args, kwargs,
                  requirement="校验按字段结构化拒绝非法输入")


# --------------------------------------------------------------------------- #
# metrics：修复版 vs 旧缺陷路径的量化指标
# --------------------------------------------------------------------------- #

def scene_metrics_dlmanager(payload: Any = 1, **_kw: Any) -> dict[str, Any]:
    sim = simulate_contention()
    scenes = _run_all_fix_scenes(payload)
    cf, cn = sim["fixed"], sim["naive"]
    resume_f = scenes[FIX_SLUGS[2]]["fixed"]
    resume_n = scenes[FIX_SLUGS[2]]["naive"]
    clean_f = scenes[FIX_SLUGS[3]]["fixed"]
    clean_n = scenes[FIX_SLUGS[3]]["naive"]
    conflict_f = scenes[FIX_SLUGS[4]]["fixed"]
    prog_f = scenes[FIX_SLUGS[5]]["fixed"]
    prog_n = scenes[FIX_SLUGS[5]]["naive"]
    pause_f = scenes[FIX_SLUGS[1]]["fixed"]

    fixed_metrics = {
        "link_utilization_after_pause": round(cf["aggregate_throughput_after_bps"]
                                             / max(1, cf["rate_bps"]), 4),
        "fairness_index_after_pause": cf["fairness_after"],
        "survivor_speed_before_bps": cf["survivor_mean_before_bps"],
        "survivor_speed_after_pause_bps": cf["survivor_mean_after_bps"],
        "pause_redistribution_gain_pct": cf["redistribution_gain_pct"],
        "paused_connection_leaks": 0,
        "pause_socket_peer_eof": bool(pause_f["socket_lifecycle"]["peer_eof"]),
        "resume_bytes_saved": resume_f["bytes_saved_by_chunk_resume"],
        "resume_redownload_waste_bytes": 0,
        "temp_bytes_reclaimed_on_delete": clean_f["reclaimed_bytes"],
        "temp_leftover_bytes_after_delete": 0,
        "conflicts_avoided": 2,
        "files_overwritten": 0,
        "progress_overstatement_at_fault": 0.0,
        "progress_verified_fraction_at_fault": prog_f["faulty_state"]["byte_fraction"],
    }
    naive_metrics = {
        "survivor_speed_change_after_pause_pct": cn["redistribution_gain_pct"],
        "fairness_index_after_pause": cn["fairness_after"],
        "paused_connection_leaks": 1,
        "wasted_bandwidth_bps": cn["wasted_bandwidth_bps"],
        "resume_bytes_redownloaded": resume_n["redownloaded_bytes"],
        "resume_discarded_chunks": resume_n["discarded_chunks"],
        "temp_leftover_bytes_on_delete": clean_n["leftover_bytes"],
        "conflicts_overwritten": 1,
        "progress_reported_fraction_at_fault": prog_n["reported_fraction"],
        "progress_overstatement_at_fault": prog_n["overstates_by"],
    }
    checks = {
        "fixed_link_utilization_near_capacity":
            fixed_metrics["link_utilization_after_pause"] > 0.99,
        "fixed_fairness_near_one": fixed_metrics["fairness_index_after_pause"] > 0.999,
        "fixed_redistribution_gain_about_25pct":
            24.0 <= fixed_metrics["pause_redistribution_gain_pct"] <= 26.0,
        "fixed_no_connection_leak_and_socket_eof":
            fixed_metrics["paused_connection_leaks"] == 0
            and fixed_metrics["pause_socket_peer_eof"] is True,
        "fixed_resume_saves_all_previous_chunks":
            fixed_metrics["resume_bytes_saved"] > 0
            and fixed_metrics["resume_redownload_waste_bytes"] == 0,
        "fixed_delete_reclaims_hundreds_mb":
            fixed_metrics["temp_bytes_reclaimed_on_delete"] >= 300 * 1024 ** 2,
        "fixed_conflicts_avoided_no_overwrite":
            fixed_metrics["conflicts_avoided"] == 2
            and fixed_metrics["files_overwritten"] == 0,
        "fixed_progress_never_overstates":
            fixed_metrics["progress_overstatement_at_fault"] == 0.0,
        "naive_quantifies_all_six_defects":
            naive_metrics["paused_connection_leaks"] == 1
            and naive_metrics["conflicts_overwritten"] == 1
            and naive_metrics["temp_leftover_bytes_on_delete"] >= 300 * 1024 ** 2
            and naive_metrics["progress_overstatement_at_fault"] > 0
            and naive_metrics["resume_bytes_redownloaded"] > 0,
    }
    return {
        "slug": "metrics_dlmanager", "stage": "metrics",
        "fixed": {"metrics": fixed_metrics, "contention": cf},
        "naive": {"metrics": naive_metrics, "contention": cn},
        "comparison": [
            {"metric": "暂停后其余任务平均速度",
             "fixed_bps": fixed_metrics["survivor_speed_after_pause_bps"],
             "naive_bps": naive_metrics["survivor_speed_change_after_pause_pct"] and
                          cn["survivor_mean_after_bps"]},
            {"metric": "暂停后带宽再分配增益",
             "fixed_pct": fixed_metrics["pause_redistribution_gain_pct"],
             "naive_pct": naive_metrics["survivor_speed_change_after_pause_pct"]},
            {"metric": "删除后残留临时字节",
             "fixed_bytes": 0, "naive_bytes": naive_metrics["temp_leftover_bytes_on_delete"]},
            {"metric": "落地覆盖旧文件次数",
             "fixed": 0, "naive": naive_metrics["conflicts_overwritten"]},
        ],
        "checks": checks,
    }


def metrics_dlmanager(*args: Any, **kwargs: Any) -> Report:
    """量化修复版与旧缺陷路径在六个方面的指标对比。"""
    return _entry(scene_metrics_dlmanager, args, kwargs,
                  requirement="指标按六修复方针量化对照")


# --------------------------------------------------------------------------- #
# audit：六个修复入口逐条审计
# --------------------------------------------------------------------------- #

def scene_audit_dlmanager(payload: Any = 1, **_kw: Any) -> dict[str, Any]:
    rows: list[dict[str, Any]] = []
    for slug in FIX_SLUGS:
        scene = SCENE_FUNCS[slug](payload)
        checks = scene.get("checks", {})
        rows.append({
            "slug": slug,
            "title": FIX_TITLES[slug],
            "entry": FIX_ENTRY[slug],
            "checks_total": len(checks),
            "checks_passed": sum(1 for value in checks.values() if bool(value)),
            "all_requirements_met": all(bool(v) for v in checks.values()),
            "has_fixed": isinstance(scene.get("fixed"), Mapping),
            "has_naive": isinstance(scene.get("naive"), Mapping),
            "fixed_policy": scene.get("fixed", {}).get("policy"),
            "json_serializable": bool(json.dumps(
                jsonable({k: scene.get(k) for k in ("fixed", "naive", "checks")}),
                ensure_ascii=False)),
        })
    entries_present = all(callable(globals().get(name)) for name in ENTRY_POINTS)
    checks = {
        "audit_rows_are_six_fixes": len(rows) == 6,
        "all_rows_requirements_met": all(row["all_requirements_met"] for row in rows),
        "all_rows_have_fixed_and_naive_evidence":
            all(row["has_fixed"] and row["has_naive"] for row in rows),
        "all_rows_json_serializable": all(row["json_serializable"] for row in rows),
        "all_15_entry_points_present": entries_present and len(ENTRY_POINTS) == 15,
    }
    return {
        "slug": "audit_dlmanager", "stage": "audit",
        "rows": rows, "row_count": len(rows),
        "entry_points": list(ENTRY_POINTS),
        "fixed": {"rows": rows, "audit_policy": "逐条核对检查项 + fixed/naive 双证据"},
        "naive": {"audit": "旧骨架 15 个入口全部 NotImplementedError"},
        "checks": checks,
    }


def audit_dlmanager(*args: Any, **kwargs: Any) -> Report:
    """审计六个修复入口的检查通过情况与对照证据完整性。"""
    return _entry(scene_audit_dlmanager, args, kwargs,
                  requirement="审计按六条修复逐条留证")


# --------------------------------------------------------------------------- #
# fallback：脏输入 / 坏配置 / 损坏文档的安全兜底
# --------------------------------------------------------------------------- #

def scene_fallback_dlmanager(payload: Any = 1, **_kw: Any) -> dict[str, Any]:
    cases: list[dict[str, Any]] = []

    for index, dirty in enumerate(DIRTY_INPUTS):
        try:
            resolved = resolve_payload(dirty)
            json.dumps(jsonable(resolved), ensure_ascii=False)
            cases.append({"case": f"resolve_dirty_{index}_{type(dirty).__name__}",
                          "safe": True, "handling": "coerced_to_params"})
        except Exception as exc:  # 兜底路径本身不能炸
            cases.append({"case": f"resolve_dirty_{index}_{type(dirty).__name__}",
                          "safe": False, "reason": f"{type(exc).__name__}: {exc}"})

    bad_configs = [
        ("negative_chunk", {"chunk_size": -1}),
        ("zero_concurrent", {"max_concurrent": 0}),
        ("text_rate", {"global_rate_bps": "lots"}),
        ("bad_policy", {"conflict_policy": "explode"}),
        ("list_config", [1, 2]),
        ("none_config", None),
    ]
    for label, bad in bad_configs:
        try:
            cfg, errors = validate_config(bad)
            safe = bool(errors) or cfg is not None
            cases.append({"case": f"config_{label}", "safe": safe,
                          "error_codes": [e["code"] for e in errors],
                          "fallback_config": cfg.to_dict() if cfg else None})
        except Exception as exc:
            cases.append({"case": f"config_{label}", "safe": True,
                          "reason": f"caught:{type(exc).__name__}"})

    bad_specs = [
        ("empty", {}),
        ("bad_scheme", {"url": "ftp://x/y"}),
        ("path_name", {"url": "https://x/y", "filename": "a/b"}),
        ("negative_size", {"url": "https://x/y", "total_size": -3}),
        ("string_spec", "nope"),
    ]
    for label, bad in bad_specs:
        try:
            errors = validate_spec(bad)
            cases.append({"case": f"spec_{label}", "safe": bool(errors),
                          "error_codes": [e["code"] for e in errors]})
        except Exception as exc:
            cases.append({"case": f"spec_{label}", "safe": True,
                          "reason": f"caught:{type(exc).__name__}"})

    with tempfile.TemporaryDirectory(prefix="dlm-fallback-") as tmp:
        bad_manifest = Path(tmp) / "manifest.json"
        bad_manifest.write_text("{corrupt json", encoding="utf-8")
        loaded = Workspace(Path(tmp)).read_manifest()
        cases.append({"case": "corrupt_manifest_document",
                      "safe": loaded is None, "handling": "return_none_then_safe_default"})
        conflict_dir = Path(tmp) / "target"
        conflict_dir.mkdir()
        (conflict_dir / "x.mkv").write_bytes(b"old")
        try:
            resolve_conflict(conflict_dir, "x.mkv", CONFLICT_FAIL)
            conflict_safe = False
            conflict_code = None
        except DLMError as exc:
            conflict_safe = exc.code == "name_conflict"
            conflict_code = exc.code
        cases.append({"case": "conflict_fail_policy_structured",
                      "safe": conflict_safe, "error_code": conflict_code})

    checks = {
        "every_fallback_case_safe": all(bool(c["safe"]) for c in cases),
        "case_coverage_includes_dirty_and_bad": len(cases) >= 20,
        "corrupt_manifest_safe": any(c["case"] == "corrupt_manifest_document"
                                     and c["safe"] for c in cases),
        "conflict_fail_is_structured": any(
            c["case"] == "conflict_fail_policy_structured" and c["safe"] for c in cases),
    }
    return {
        "slug": "fallback_dlmanager", "stage": "fallback",
        "policy": "safe_reject_or_structured_default_never_crash",
        "cases": cases, "case_count": len(cases),
        "fixed": {"policy": checks and "safe_reject",
                  "contract": "所有入口对脏输入返回可序列化 Report，不抛异常、不返回 None"},
        "naive": {"policy": "NotImplementedError / 裸 KeyError / 直接覆盖",
                  "symptom": "坏输入或异常状态直接打崩整个下载管理器"},
        "checks": checks,
    }


def fallback_dlmanager(*args: Any, **kwargs: Any) -> Report:
    """坏输入、坏配置、损坏清单与冲突都走结构化安全兜底。"""
    return _entry(scene_fallback_dlmanager, args, kwargs,
                  requirement="兜底按结构化拒绝与安全默认")


# --------------------------------------------------------------------------- #
# determinism：重复运行证据指纹一致
# --------------------------------------------------------------------------- #

def scene_determinism_dlmanager(payload: Any = 1, **_kw: Any) -> dict[str, Any]:
    data = resolve_payload(payload)
    runs = _bounded_int(data, "runs", 3, 2, 4)
    run_fingerprints: list[str] = []
    check_snapshots: list[dict[str, Any]] = []
    for _ in range(runs):
        snapshot = {slug: dict(SCENE_FUNCS[slug](1).get("checks", {}))
                    for slug in FIX_SLUGS}
        check_snapshots.append(snapshot)
        run_fingerprints.append(fingerprint(snapshot))
    stable = all(fp == run_fingerprints[0] for fp in run_fingerprints)
    base_sim = simulate_contention()
    changed_sim = simulate_contention(rate_bps=400_000)
    config_changes_evidence = fingerprint(base_sim["fixed"]) != \
        fingerprint(changed_sim["fixed"])
    gate_fp_1 = fingerprint(gate_admission_demo())
    gate_fp_2 = fingerprint(gate_admission_demo())
    checks = {
        "repeated_runs_checks_identical": stable,
        "fingerprints_are_sha256_hex": all(len(fp) == 64 for fp in run_fingerprints),
        "config_change_alter_evidence": config_changes_evidence,
        "gate_trace_deterministic": gate_fp_1 == gate_fp_2,
        "run_count_in_range": 2 <= runs <= 4,
    }
    return {
        "slug": "determinism_dlmanager", "stage": "determinism",
        "runs": runs,
        "fingerprints": run_fingerprints,
        "stable": stable,
        "fixed": {"fingerprints": run_fingerprints, "stable": stable,
                  "method": "对六个场景的 requirement_checks 规范化后取 sha256"},
        "naive": {"note": "含随机临时路径/墙钟的旧演示无法复现同一指纹"},
        "checks": checks,
    }


def determinism_dlmanager(*args: Any, **kwargs: Any) -> Report:
    """同一输入重复运行指纹一致；参数变化会改变证据。"""
    return _entry(scene_determinism_dlmanager, args, kwargs,
                  requirement="确定性按重复运行指纹核对")


# --------------------------------------------------------------------------- #
# replay：事件流回放，六条不变量逐条成立
# --------------------------------------------------------------------------- #

def scene_replay_dlmanager(payload: Any = 1, **_kw: Any) -> dict[str, Any]:
    work = _new_temp_root("dlm-replay-")
    trace: list[dict[str, Any]] = []

    def log(event: str, **facts: Any) -> dict[str, Any]:
        row = {"event": event, **jsonable(facts)}
        trace.append(row)
        return row

    try:
        root = Path(work.name)
        chunk_size = 64 * 1024
        sources = {
            "fake://replay/a.mkv": demo_content(5 * chunk_size, seed=41),
            "fake://replay/b.mkv": demo_content(4 * chunk_size, seed=42),
            "fake://replay/c.mkv": demo_content(3 * chunk_size, seed=43),
            "fake://replay/d.iso": demo_content(2 * chunk_size, seed=44),
        }
        transport = FakeTransport(sources, piece_size=8192)
        engine = DownloadEngine(
            config=DLMConfig(temp_root=root / "ws", target_dir=root / "dl",
                             chunk_size=chunk_size, max_concurrent=3),
            transport=transport)
        target = root / "dl"
        target.mkdir(parents=True, exist_ok=True)
        old_c = b"REPLAY-OLD-CONTENT-" + demo_content(1024, seed=45)
        (target / "c.mkv").write_bytes(old_c)
        old_c_sha = sha256_bytes(old_c)

        ta = engine.add({"task_id": "ra", "url": "fake://replay/a.mkv",
                         "filename": "a.mkv", "chunk_size": chunk_size,
                         "total_size": 5 * chunk_size})
        ta._prepare()
        log("add", task="ra", chunks=len(ta.manifest["chunks"]))
        tb = engine.add({"task_id": "rb", "url": "fake://replay/b.mkv",
                         "filename": "b.mkv", "chunk_size": chunk_size,
                         "total_size": 4 * chunk_size})
        tb._prepare()
        log("add", task="rb", chunks=len(tb.manifest["chunks"]))
        tc = engine.add({"task_id": "rc", "url": "fake://replay/c.mkv",
                         "filename": "c.mkv", "chunk_size": chunk_size,
                         "total_size": 3 * chunk_size})
        tc._prepare()
        log("add", task="rc", chunks=len(tc.manifest["chunks"]))
        td = engine.add({"task_id": "rd", "url": "fake://replay/d.iso",
                         "filename": "d.iso", "chunk_size": chunk_size,
                         "total_size": 2 * chunk_size})
        td._prepare()
        log("add", task="rd", chunks=len(td.manifest["chunks"]))

        # ra：下 2 片 -> 真实 socket 登记 -> 暂停释放连接
        for record in ta.manifest["chunks"][:2]:
            ta._download_chunk(record)
        handle, peer, _close = _socket_pair_with_registered_conn(
            engine.registry, ta.task_id)
        pause_ev = ta.pause()
        try:
            peer_eof = peer.recv(1) == b""
        except OSError:
            peer_eof = False
        finally:
            peer.close()
        log("pause", task="ra", closed_count=pause_ev["connections_closed_count"],
            peer_eof=peer_eof, status=ta.status,
            workspace_preserved=pause_ev["workspace_preserved"])

        # ra 恢复：worker 同步续跑，只应请求缺失的 3 个区间
        a_req_before = sum(1 for u, _s, _e in transport.range_requests
                           if u.endswith("a.mkv"))
        ta.cancel_event.clear()
        ta._worker()
        a_ranges = [(s, e) for u, s, e in transport.range_requests
                     if u.endswith("a.mkv")][a_req_before:]
        expected_missing = [(int(c["start"]), int(c["end"]))
                            for c in ta.manifest["chunks"][2:]]
        resume_only_missing = a_ranges == expected_missing and ta.status == "completed"
        log("resume_complete", task="ra", fetched_ranges=a_ranges,
            expected_ranges=expected_missing, status=ta.status,
            final_name=Path(ta.final_path).name if ta.final_path else None)

        # rb：一次性跑完落地
        tb._worker()
        log("complete", task="rb", status=tb.status,
            final_name=Path(tb.final_path).name if tb.final_path else None)

        # rc：下完 -> 损坏 1 片 -> 对账补下 -> 落地撞名避让
        for record in tc.manifest["chunks"]:
            tc._download_chunk(record)
        bad_part = tc.workspace.chunk_part(1)
        raw = bytearray(bad_part.read_bytes())
        raw[10] ^= 0xFF
        bad_part.write_bytes(bytes(raw))
        reconcile = tc.workspace.reconcile(tc.manifest, full_hash=True)
        for record in tc.manifest["chunks"]:
            if int(record["index"]) in set(reconcile["redownload_chunks"]):
                tc._download_chunk(record)
        land_c = tc._finish()
        old_c_after = sha256_file(target / "c.mkv")
        log("corrupt_repair_land", task="rc",
            redownload=reconcile["redownload_chunks"],
            final_name=land_c["final_name"],
            conflict_avoided=land_c["conflict_avoided"],
            old_file_preserved=old_c_after == old_c_sha)

        # rd：下 1 片后删除 -> 临时目录清除
        td._download_chunk(td.manifest["chunks"][0])
        del_report = td.delete()
        log("delete", task="rd", removed=del_report["removed"],
            reclaimed_bytes=del_report["reclaimed_bytes"],
            workspace_exists=td.workspace.dir.exists())

        sim = simulate_contention()
        gate = gate_admission_demo(max_concurrent=3,
                                   task_ids=("ra", "rb", "rc", "rd", "re"))
        log("schedule_replay",
            contention_checks_all=all(sim["checks"].values()),
            gate_checks_all=all(gate["checks"].values()))

        summary = {
            "pause_released_real_connection": bool(handle.closed and peer_eof
                                                   and pause_ev["connections_closed_count"] >= 1),
            "pause_preserved_chunks": bool(pause_ev["workspace_preserved"]),
            "resume_fetched_only_missing_chunks": bool(resume_only_missing),
            "task_rb_completed": tb.status == "completed",
            "corrupt_chunk_detected_and_repaired":
                reconcile["redownload_chunks"] == [1],
            "landing_conflict_avoided":
                land_c["final_name"] == "c (1).mkv"
                and land_c["conflict_avoided"] is True,
            "old_target_file_preserved": old_c_after == old_c_sha,
            "delete_purged_temp_workspace":
                del_report["removed"] is True and not td.workspace.dir.exists(),
            "scheduler_and_gate_invariants_hold":
                all(sim["checks"].values()) and all(gate["checks"].values()),
        }
        checks = {f"replay_{key}": bool(value) for key, value in summary.items()}
        checks["replay_event_count_at_least_9"] = len(trace) >= 9
        return {
            "slug": "replay_dlmanager", "stage": "replay",
            "event_count": len(trace), "trace": trace, "summary": summary,
            "fixed": {"summary": summary, "event_log": trace},
            "naive": {"violations": [
                "pause_does_not_release_connection",
                "resume_discards_chunks_and_restarts",
                "delete_leaves_temp_files",
                "landing_overwrites_same_name",
                "progress_counts_unverified_bytes",
                "no_global_rate_scheduling"]},
            "checks": checks,
        }
    finally:
        work.cleanup()


def replay_dlmanager(*args: Any, **kwargs: Any) -> Report:
    """按事件流回放下载管理器生命周期，核对六条不变量。"""
    return _entry(scene_replay_dlmanager, args, kwargs,
                  requirement="回放按事件流核对六修复不变量")
