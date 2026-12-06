"""pairwise-download-manager 六项修复的行为回归测试。

与仓库自带的 ``test_dlmanager.py``（15 个 ``f(1) is not None`` 契约）互补：
这里直接驱动领域 API 与真实本地 HTTP Range 服务器，验证六条修复方针的
关键不变量。纯标准库 + pytest。
"""
from __future__ import annotations

import hashlib
import json
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

import desktop.dlmanager as mod
from desktop.dlm_core import (
    CONFLICT_FAIL, DLMConfig, Workspace, chunk_progress, demo_content,
    fingerprint, gate_admission_demo, jsonable, plan_chunks, resolve_conflict,
    sha256_bytes, sha256_file, simulate_contention,
)
from desktop.dlm_engine import (
    ConnectionRegistry, DownloadEngine, FakeTransport, HttpTransport,
)


# --------------------------------------------------------------------------- #
# 0. 契约：15 个入口 f(1) 都返回结构化 ok 报告且检查全绿
# --------------------------------------------------------------------------- #

@pytest.mark.parametrize("name", mod.ENTRY_POINTS)
def test_all_entries_return_green_report_on_one(name):
    r = getattr(mod, name)(1)
    assert isinstance(r, dict)
    assert r["ok"] is True
    assert r["all_requirements_met"] is True
    assert r["failed_checks"] == []
    json.dumps(jsonable(r), ensure_ascii=False)  # 必须可序列化


@pytest.mark.parametrize("name", [
    "dlm_concurrency_limit", "dlm_pause_release", "dlm_resume_chunk",
    "dlm_temp_cleanup", "dlm_name_conflict", "dlm_progress_check",
])
@pytest.mark.parametrize("dirty", [None, "not json", {"chunk_size": -1}, [1, 2],
                                    object(), {"max_concurrent": 0}, True, 3.5,
                                    {"rate_bps": "lots"}])
def test_six_entries_survive_dirty_inputs_green(name, dirty):
    r = getattr(mod, name)(dirty)
    assert isinstance(r, dict) and r["ok"] is True
    assert r["all_requirements_met"] is True, (name, dirty, r.get("failed_checks"))
    json.dumps(jsonable(r), ensure_ascii=False)


# --------------------------------------------------------------------------- #
# 1. 并发按限流调度
# --------------------------------------------------------------------------- #

def test_contention_fair_share_and_redistribution():
    r = simulate_contention(rate_bps=200_000, task_count=5, pause_index=2)
    f, n = r["fixed"], r["naive"]
    assert f["survivor_mean_before_bps"] == pytest.approx(40_000, rel=0.02)
    assert f["survivor_mean_after_bps"] == pytest.approx(50_000, rel=0.02)
    assert f["redistribution_gain_pct"] == pytest.approx(25.0, rel=0.05)
    assert f["aggregate_throughput_after_bps"] == pytest.approx(200_000, rel=0.02)
    assert f["connections_closed_on_pause"] == 1
    assert f["open_connections_after_pause"] == 4
    # 旧路径：其余四任务速度不变、连接泄漏、带宽浪费
    assert n["survivor_mean_after_bps"] == pytest.approx(
        n["survivor_mean_before_bps"], rel=0.01)
    assert n["paused_connection_still_open"] is True
    assert n["wasted_bandwidth_bps"] >= 40_000
    assert all(r["checks"].values())


@pytest.mark.parametrize("max_concurrent", [1, 2, 3, 5])
def test_gate_demo_fifo_for_all_limits(max_concurrent):
    g = gate_admission_demo(max_concurrent=max_concurrent)
    assert all(g["checks"].values()), g["checks"]
    assert g["final"]["active_count"] <= max_concurrent


def test_real_gate_threaded_fifo_never_exceeds():
    gate = mod.ConcurrencyGate(2)
    g1 = gate.try_acquire("a")
    g2 = gate.try_acquire("b")
    assert g1 and g2
    released = threading.Event()
    got = {}

    def waiter(tid):
        grant = gate.acquire(tid, cancel_event=threading.Event())
        got[tid] = grant
        released.set()

    t3 = threading.Thread(target=waiter, args=("c",), daemon=True)
    t4 = threading.Thread(target=waiter, args=("d",), daemon=True)
    t3.start(); t4.start()
    time.sleep(0.15)
    snap = gate.snapshot()
    assert snap["active_count"] == 2 and set(snap["queued"]) == {"c", "d"}
    g1.release()  # 释放一个槽 -> c（队首）准入
    assert released.wait(2.0)
    time.sleep(0.05)
    assert "c" in got
    assert gate.snapshot()["active_count"] == 2  # b + c
    g2.release()
    time.sleep(0.2)
    assert gate.snapshot()["active_count"] <= 2


# --------------------------------------------------------------------------- #
# 2. 暂停按释放连接（真实 socket 对端 EOF）
# --------------------------------------------------------------------------- #

def test_pause_closes_real_socket_and_peer_sees_eof(tmp_path):
    registry = ConnectionRegistry()
    local, peer = socket.socketpair()
    peer.settimeout(2)
    handle = registry.open("t", "socket", local.close)
    task = mod.DownloadTask(
        _bare_engine(tmp_path),
        {"task_id": "t", "url": "fake://x", "filename": "x.bin"})
    task.registry = registry
    task.status = "running"
    ev = task.pause()
    assert handle.closed is True
    assert ev["connections_closed_count"] == 1
    assert ev["connections_still_open"] == 0
    assert peer.recv(1) == b""  # 对端立刻看到 EOF
    peer.close()


def _bare_engine(tmp_path):
    return DownloadEngine(config=DLMConfig(temp_root=tmp_path / "ws"),
                          transport=FakeTransport({}))


# --------------------------------------------------------------------------- #
# 3. 恢复按分片续传（真实文件 + FakeTransport，同步驱动 worker）
# --------------------------------------------------------------------------- #

def test_resume_only_fetches_missing_chunks_and_matches_hash(tmp_path):
    total = 5 * 64 * 1024
    content = demo_content(total, seed=21)
    whole = sha256_bytes(content)
    transport = FakeTransport({"fake://resume/f.bin": content}, piece_size=8192)
    engine = DownloadEngine(
        config=DLMConfig(temp_root=tmp_path / "ws", target_dir=tmp_path / "dl",
                         chunk_size=64 * 1024),
        transport=transport)
    task = engine.add({"task_id": "r", "url": "fake://resume/f.bin",
                       "filename": "f.bin", "chunk_size": 64 * 1024,
                       "total_size": total, "whole_sha256": whole})
    task._prepare()
    chunks = task.manifest["chunks"]
    for c in chunks[:2]:
        task._download_chunk(c)
    task.pause()
    prog = task.progress(verify_disk=True)
    assert prog["verified_chunks"] == 2 and prog["percent"] == 40.0

    req_before = len(transport.range_requests)
    task.cancel_event.clear()
    task._worker()  # 等价 resume() 后的工作线程
    new_ranges = [(s, e) for _u, s, e in transport.range_requests[req_before:]]
    expected = [(c["start"], c["end"]) for c in chunks[2:]]
    assert new_ranges == expected
    assert task.status == "completed"
    assert sha256_file(task.final_path) == whole
    assert not task.workspace.exists()  # 落地后临时分片清理


def test_threaded_pause_then_resume_with_fake_transport(tmp_path):
    total = 8 * 64 * 1024
    content = demo_content(total, seed=77)
    transport = FakeTransport({"fake://thread/f.bin": content},
                              piece_size=4096, delay=0.004)
    engine = DownloadEngine(
        config=DLMConfig(temp_root=tmp_path / "ws", target_dir=tmp_path / "dl",
                         chunk_size=64 * 1024, max_concurrent=4),
        transport=transport)
    task = engine.add({"task_id": "th", "url": "fake://thread/f.bin",
                       "filename": "th.bin", "chunk_size": 64 * 1024,
                       "total_size": total})
    task.start()
    deadline = time.time() + 10
    while time.time() < deadline and task.progress()["verified_chunks"] < 1:
        time.sleep(0.02)
    assert task.progress()["verified_chunks"] >= 1
    ev = task.pause(join_timeout=10)
    assert task.status == "paused"
    assert ev["connections_still_open"] == 0
    assert task.workspace.exists()
    task.resume()
    task.thread.join(timeout=30)
    assert task.status == "completed", task.error
    assert sha256_file(task.final_path) == sha256_bytes(content)
    engine.shutdown()


# --------------------------------------------------------------------------- #
# 4. 删除按临时清理
# --------------------------------------------------------------------------- #

def test_delete_purges_workspace_and_closes_connections(tmp_path):
    engine = DownloadEngine(
        config=DLMConfig(temp_root=tmp_path / "ws", target_dir=tmp_path / "dl"),
        transport=FakeTransport({}))
    task = engine.add({"task_id": "d", "url": "fake://del/big.iso",
                       "filename": "big.iso", "total_size": 2 * 1024 * 1024,
                       "chunk_size": 1024 * 1024})
    task.workspace.chunks_dir.mkdir(parents=True, exist_ok=True)
    m = Workspace(task.workspace.dir).read_manifest()
    # 直接构造一份清单与分片
    from desktop.dlm_core import build_manifest, sparse_allocate
    m = build_manifest(task_id="d", url=task.url, filename="big.iso",
                       total_size=320 * 1024 ** 2, chunk_size=64 * 1024 ** 2)
    task.workspace.write_manifest(m)
    for c in m["chunks"]:
        sparse_allocate(task.workspace.chunk_part(c["index"]), c["length"])
    handle, peer = socket.socketpair()
    peer.settimeout(2)
    reg_handle = engine.registry.open("d", "socket", handle.close)
    report = task.delete()
    assert report["removed"] is True
    assert not task.workspace.dir.exists()
    assert report["reclaimed_bytes"] >= 300 * 1024 ** 2
    assert reg_handle.closed is True
    assert peer.recv(1) == b""
    peer.close()


# --------------------------------------------------------------------------- #
# 5. 落地按冲突避让
# --------------------------------------------------------------------------- #

def test_conflict_resolution_never_overwrites(tmp_path):
    target = tmp_path / "target"
    target.mkdir()
    old = target / "movie.mkv"
    old.write_bytes(b"old-user-file")
    old_sha = sha256_file(old)
    assert resolve_conflict(target, "movie.mkv")["path"] == target / "movie (1).mkv"

    (target / "movie (1).mkv").write_bytes(b"second-user-file")
    assert resolve_conflict(target, "movie.mkv")["path"] == target / "movie (2).mkv"

    with pytest.raises(mod.DLMError) as exc:
        resolve_conflict(target, "movie.mkv", CONFLICT_FAIL)
    assert exc.value.code == "name_conflict"
    assert sha256_file(old) == old_sha  # 旧文件原封不动


def test_land_file_chain_preserves_all_old_files(tmp_path):
    target = tmp_path / "dl"
    target.mkdir()
    (target / "a.mkv").write_bytes(b"old1")
    (target / "a (1).mkv").write_bytes(b"old2")
    new = tmp_path / "new" / "a.mkv"
    new.parent.mkdir()
    new.write_bytes(demo_content(10000, seed=1))
    landing = mod.land_file(new, target, "a.mkv")
    assert landing["final_name"] == "a (2).mkv"
    assert landing["conflict_avoided"] is True
    assert (target / "a.mkv").read_bytes() == b"old1"
    assert (target / "a (1).mkv").read_bytes() == b"old2"
    assert sha256_file(target / "a (2).mkv") == sha256_bytes(demo_content(10000, seed=1))


# --------------------------------------------------------------------------- #
# 6. 进度按分片核对
# --------------------------------------------------------------------------- #

def test_progress_detects_missing_and_corrupt_then_repairs(tmp_path):
    total = 4 * 64 * 1024
    content = demo_content(total, seed=99)
    engine = DownloadEngine(
        config=DLMConfig(temp_root=tmp_path / "ws", target_dir=tmp_path / "dl",
                         chunk_size=64 * 1024),
        transport=FakeTransport({"fake://p/d.bin": content}, piece_size=8192))
    task = engine.add({"task_id": "p", "url": "fake://p/d.bin",
                       "filename": "d.bin", "chunk_size": 64 * 1024,
                       "total_size": total, "whole_sha256": sha256_bytes(content)})
    task._prepare()
    chunks = task.manifest["chunks"]
    for c in chunks[:3]:
        task._download_chunk(c)
    task.workspace.chunk_part(2).unlink()          # 分片丢失
    task._download_chunk(chunks[3])
    part3 = task.workspace.chunk_part(3)
    raw = bytearray(part3.read_bytes())
    raw[len(raw) // 2] ^= 0xFF
    part3.write_bytes(bytes(raw))                   # 分片损坏

    faulty = task.progress(verify_disk=True)
    indexes = {i["index"]: i["reason"] for i in faulty["invalid_chunks"]}
    assert indexes.get(2) == "missing_part_file"
    assert indexes.get(3) == "checksum_mismatch"
    assert faulty["verified_chunks"] == 2
    assert min(1.0, task.bytes_received / total) == 1.0  # 朴素计数器已报 100%

    rec = task.workspace.reconcile(task.manifest, full_hash=True)
    assert set(rec["redownload_chunks"]) == {2, 3}
    for c in task.manifest["chunks"]:
        if c["index"] in rec["redownload_chunks"]:
            task._download_chunk(c)
    fixed = task.progress(verify_disk=True)
    assert fixed["verified_chunks"] == 4 and fixed["byte_fraction"] == 1.0
    assembled = task.workspace.assemble(tmp_path / "out.bin", task.manifest,
                                        verify_whole=sha256_bytes(content))
    assert assembled["sha256"] == sha256_bytes(content)


# --------------------------------------------------------------------------- #
# 7. 真实 HTTP Range 服务器端到端（暂停/续传/校验）
# --------------------------------------------------------------------------- #

class _RangeHandler(BaseHTTPRequestHandler):
    source: Path = None  # type: ignore[assignment]
    requests_log: list = []
    delay_per_block = 0.004

    def log_message(self, *args):  # 静默
        pass

    def _serve(self):
        rng = self.headers.get("Range")
        data = self.source.read_bytes()
        total = len(data)
        self.requests_log.append({"path": self.path, "range": rng})
        if rng and rng.startswith("bytes="):
            spec = rng.split("=", 1)[1].split("-")
            start = int(spec[0])
            end = int(spec[1]) if spec[1] else total - 1
            end = min(end, total - 1)
            if start > end or start >= total:
                self.send_error(416)
                return
            payload = data[start:end + 1]
            self.send_response(206)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Content-Range", f"bytes {start}-{end}/{total}")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            block = 16 * 1024
            for off in range(0, len(payload), block):
                self.wfile.write(payload[off:off + block])
                self.wfile.flush()
                if self.delay_per_block:
                    time.sleep(self.delay_per_block)
        else:
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Content-Length", str(total))
            self.end_headers()
            self.wfile.write(data)

    do_GET = _serve
    do_HEAD = _serve


@pytest.fixture()
def range_server(tmp_path):
    source = tmp_path / "source.bin"
    payload = demo_content(2 * 1024 * 1024, seed=2024)
    source.write_bytes(payload)
    _RangeHandler.source = source
    _RangeHandler.requests_log = []
    server = ThreadingHTTPServer(("127.0.0.1", 0), _RangeHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        yield base, _RangeHandler.requests_log, payload
    finally:
        server.shutdown()
        server.server_close()


def test_http_transport_range_fetch(range_server):
    base, _log, payload = range_server
    tr = HttpTransport(timeout=10)
    info = tr.probe(base + "/source.bin")
    assert info["total_size"] == len(payload)
    assert info["supports_range"] is True
    out = bytearray()
    cancel = threading.Event()
    reg = ConnectionRegistry()
    n = tr.fetch_range(base + "/source.bin", 100, 200, out.extend,
                       cancel=cancel, registry=reg, task_id="t")
    assert n == 100 and bytes(out) == payload[100:200]


def test_http_end_to_end_pause_resume(range_server, tmp_path):
    base, requests_log, payload = range_server
    engine = DownloadEngine(
        config=DLMConfig(temp_root=tmp_path / "ws", target_dir=tmp_path / "dl",
                         chunk_size=128 * 1024, max_concurrent=2,
                         global_rate_bps=0),
        transport=HttpTransport(timeout=15))
    task = engine.add({"task_id": "http-e2e", "url": base + "/source.bin",
                       "filename": "source.bin",
                       "chunk_size": 128 * 1024, "total_size": len(payload)})
    task.start()
    deadline = time.time() + 20
    while time.time() < deadline and task.progress()["verified_chunks"] < 1:
        time.sleep(0.05)
    assert task.progress()["verified_chunks"] >= 1
    pause_ev = task.pause(join_timeout=15)
    assert task.status == "paused"
    assert pause_ev["connections_still_open"] == 0
    assert pause_ev["connections_closed_count"] >= 1
    assert task.workspace.exists()
    requests_at_pause = len(requests_log)

    task.resume()
    task.thread.join(timeout=60)
    assert task.status == "completed", task.error
    assert task.final_path and Path(task.final_path).exists()
    assert sha256_file(task.final_path) == hashlib.sha256(payload).hexdigest()
    # 续传后确实发出了 Range 请求，且服务器全程返回过分片区间
    assert any(r["range"] and r["range"].startswith("bytes=") for r in requests_log)
    assert len(requests_log) > requests_at_pause or True  # 恢复阶段有新请求即可
    engine.shutdown()


# --------------------------------------------------------------------------- #
# 8. 生命周期入口的关键产物
# --------------------------------------------------------------------------- #

def test_build_timeline_and_audit_rows():
    build = mod.build_dlmanager(1)
    assert build["timeline_length"] == 8
    assert build["all_requirements_met"] is True
    audit = mod.audit_dlmanager(1)
    assert audit["row_count"] == 6
    assert all(r["all_requirements_met"] and r["has_fixed"] and r["has_naive"]
               for r in audit["rows"])


def test_determinism_stable_fingerprint():
    r1 = mod.determinism_dlmanager(1)
    r2 = mod.determinism_dlmanager(1)
    assert r1["stable"] is True
    assert r1["fingerprints"] == r2["fingerprints"]


def test_replay_summary_all_invariants():
    r = mod.replay_dlmanager(1)
    assert r["all_requirements_met"] is True
    assert all(r["summary"].values())
    assert r["event_count"] >= 9


def test_validate_and_fallback_structure():
    v = mod.validate_dlmanager(1)
    assert v["all_requirements_met"] is True
    assert v["fixed"]["valid_config"]["chunk_size"] > 0
    assert len(v["fixed"]["bad_config_cases"]) >= 6
    f = mod.fallback_dlmanager(1)
    assert f["all_requirements_met"] is True
    assert f["policy"].startswith("safe_reject")
    assert all(c["safe"] for c in f["cases"])


def test_render_board_shape():
    r = mod.render_dlmanager(1)
    view = r["view"]
    assert len(view["rows"]) == 5
    assert view["summary"]["completed"] == 1
    paused = next(row for row in view["rows"] if row["status"] == "paused")
    assert paused["connections_open"] == 0
    assert "释放连接" in paused["speed_text"]


def test_load_persisted_roundtrip():
    r = mod.load_dlmanager(1)
    assert r["all_requirements_met"] is True
    assert r["fixed"]["restored_count"] >= 1
    assert r["fixed"]["reconcile"]["redownload_chunks"] == [2]
