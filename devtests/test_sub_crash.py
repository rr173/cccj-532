# -*- coding: utf-8 -*-
"""Subscription crash-recovery tests (parent orchestrator).

Runs sub_crash_worker.py in a subprocess with SIGKILL injections, then
reopens the database and verifies the durability invariants from the spec:

  * committed business data and consumption progress survive;
  * a killed subscription-bearing transaction (with a partial/checkpoint
    tail, optionally further truncated) produces no batch and no table
    effect;
  * ack that dies mid-commit is atomic: cursor stays, unacked batches
    remain readable with original tid/content and can be consumed;
  * kill during pack leaves slow consumer's pending batches intact;
    a subsequent successful pack still retains them.

Run: /workspace/venv/bin/python -I /workspace/devtests/test_sub_crash.py
"""
import json
import os
import shutil
import subprocess
import sys

sys.path.insert(0, "/workspace/src")

from archival import ArchiveManager, SubscriptionNotFoundError  # noqa: E402

PY = sys.executable
WORKER = "/workspace/devtests/sub_crash_worker.py"
BASE = "/workspace/tmpdata/subcrash"
SIZE = 4096

failures = []


def check(cond, msg):
    if not cond:
        failures.append(msg)
        raise AssertionError("FAILED: " + msg)
    print("  ok -", msg)


def rnd(n, seed):
    import hashlib
    out = bytearray()
    c = 0
    while len(out) < n:
        out += hashlib.sha256(
            seed.to_bytes(8, "little") + c.to_bytes(8, "little")).digest()
        c += 1
    return bytes(out[:n])


def fresh_path(name):
    d = os.path.join(BASE, name)
    if os.path.exists(d):
        shutil.rmtree(d)
    os.makedirs(d)
    path = os.path.join(d, "main.fs")
    from ZODB.FileStorage import FileStorage
    FileStorage(path, create=True).close()
    return path


def run_worker(path, mode):
    proc = subprocess.run([PY, "-I", WORKER, path, mode],
                           capture_output=True, timeout=180)
    # SIGKILL -> negative return code; the worker's normal 'ok' mode exits 0.
    return proc


def load_manifest(path):
    with open(path + ".manifest.json") as f:
        return json.load(f)


def expected_batch(man, i):
    rec = man["batches"][i - 1]
    return (bytes.fromhex(rec["tid"]),
            rnd(SIZE, rec["va_seed"]), rnd(SIZE, rec["vb_seed"]))


def consume_slow_from_4(mgr, man, last=6):
    """Slow cursor is at batch 3; consume batches 4..last with checks."""
    for i in range(4, last + 1):
        b = mgr.pull("slow")
        assert b is not None, "slow batch %d missing" % i
        tid, va, vb = expected_batch(man, i)
        assert b.tid == tid, "slow batch %d tid %s != %s" % (
            i, b.tid.hex(), tid.hex())
        assert b.changes["oa"] == va, "slow batch %d oa content" % i
        assert b.changes["ob"] == vb, "slow batch %d ob content" % i
        mgr.ack("slow", b.tid)
    assert mgr.pull("slow") is None


def verify_commit_crash(path, cut=None):
    if cut is not None:
        size = os.path.getsize(path)
        with open(path, "r+b") as f:
            f.truncate(max(1, size - cut))
        print("    truncated main.fs by %d bytes" % cut)

    mgr = ArchiveManager(path)
    man = load_manifest(path)
    check(sorted(mgr.list_subscriptions()) == ["fast", "slow"],
          "重开后两个订阅仍在")
    # fast 已确认 1..6；被杀的第 7 批不得出现。
    check(mgr.subscription_cursor("fast") ==
          bytes.fromhex(man["batches"][5]["tid"]),
          "快订阅游标保持在第 6 批")
    check(mgr.pull("fast") is None, "快订阅无第 7 批（被杀事务未生效）")
    # slow 游标在第 3 批；4..6 仍待办且内容为原事务值。
    check(mgr.subscription_cursor("slow") ==
          bytes.fromhex(man["batches"][2]["tid"]),
          "慢订阅游标保持在第 3 批")
    consume_slow_from_4(mgr, man, 6)
    # 表的最新值是第 6 批，不是被杀的 HALF 提交。
    conn = mgr.open_connection()
    cur = conn.root()["orders"]
    _t6, va6, vb6 = expected_batch(man, 6)
    check(cur["oa"] == va6 and cur["ob"] == vb6,
          "主表保持第 6 批最新值（半笔事务未进入）")
    check(not cur["oa"].startswith(b"HALF-COMMIT"),
          "被杀事务的订单值不存在")
    conn.close()
    mgr.close()


def test_kill_commit():
    print("== kill during subscription-bearing commit ==")
    path = fresh_path("kill_commit")
    proc = run_worker(path, "kill_commit")
    check(proc.returncode == -9, "worker 被 SIGKILL（rc=%s）" % proc.returncode)
    verify_commit_crash(path)
    print("  ok - 提交途中被杀：批次/游标/表一致")


def test_kill_commit_truncated():
    print("== kill commit + tail truncation variants ==")
    for cut in (1, 3, 15, 40, 120):
        name = "trunc_sub_%d" % cut
        path = fresh_path(name)
        proc = run_worker(path, "kill_commit")
        assert proc.returncode == -9, proc.stderr[-500:]
        verify_commit_crash(path, cut=cut)
        print("  ok - truncate %d 字节后恢复正确" % cut)


def test_kill_ack():
    print("== kill during ack commit (cursor+GC atomic) ==")
    path = fresh_path("kill_ack")
    proc = run_worker(path, "kill_ack")
    check(proc.returncode == -9, "worker 被 SIGKILL（rc=%s）" % proc.returncode)
    mgr = ArchiveManager(path)
    man = load_manifest(path)
    # ack 第 4 批的事务在 vote 写盘后、finish 前被杀 -> 整体回滚。
    check(mgr.subscription_cursor("slow") ==
          bytes.fromhex(man["batches"][2]["tid"]),
          "ack 途中被杀：慢游标仍在第 3 批（确认未生效）")
    b4 = mgr.pull("slow")
    tid4, va4, vb4 = expected_batch(man, 4)
    check(b4 is not None and b4.tid == tid4,
          "第 4 批仍按原事务号可读")
    check(b4.changes["oa"] == va4 and b4.changes["ob"] == vb4,
          "第 4 批内容保持一致")
    # 重新确认并继续消费 5、6。
    mgr.ack("slow", b4.tid)
    for i in (5, 6):
        b = mgr.pull("slow")
        tid, va, vb = expected_batch(man, i)
        assert b.tid == tid and b.changes["oa"] == va and b.changes["ob"] == vb
        mgr.ack("slow", b.tid)
    check(mgr.pull("slow") is None, "重开后可继续消费至第 6 批")
    # 已确认的 fast 不重新成为待消费项。
    check(mgr.pull("fast") is None, "快订阅已确认变更不重现")
    mgr.close()
    print("  ok - ack 原子性：未确认批次可按原号/内容继续，已确认不回潮")


def _verify_pending_batches(path, label, consume=True):
    """打开 path，校验 slow 的待办 4..10（共 7 批）内容与顺序。"""
    mgr = ArchiveManager(path)
    man = load_manifest(path)
    check(mgr.pull("fast") is None, label + "：快订阅为空")
    check(mgr.subscription_cursor("slow") ==
          bytes.fromhex(man["batches"][2]["tid"]),
          label + "：慢游标仍在第 3 批")
    got = []
    for i in range(4, 11):
        b = mgr.pull("slow")
        assert b is not None, "pending batch %d" % i
        if i <= 6:
            tid, va, vb = expected_batch(man, i)
            assert b.tid == tid, "batch %d tid" % i
            assert b.changes["oa"] == va and b.changes["ob"] == vb, \
                "batch %d content" % i
        else:
            va = rnd(SIZE, 1000 + i)
            vb = rnd(SIZE, 2000 + i)
            assert b.changes["oa"] == va and b.changes["ob"] == vb, \
                "extra batch %d content" % i
        got.append(b.tid)
        if consume:
            mgr.ack("slow", b.tid)
    check(len(got) == 7, label + "：慢订阅读到 4..10 共七批")
    conn = mgr.open_connection()
    cur = conn.root()["orders"]
    check(cur["oa"] == rnd(SIZE, 1010) and cur["ob"] == rnd(SIZE, 2010),
          label + "：主表为第 10 批最新值")
    conn.close()
    mgr.close()


def test_kill_pack():
    print("== kill during pack with slow pending batches ==")
    # 场景 A：pack 被杀后直接重开，待办批次完整可读。
    path_a = fresh_path("kill_pack_a")
    proc = run_worker(path_a, "kill_pack")
    check(proc.returncode == -9, "worker A 被 SIGKILL（rc=%s）"
          % proc.returncode)
    _verify_pending_batches(path_a, "pack 被杀后重开")
    print("  ok - pack 崩溃后慢消费者七批完整")

    # 场景 B：pack 被杀后重开并补做一次完整 pack（不消费），再重开校验，
    # 证明 pack 不会回收慢消费者仍待办的批次。
    path_b = fresh_path("kill_pack_b")
    proc = run_worker(path_b, "kill_pack")
    check(proc.returncode == -9, "worker B 被 SIGKILL（rc=%s）"
          % proc.returncode)
    mgr = ArchiveManager(path_b)
    mgr.pack()
    mgr.close()
    _verify_pending_batches(path_b, "补做 pack 后重开")
    print("  ok - 补做 pack 后慢消费者七批仍完整")


def test_clean_worker():
    print("== clean worker baseline ==")
    path = fresh_path("ok")
    proc = run_worker(path, "ok")
    check(proc.returncode == 0, "干净 worker 正常退出（rc=%s）" % proc.returncode)
    verify_commit_crash(path)  # same state as kill_commit setup
    print("  ok - 无崩溃基线校验通过")


def main():
    if os.path.exists(BASE):
        shutil.rmtree(BASE)
    os.makedirs(BASE)
    test_clean_worker()
    test_kill_commit()
    test_kill_commit_truncated()
    test_kill_ack()
    test_kill_pack()
    if failures:
        print("\nSUB CRASH TESTS FAILED: %d" % len(failures))
        for f in failures:
            print(" -", f)
        sys.exit(1)
    print("\nALL SUBSCRIPTION CRASH TESTS PASSED")


if __name__ == "__main__":
    main()
