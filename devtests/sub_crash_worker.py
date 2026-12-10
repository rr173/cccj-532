# -*- coding: utf-8 -*-
"""Subprocess worker for subscription crash tests.

Usage: python -I sub_crash_worker.py <main.fs path> <mode>

Modes:
  kill_commit   : SIGKILL inside tpc_vote after the subscription-bearing
                  writer transaction's bytes were written (status still 'c').
  kill_ack      : same, but the killed transaction is slow's ack of batch 4
                  (cursor advance + GC unlink in one txn).
  kill_pack     : SIGKILL at packer entry while slow still has batches 5..10.
  ok            : clean setup only (writes manifest), no kill.
"""
import json
import os
import signal
import sys
import time

sys.path.insert(0, "/workspace/src")
sys.path.insert(0, "/workspace/tests")

import transaction  # noqa: E402
from persistent.mapping import PersistentMapping  # noqa: E402
from archival import ArchiveManager  # noqa: E402


def rnd(n, seed):
    import hashlib
    out = bytearray()
    c = 0
    while len(out) < n:
        out += hashlib.sha256(
            seed.to_bytes(8, "little") + c.to_bytes(8, "little")).digest()
        c += 1
    return bytes(out[:n])


def write_batch(mgr, i, size=4096):
    conn = mgr.open_connection()
    t = conn.root()["orders"]
    va = rnd(size, 1000 + i)
    vb = rnd(size, 2000 + i)
    t["oa"] = va
    t["ob"] = vb
    transaction.commit()
    tid = mgr.storage.lastTransaction()
    conn.close()
    return tid, va, vb


def install_vote_kill(mgr, fs):
    """Kill inside FileStorage.tpc_vote AFTER the original vote wrote the
    transaction bytes (so the tail is a real partial/checkpoint txn)."""
    orig_vote = fs.tpc_vote

    def hooked_vote(transaction_):
        try:
            orig_vote(transaction_)
        finally:
            os.kill(os.getpid(), signal.SIGKILL)

    fs.tpc_vote = hooked_vote
    # MVCC adapter instances cache copied methods on first access; drop the
    # cached tpc_vote so the patched raw-storage attribute is re-resolved.
    mvcc = getattr(mgr.db, "_mvcc_storage", None)
    for inst in list(getattr(mvcc, "_instances", set()) or ()):
        if "tpc_vote" in getattr(inst, "__dict__", {}):
            del inst.__dict__["tpc_vote"]


def main():
    path = sys.argv[1]
    mode = sys.argv[2]
    mgr = ArchiveManager(path)

    conn = mgr.open_connection()
    table = PersistentMapping()
    table["oa"] = rnd(2048, 1)
    table["ob"] = rnd(2048, 2)
    conn.root()["orders"] = table
    transaction.commit()
    conn.close()

    mgr.create_subscription("fast", "orders")
    mgr.create_subscription("slow", "orders")

    N = 6
    manifest = {"batches": []}
    for i in range(1, N + 1):
        tid, va, vb = write_batch(mgr, i)
        manifest["batches"].append({"i": i, "tid": tid.hex(),
                                    "va_seed": 1000 + i,
                                    "vb_seed": 2000 + i,
                                    "size": 4096})
        b = mgr.pull("fast")
        assert b is not None and b.tid == tid
        mgr.ack("fast", tid)
        if i <= 3:
            b = mgr.pull("slow")
            assert b is not None and b.tid == tid
            mgr.ack("slow", tid)

    with open(path + ".manifest.json", "w") as f:
        json.dump(manifest, f)

    if mode == "ok":
        mgr.close()
        print("worker ok")
        return

    fs = mgr.storage

    if mode == "kill_commit":
        # 第 7 批：一个带订阅批次的普通业务提交，在 vote 写盘后被杀。
        install_vote_kill(mgr, fs)
        conn = mgr.open_connection()
        t = conn.root()["orders"]
        t["oa"] = b"HALF-COMMIT-OA" + rnd(1024, 999)
        t["ob"] = b"HALF-COMMIT-OB" + rnd(1024, 998)
        try:
            transaction.commit()
        except Exception:
            pass
        time.sleep(2)  # 不应到达（SIGKILL）

    elif mode == "kill_ack":
        b4 = mgr.pull("slow")
        assert b4 is not None and b4.tid == bytes.fromhex(
            manifest["batches"][3]["tid"])
        install_vote_kill(mgr, fs)
        try:
            mgr.ack("slow", b4.tid)
        except Exception:
            pass
        time.sleep(2)

    elif mode == "kill_pack":
        # slow 停在第 3 批之后（游标=批3），批 4..6 仍是其待办；
        # 再补 4 批（7..10），fast 全部确认，slow 不动。
        for i in range(7, 11):
            tid, _va, _vb = write_batch(mgr, i)
            b = mgr.pull("fast")
            mgr.ack("fast", tid)
        manifest2 = {"extra": [{"i": i} for i in range(7, 11)]}
        with open(path + ".manifest2.json", "w") as f:
            json.dump(manifest2, f)

        def hooked_packer(storage, referencesf, stop, gc):
            os.kill(os.getpid(), signal.SIGKILL)

        fs.packer = hooked_packer
        try:
            mgr.pack()
        except Exception:
            pass
        time.sleep(2)

    mgr.close()


if __name__ == "__main__":
    main()
