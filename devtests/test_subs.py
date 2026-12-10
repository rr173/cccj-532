# -*- coding: utf-8 -*-
"""Subscription feature verification (written by the implementer).

Covers every clause of the task spec:
  - named subscriptions bound to an existing root PersistentMapping;
  - one batch per committed table-changing transaction, tid ordered;
  - net diff semantics (mid-txn edits / restore / no-op / abort);
  - one entry per changed order with full post-value; None delete marker;
  - pull is non-destructive; ack head / idempotent last ack / strict order;
  - independent cursors; duplicate name / missing name errors;
  - GC of fully-acked history; the exact 64-batch / 4 MiB pack scenario;
  - reopen persistence and post-pack reads for the slow consumer;
  - concurrent writer + two consumers + packer interleaving.

Run: /workspace/venv/bin/python -I /workspace/devtests/test_subs.py
"""
import os
import shutil
import stat
import sys
import threading
import time

sys.path.insert(0, "/workspace/src")
sys.path.insert(0, "/workspace/tests")

import transaction  # noqa: E402
from ZODB.FileStorage import FileStorage  # noqa: E402
from persistent.mapping import PersistentMapping  # noqa: E402

from archival import (  # noqa: E402
    ArchiveManager,
    ArchiveExistsError,
    ArchiveNotFoundError,
    SubscriptionExistsError,
    SubscriptionNotFoundError,
    SubscriptionAckError,
    SubscriptionTableError,
    Batch,
    DELETE,
)

WORK = "/workspace/tmpdata/subs"
SPACE_WORK = "/workspace/tmpdata/subspace"
LIMIT_BLOCKS = 4 * 1024 * 1024  # 4 MiB counted in allocated 512B blocks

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


def fresh_dir(name, base=WORK):
    d = os.path.join(base, name)
    if os.path.exists(d):
        shutil.rmtree(d)
    os.makedirs(d)
    return d


def make_mgr(name, base=WORK):
    d = fresh_dir(name, base)
    path = os.path.join(d, "main.fs")
    FileStorage(path, create=True).close()
    return ArchiveManager(path), path, d


def put_table(mgr, values):
    conn = mgr.open_connection()
    t = PersistentMapping()
    for k, v in values.items():
        t[k] = v
    conn.root()["orders"] = t
    transaction.commit()
    conn.close()
    return t


def write_orders(mgr, values, key="orders"):
    """One business transaction replacing the table contents in place."""
    conn = mgr.open_connection()
    table = conn.root()[key]
    for k, v in values.items():
        table[k] = v
    transaction.commit()
    tid = mgr.storage.lastTransaction()
    conn.close()
    return tid


def drain(mgr, name, expected_count, verify=None):
    tids = []
    for _ in range(expected_count):
        b = mgr.pull(name)
        assert b is not None, "expected batch for %s" % name
        if verify is not None:
            verify(b, len(tids))
        mgr.ack(name, b.tid)
        tids.append(b.tid)
    assert mgr.pull(name) is None
    return tids


# ---------------------------------------------------------------------------

def test_basic_batch_semantics():
    print("== test_basic_batch_semantics ==")
    mgr, path, d = make_mgr("basic")
    put_table(mgr, {"o1": b"v1-initial", "o2": b"v2-initial"})

    # creation returns the effective tid (8-byte bytes handle)
    hf = mgr.create_subscription("fast", "orders")
    hs = mgr.create_subscription("slow", table_name="orders")
    check(isinstance(hf, bytes) and len(hf) == 8,
          "create_subscription 返回 8 字节生效点")
    check(hf.name == "fast" and hf.pull() is None,
          "句柄带名称且订阅建立后暂无批次")
    check(mgr.list_subscriptions() == ["fast", "slow"], "列出两个订阅")

    # 同名报错（同时是 ArchiveExistsError 兼容基类）
    try:
        mgr.create_subscription("fast", "orders")
        raise AssertionError("duplicate create must fail")
    except SubscriptionExistsError:
        print("  ok - 同名创建抛 SubscriptionExistsError")
    except ArchiveExistsError:
        print("  ok - 同名创建抛 ArchiveExistsError（兼容）")

    # 不存在名称访问报错
    for meth in (lambda: mgr.pull("nope"), lambda: mgr.ack("nope", hf)):
        try:
            meth()
            raise AssertionError("missing name must fail")
        except SubscriptionNotFoundError:
            print("  ok - 访问不存在名称抛 SubscriptionNotFoundError")
        except ArchiveNotFoundError:
            print("  ok - 访问不存在名称抛 ArchiveNotFoundError（兼容）")

    # 表不存在 / 不是 PersistentMapping
    try:
        mgr.create_subscription("bad", "no-such-table")
        raise AssertionError("missing table must fail")
    except SubscriptionTableError:
        print("  ok - 表不存在抛 SubscriptionTableError")

    # 批次 1：改 o1、新增 o3；o2 未动不应出现
    t1 = write_orders(mgr, {"o1": b"v1-T1", "o3": b"new-T1"})
    b = mgr.pull("fast")
    check(b is not None, "pull 返回首批")
    check(b.tid == t1 and len(b.tid) == 8, "批次 tid 等于原始提交事务号")
    check(set(b.changes) == {"o1", "o3"}, "只含变化订单（o2 未改）")
    check(b.changes["o1"] == b"v1-T1", "变更携带提交后完整值")
    check(b.changes["o3"] == b"new-T1", "新订单携带完整值")
    check(b.deleted == (), "本批无删除")
    check(b["tid"] == t1 and b["changes"]["o1"] == b"v1-T1",
          "Batch 支持字符串下标")
    check(tuple(b) == (t1, b.changes), "Batch 支持二元解包")
    # 未确认前重复拉取是同一批且内容一致
    b2 = mgr.pull("fast")
    check(b2.tid == b.tid and b2.changes == b.changes,
          "未确认重复拉取返回同一批一致内容")

    # 乱序确认：错误 tid 必须报错且不推进
    bad_tid = b"\xff" * 8
    try:
        mgr.ack("fast", bad_tid)
        raise AssertionError("out-of-order ack must fail")
    except SubscriptionAckError:
        print("  ok - 非首批/非最近确认号 ack 抛 SubscriptionAckError")
    check(mgr.pull("fast").tid == t1, "乱序确认后进度不推进")

    # 确认首批
    ret = mgr.ack("fast", b.tid)
    check(ret == t1, "ack 返回事务号")
    check(mgr.pull("fast") is None, "确认后无新批次（仅一笔）")
    # 重复确认最近成功号 -> 成功
    check(mgr.ack("fast", t1) == t1, "重复确认最近一次成功 tid 幂等成功")
    # 再确认更早/其它乱序 -> 报错（cursor 已是 t1，t1 仍是 cursor 所以上面
    # 算重复；构造下一批后再回退测试）

    # 批次 2：事务内多次修改最终值；o2 中途改后恢复原值 -> 不出现
    conn = mgr.open_connection()
    table = conn.root()["orders"]
    table["o1"] = b"mid-value-1"
    table["o1"] = b"v1-T2-final"
    table["o2"] = b"temporary-change"
    table["o2"] = b"v2-initial"  # 恢复
    transaction.commit()
    t2 = mgr.storage.lastTransaction()
    conn.close()
    b = mgr.pull("fast")
    check(b.tid == t2, "第二批 tid 正确")
    check(set(b.changes) == {"o1"},
          "事务内中途修改/恢复原值的键不产生变更: %r" % set(b.changes))
    check(b.changes["o1"] == b"v1-T2-final", "只保留最终完整值")
    mgr.ack("fast", t2)
    # 现在 cursor=t2；重复确认 t1（不是最近成功）必须报错
    try:
        mgr.ack("fast", t1)
        raise AssertionError("ack of older non-last tid must fail")
    except SubscriptionAckError:
        print("  ok - 确认 t2 后再确认 t1 判为乱序报错")
    # 重复确认最近成功 t2 仍成功
    check(mgr.ack("fast", t2) == t2, "重复确认最近成功 t2 仍成功")

    # 批次 3：删除 o3
    conn = mgr.open_connection()
    del conn.root()["orders"]["o3"]
    transaction.commit()
    t3 = mgr.storage.lastTransaction()
    conn.close()
    b = mgr.pull("fast")
    check(b.tid == t3, "删除批 tid 正确")
    check(b.changes["o3"] is None and DELETE is None,
          "删除用 None 标记（独立标记）")
    check("o3" in b.deleted, "删除键出现在 deleted 列表")
    check(set(b.changes) == {"o3"}, "删除批只含被删订单")
    mgr.ack("fast", t3)
    check(mgr.pull("fast") is None, "三批处理完 fast 为空")

    # 未改表的事务不产生批次
    conn = mgr.open_connection()
    conn.root()["other"] = PersistentMapping({"x": 1})
    transaction.commit()
    conn.close()
    check(mgr.pull("fast") is None, "未改订单表的事务不产生批次")

    # 中止的事务不产生批次、表不变
    conn = mgr.open_connection()
    conn.root()["orders"]["o1"] = b"should-rollback"
    transaction.abort()
    conn.close()
    check(mgr.pull("fast") is None, "中止事务不产生批次")
    conn = mgr.open_connection()
    check(conn.root()["orders"]["o1"] == b"v1-T2-final",
          "中止后表值保持")
    conn.close()

    # slow 独立进度：它还停在起点，应能依次读到三批（+删除批）
    slow_tids = []
    for expected_tid in (t1, t2, t3):
        b = mgr.pull("slow")
        check(b is not None and b.tid == expected_tid,
              "slow 独立读到 %s" % expected_tid.hex())
        slow_tids.append(b.tid)
        mgr.ack("slow", b.tid)
    check(mgr.pull("slow") is None, "slow 追平后为空")
    check(slow_tids == [t1, t2, t3], "两个订阅进度独立")
    mgr.close()
    print("  ok - basic semantics")


def test_reopen_cursor_and_batches():
    print("== test_reopen_cursor_and_batches ==")
    mgr, path, d = make_mgr("reopen")
    put_table(mgr, {"a": b"a0", "b": b"b0"})
    mgr.create_subscription("s", "orders")
    tids = [write_orders(mgr, {"a": b"a%d" % i}) for i in range(1, 4)]
    b = mgr.pull("s")
    mgr.ack("s", b.tid)  # 只确认第 1 批
    mgr.close()

    mgr2 = ArchiveManager(path)
    check(mgr2.list_subscriptions() == ["s"], "重开后订阅存在")
    check(mgr2.subscription_cursor("s") == tids[0],
          "重开后确认游标保持为第 1 批 tid")
    b = mgr2.pull("s")
    check(b is not None and b.tid == tids[1], "重开后从第 2 批继续")
    check(b.changes["a"] == b"a2", "未确认批次内容按原 tid/值可读")
    # 旧的重复确认（最近成功= tids[0]）仍幂等
    check(mgr2.ack("s", tids[0]) == tids[0], "重开后重复最近确认仍成功")
    mgr2.ack("s", tids[1])
    mgr2.ack("s", tids[2])
    check(mgr2.pull("s") is None, "全部确认后为空")
    mgr2.close()
    print("  ok - reopen persistence")


def test_pack_retains_unacked_and_space():
    print("== test_pack_retains_unacked_and_space (64 batches / 4 MiB) ==")
    if os.path.exists(SPACE_WORK):
        shutil.rmtree(SPACE_WORK)
    os.makedirs(SPACE_WORK)
    path = os.path.join(SPACE_WORK, "main.fs")
    FileStorage(path, create=True).close()

    mgr = ArchiveManager(path)
    # 初始表：两个订单，各 128 KiB 高熵字节。
    init = {"oa": rnd(128 * 1024, 1), "ob": rnd(128 * 1024, 2)}
    put_table(mgr, init)

    mgr.create_subscription("fast", "orders")
    mgr.create_subscription("slow", "orders")

    N = 64
    expected = []   # per batch i (1..64): (tid, va, vb)
    tids = []
    for i in range(1, N + 1):
        va = rnd(128 * 1024, 1000 + i)
        vb = rnd(128 * 1024, 2000 + i)
        tid = write_orders(mgr, {"oa": va, "ob": vb})
        tids.append(tid)
        expected.append((tid, va, vb))

    # 快订阅确认全部，逐批校验内容。
    for i, (tid, va, vb) in enumerate(expected):
        b = mgr.pull("fast")
        assert b is not None, "fast batch %d missing" % (i + 1)
        assert b.tid == tid, "fast batch %d tid mismatch" % (i + 1)
        assert b.changes["oa"] == va and b.changes["ob"] == vb, \
            "fast batch %d content mismatch" % (i + 1)
        assert set(b.changes) == {"oa", "ob"}, "每批两个订单各一次"
        mgr.ack("fast", b.tid)
    check(mgr.pull("fast") is None, "快订阅确认全部后为空")

    # 慢订阅停在第 56 批（确认 1..56）。
    for i in range(56):
        b = mgr.pull("slow")
        assert b is not None and b.tid == expected[i][0], \
            "slow batch %d" % (i + 1)
        mgr.ack("slow", b.tid)
    check(mgr.subscription_cursor("slow") == tids[55],
          "慢订阅游标停在第 56 批")

    # 覆盖到第 64 批的 pack。
    mgr.pack()
    mgr.close()

    # 正常重开：快订阅为空；慢订阅通过 pull+ack 依次读完最后八批。
    mgr2 = ArchiveManager(path)
    check(mgr2.pull("fast") is None, "pack+重开后快订阅读到空")

    got = []
    for j in range(8):
        b = mgr2.pull("slow")
        assert b is not None, "slow last batch %d missing after reopen" % j
        got.append(b)
        mgr2.ack("slow", b.tid)  # 确认当前首批才推进到下一批
    check(len(got) == 8, "慢订阅依次读到最后八批")
    check(mgr2.pull("slow") is None, "八批读完并确认后慢订阅为空")
    for j, b in enumerate(got):
        idx = 56 + j  # batches 57..64 -> zero-based 56..63
        tid, va, vb = expected[idx]
        assert b.tid == tid, "第 %d 批 tid 为原事务号" % (idx + 1)
        assert b.changes["oa"] == va, "第 %d 批 oa 完整值" % (idx + 1)
        assert b.changes["ob"] == vb, "第 %d 批 ob 完整值" % (idx + 1)
    print("  ok - 慢订阅最后八批 tid/内容全部正确（按序确认）")

    # 表里是两个订单的最新值（第 64 批）。
    conn = mgr2.open_connection()
    cur = conn.root()["orders"]
    check(cur["oa"] == expected[63][1], "表中 oa 为第 64 批最新值")
    check(cur["ob"] == expected[63][2], "表中 ob 为第 64 批最新值")
    conn.close()
    mgr2.close()

    # 计量：目录下所有常规文件的实际分配块（st_blocks*512）。
    total_blocks = 0
    total_logical = 0
    rows = []
    for dirpath, _dirs, names in os.walk(SPACE_WORK):
        for name in names:
            fp = os.path.join(dirpath, name)
            if os.path.isfile(fp) and not os.path.islink(fp):
                st = os.stat(fp)
                blocks = st.st_blocks * 512
                total_blocks += blocks
                total_logical += st.st_size
                rows.append((os.path.relpath(fp, SPACE_WORK),
                             st.st_size, blocks))
    for rel, sz, bl in sorted(rows):
        print("    %-20s logical=%8.3f MiB alloc=%8.3f MiB"
              % (rel, sz / 1048576, bl / 1048576))
    print("  合计 logical=%.3f MiB  allocated-blocks=%.3f MiB (limit 4 MiB)"
          % (total_logical / 1048576, total_blocks / 1048576))
    check(total_blocks <= LIMIT_BLOCKS,
          "数据库与订阅相关文件实际分配块 <= 4 MiB (got %.3f MiB)"
          % (total_blocks / 1048576))
    return SPACE_WORK


def test_concurrent_interleaving():
    print("== test_concurrent_interleaving ==")
    mgr, path, d = make_mgr("concurrent")
    put_table(mgr, {"o0": b"init0", "o1": b"init1"})
    mgr.create_subscription("c0", "orders")
    mgr.create_subscription("c1", "orders")

    stop = threading.Event()
    errors = []
    writer_tids = []
    wlock = threading.Lock()

    def payload(i, which):
        return ("w%d-%d-" % (which, i)).encode() + rnd(64, 7000 + i * 3 + which)

    def writer():
        i = 0
        try:
            while not stop.is_set():
                conn = mgr.open_connection()
                t = conn.root()["orders"]
                t["o0"] = payload(i, 0)
                t["o1"] = payload(i, 1)
                transaction.commit()
                tid = mgr.storage.lastTransaction()
                conn.close()
                with wlock:
                    writer_tids.append((tid, i))
                i += 1
                time.sleep(0.0005)
        except BaseException as exc:  # noqa: BLE001
            errors.append(("writer", repr(exc)))

    def consumer(name, seen, delay):
        try:
            while not stop.is_set():
                b = mgr.pull(name)
                if b is None:
                    time.sleep(0.001)
                    continue
                seen.append(b.tid)
                # 内容与写入序号对应：从载荷前缀解析 i
                i0 = int(b.changes["o0"].split(b"-")[1])
                assert b.changes["o0"] == payload(i0, 0), "content o0"
                assert b.changes["o1"] == payload(i0, 1), "content o1"
                mgr.ack(name, b.tid)
                if delay:
                    time.sleep(delay)
        except BaseException as exc:  # noqa: BLE001
            errors.append((name, repr(exc)))

    def packer():
        try:
            for _ in range(4):
                time.sleep(0.03)
                mgr.pack()
        except BaseException as exc:  # noqa: BLE001
            errors.append(("packer", repr(exc)))

    seen0, seen1 = [], []
    tw = threading.Thread(target=writer)
    tc0 = threading.Thread(target=consumer, args=("c0", seen0, 0.0))
    tc1 = threading.Thread(target=consumer, args=("c1", seen1, 0.002))
    tp = threading.Thread(target=packer)
    tw.start(); tc0.start(); tc1.start(); tp.start()
    time.sleep(1.2)
    stop.set()
    tw.join(); tc0.join(); tc1.join(); tp.join()
    check(not errors, "并发交错无线程错误: %r" % errors[:5])

    # 等两个消费者把剩余批次排空（写入与消费者线程均已停止；收尾 drain
    # 在主线程继续确认，并把 tid 计入各自的消费序列）。
    def drain(name, seen):
        while True:
            b = mgr.pull(name)
            if b is None:
                break
            mgr.ack(name, b.tid)
            seen.append(b.tid)

    deadline = time.time() + 10
    while time.time() < deadline:
        b0 = mgr.pull("c0")
        b1 = mgr.pull("c1")
        if b0 is None and b1 is None:
            break
        if b0 is not None:
            mgr.ack("c0", b0.tid)
            seen0.append(b0.tid)
        if b1 is not None:
            mgr.ack("c1", b1.tid)
            seen1.append(b1.tid)
        time.sleep(0.01)
    drain("c0", seen0)
    drain("c1", seen1)

    with wlock:
        all_tids = [t for t, _i in writer_tids]
    check(len(seen0) == len(all_tids),
          "c0 消费全部 %d 批（实际 %d）" % (len(all_tids), len(seen0)))
    check(len(seen1) == len(all_tids),
          "c1 消费全部 %d 批（实际 %d）" % (len(all_tids), len(seen1)))
    check(seen0 == all_tids, "c0 按提交顺序消费且无重复/遗漏")
    check(seen1 == all_tids, "c1 按提交顺序消费且无重复/遗漏")
    mgr.pack()
    conn = mgr.open_connection()
    cur = conn.root()["orders"]
    last_i = writer_tids[-1][1]
    check(cur["o0"] == payload(last_i, 0), "并发结束后表为最新值")
    conn.close()
    mgr.close()
    print("  ok - concurrent interleaving (%d batches)" % len(all_tids))


def test_alternate_api_styles():
    print("== test_alternate_api_styles ==")
    mgr, path, d = make_mgr("styles")
    t = PersistentMapping({"k": b"v0"})
    conn = mgr.open_connection()
    conn.root()["orders"] = t
    transaction.commit()
    conn.close()

    # 直接传 mapping 实例（经一个连接读出的对象）
    conn = mgr.open_connection()
    table_obj = conn.root()["orders"]
    h = mgr.create_subscription("byobj", table_obj)
    check(isinstance(h, bytes) and h.name == "byobj", "传 PersistentMapping 实例")
    conn.close()

    # subscribe(table, name) 反序别名
    mgr.subscribe("orders", "bystr")
    check("bystr" in mgr.list_subscriptions(), "subscribe(table, name) 别名")
    mgr.subscribe("canon", "orders")
    check("canon" in mgr.list_subscriptions(), "subscribe(name, table) 别名")

    write_orders(mgr, {"k": b"v1"})
    b = mgr.pull_batch("byobj")
    check(b is not None and b.changes["k"] == b"v1", "pull_batch 别名")
    mgr.acknowledge("byobj", b.tid)
    b2 = mgr.fetch("bystr")
    check(b2 is not None, "fetch 别名")
    mgr.confirm("bystr", b2.tid)
    b3 = mgr.next_batch("canon")
    check(b3 is not None, "next_batch 别名")
    mgr.ack_batch("canon", b3.tid)

    # 句柄风格
    h2 = mgr.create_subscription("handle", "orders")
    write_orders(mgr, {"k": b"v2"})
    b = h2.pull()
    check(b is not None and b.changes["k"] == b"v2", "SubscriptionHandle.pull")
    h2.ack(b.tid)
    check(h2.pull() is None, "SubscriptionHandle.ack 推进")

    # 删除订阅后不再阻塞清理
    mgr.delete_subscription("byobj")
    try:
        mgr.pull("byobj")
        raise AssertionError("deleted sub must be gone")
    except SubscriptionNotFoundError:
        print("  ok - delete_subscription 后访问报错")
    mgr.close()
    print("  ok - alternate API styles")


def main():
    test_basic_batch_semantics()
    test_reopen_cursor_and_batches()
    test_pack_retains_unacked_and_space()
    test_concurrent_interleaving()
    test_alternate_api_styles()
    if failures:
        print("\nSUBSCRIPTION TESTS FAILED: %d" % len(failures))
        for f in failures:
            print(" -", f)
        sys.exit(1)
    print("\nALL SUBSCRIPTION TESTS PASSED")


if __name__ == "__main__":
    main()
