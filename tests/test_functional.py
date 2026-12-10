# -*- coding: utf-8 -*-
"""archival 的功能与交错场景测试（不涉及磁盘预算）。

运行方式（隔离环境）：
  /workspace/venv/bin/python -I /workspace/tests/test_functional.py
"""
import os
import shutil
import sys
import threading
import time

sys.path.insert(0, "/workspace/src")
sys.path.insert(0, "/workspace/tests")

import transaction  # noqa: E402
from ZODB.FileStorage import FileStorage  # noqa: E402

from archival import (  # noqa: E402
    ArchiveManager,
    ArchiveExistsError,
    ArchiveNotFoundError,
    ArchiveInUseError,
    EntryNotFoundError,
)
from support_models import Blob, Big, Box  # noqa: E402

WORK = "/workspace/tmpdata/functional"


def fresh_dir(name):
    d = os.path.join(WORK, name)
    if os.path.exists(d):
        shutil.rmtree(d)
    os.makedirs(d)
    return d


def rnd(n, seed):
    # 确定性伪随机，避免 random 模块状态干扰，数据近似不可压缩。
    import hashlib
    out = b""
    counter = 0
    while len(out) < n:
        out += hashlib.sha256(
            seed.to_bytes(8, "little") + counter.to_bytes(8, "little")
        ).digest()
        counter += 1
    return out[:n]


def check(cond, msg):
    if not cond:
        raise AssertionError("FAILED: " + msg)
    print("  ok -", msg)


def make_manager(dirname, filename="main.fs"):
    d = fresh_dir(dirname)
    path = os.path.join(d, filename)
    # 仅用 FileStorage 建库；之后所有访问都走 manager 的唯一 DB。
    fs = FileStorage(path, create=True)
    fs.close()
    return ArchiveManager(path), path


def test_basic_lifecycle():
    print("== test_basic_lifecycle ==")
    mgr, path = make_manager("basic")
    fs = mgr.storage

    conn = mgr.open_connection()
    root = conn.root()
    box = Box()
    box.items["a"] = Blob(rnd(1024, 1), "a")
    box.items["b"] = Blob(rnd(2048, 2), "b")
    root["entry"] = box
    transaction.commit()
    conn.close()

    tid = mgr.create_archive("snap", "entry")
    check(isinstance(tid, bytes) and len(tid) == 8, "create 返回 8 字节事务号")
    check(tid == fs.lastTransaction(), "返回事务号等于当前最后提交点")

    # 同名报错
    try:
        mgr.create_archive("snap", "entry")
        raise AssertionError("应当抛 ArchiveExistsError")
    except ArchiveExistsError:
        print("  ok - 同名创建报错")

    # 入口不存在
    try:
        mgr.create_archive("snap2", "missing-entry")
        raise AssertionError("应当抛 EntryNotFoundError")
    except EntryNotFoundError:
        print("  ok - 入口不存在报错")

    # 打开视图，验证内容
    with mgr.open_archive("snap") as view:
        vbox = view.root()
        check(vbox.meta == "", "视图入口可取")
        check(len(vbox.items) == 2, "间接引用子项可达")
        check(vbox.items["a"].data == rnd(1024, 1), "子项 a 值与留档时一致")
        check(vbox.items["b"].tag == "b", "子项 b 值与留档时一致")

    # 主库继续改：覆盖、删除子项
    conn = mgr.open_connection()
    root = conn.root()
    root["entry"].items["a"] = Blob(rnd(1024, 99), "a2")
    del root["entry"].items["b"]
    root["entry"].meta = "changed"
    transaction.commit()
    conn.close()

    # 旧视图内容不受影响
    with mgr.open_archive("snap") as view:
        vbox = view.root()
        check(vbox.meta == "", "主库修改后留档入口仍是旧值")
        check(vbox.items["a"].data == rnd(1024, 1), "被覆盖子项保留旧值")
        check(vbox.items["b"].data == rnd(2048, 2), "被删除子项仍可读")

    # 把入口也从根映射移除（题目场景：旧子项/目录被移出），再 pack
    conn = mgr.open_connection()
    del conn.root()["entry"]
    transaction.commit()
    conn.close()
    mgr.pack()

    with mgr.open_archive("snap") as view:
        vbox = view.root()
        check(vbox.meta == "", "pack 后留档入口旧值仍在")
        view.connection.cacheMinimize()
        check(vbox.items["a"].data == rnd(1024, 1),
              "pack 后首次访问的覆盖前子项可读")
        check(vbox.items["b"].data == rnd(2048, 2),
              "pack 后首次访问的已删除子项可读")
        check(vbox.items["b"].tag == "b", "pack 后引用关系完整")

    # 打开不存在的名称
    try:
        mgr.open_archive("nope")
        raise AssertionError("应当抛 ArchiveNotFoundError")
    except ArchiveNotFoundError:
        print("  ok - 打开不存在名称报错")

    # 打开中不能删
    view = mgr.open_archive("snap")
    try:
        mgr.delete_archive("snap")
        raise AssertionError("应当抛 ArchiveInUseError")
    except ArchiveInUseError:
        print("  ok - 视图打开中删除报错")
    view.close()

    # 删除后再打开报错，删除不存在名称报错
    mgr.delete_archive("snap")
    try:
        mgr.open_archive("snap")
        raise AssertionError("应当抛 ArchiveNotFoundError")
    except ArchiveNotFoundError:
        print("  ok - 删除后打开报错")
    try:
        mgr.delete_archive("snap")
        raise AssertionError("应当抛 ArchiveNotFoundError")
    except ArchiveNotFoundError:
        print("  ok - 删除不存在名称报错")

    # 删除后再 pack 不报错，且同名可以重新创建
    conn = mgr.open_connection()
    box2 = Box()
    box2.meta = "again"
    conn.root()["entry"] = box2
    transaction.commit()
    conn.close()
    mgr.pack()
    tid2 = mgr.create_archive("snap", "entry")
    check(tid2 != tid, "删除后同名可重新创建，得到新事务号")
    with mgr.open_archive("snap") as view:
        check(view.root().meta == "again", "新留档反映新内容")
    mgr.close()


def test_multiple_concurrent_views():
    print("== test_multiple_concurrent_views ==")
    mgr, _ = make_manager("multi")
    conn = mgr.open_connection()
    box = Box()
    box.big = Big(rnd(4096, 7), rev=0)
    conn.root()["e"] = box
    transaction.commit()
    conn.close()

    mgr.create_archive("v0", "e")
    for rev in range(1, 6):
        conn = mgr.open_connection()
        conn.root()["e"].big = Big(rnd(4096, 100 + rev), rev=rev)
        transaction.commit()
        conn.close()
        mgr.create_archive("v%d" % rev, "e")

    # 同时打开不同名称 + 同名两个视图
    views = [mgr.open_archive("v%d" % i) for i in range(6)]
    extra = mgr.open_archive("v0")
    for i, v in enumerate(views):
        check(v.root().big.rev == i, "视图 v%d 保留第 %d 代内容" % (i, i))
        check(v.root().big.data == rnd(4096, 7 if i == 0 else 100 + i),
              "视图 v%d 数据正确" % i)
    check(extra.root().big.rev == 0, "同名第二个视图独立可读")

    # 交错：视图全部开着的时候做 pack
    mgr.pack()
    for i, v in enumerate(views):
        v.connection.cacheMinimize()
        check(v.root().big.rev == i, "pack 后视图 v%d 仍完整" % i)
        check(v.root().big.data == rnd(4096, 7 if i == 0 else 100 + i),
              "pack 后视图 v%d 数据正确" % i)
    extra.connection.cacheMinimize()
    check(extra.root().big.rev == 0, "pack 后同名视图仍完整")
    for v in views:
        v.close()
    extra.close()

    # 再开一轮（新打开的留档也要能读完）
    for i in range(6):
        with mgr.open_archive("v%d" % i) as v:
            check(v.root().big.rev == i, "pack 后新打开视图 v%d 完整" % i)

    conn = mgr.open_connection()
    check(conn.root()["e"].big.rev == 5, "主库当前版本正确")
    conn.close()
    mgr.close()


def test_threads_and_interleaving():
    print("== test_threads_and_interleaving ==")
    mgr, _ = make_manager("threads")
    conn = mgr.open_connection()
    box = Box()
    box.items = {i: Blob(rnd(512, i), "t%d" % i) for i in range(16)}
    conn.root()["e"] = box
    transaction.commit()
    conn.close()

    mgr.create_archive("s0", "e")
    stop = threading.Event()
    errors = []

    def writer():
        try:
            i = 0
            while not stop.is_set():
                c = mgr.open_connection()
                c.root()["e"].meta = "w%d" % i
                c.root()["e"].items[i % 16] = Blob(rnd(512, 1000 + i),
                                                   "w%d" % i)
                transaction.commit()
                c.close()
                i += 1
                time.sleep(0.001)
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    def reader():
        try:
            while not stop.is_set():
                with mgr.open_archive("s0") as v:
                    v.connection.cacheMinimize()
                    b = v.root()
                    if not (b.meta == "" and len(b.items) == 16
                            and b.items[0].data == rnd(512, 0)):
                        raise AssertionError("留档内容被并发写污染")
        except ArchiveNotFoundError:
            pass
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    def packer():
        try:
            for _ in range(3):
                time.sleep(0.05)
                mgr.pack()
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    tw = threading.Thread(target=writer)
    trs = [threading.Thread(target=reader) for _ in range(3)]
    tp = threading.Thread(target=packer)
    tw.start()
    for t in trs:
        t.start()
    tp.start()
    time.sleep(0.5)
    stop.set()
    tw.join()
    for t in trs:
        t.join()
    tp.join()
    check(not errors, "并发读写/pack 无线程错误: %r" % errors)

    with mgr.open_archive("s0") as v:
        b = v.root()
        check(b.meta == "" and b.items[3].tag == "t3", "并发结束后留档仍完整")
    mgr.close()


def test_reopen_persistence():
    print("== test_reopen_persistence ==")
    mgr, path = make_manager("reopen")
    conn = mgr.open_connection()
    box = Box()
    box.big = Big(rnd(2048, 5), rev=0)
    conn.root()["e"] = box
    transaction.commit()
    conn.close()
    mgr.create_archive("keep", "e")
    mgr.create_archive("drop", "e")
    mgr.delete_archive("drop")
    mgr.pack()
    mgr.close()

    mgr2 = ArchiveManager(path)
    check(mgr2.list_archives() == ["keep"], "重开后已确认留档/删除状态保持")
    with mgr2.open_archive("keep") as v:
        check(v.root().big.data == rnd(2048, 5), "重开后留档完整可读")
    try:
        mgr2.open_archive("drop")
        raise AssertionError("drop 应保持删除")
    except ArchiveNotFoundError:
        print("  ok - 已删除名称重开后仍删除")
    mgr2.close()


if __name__ == "__main__":
    test_basic_lifecycle()
    test_multiple_concurrent_views()
    test_threads_and_interleaving()
    test_reopen_persistence()
    print("\nALL FUNCTIONAL TESTS PASSED")
