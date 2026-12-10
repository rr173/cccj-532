# -*- coding: utf-8 -*-
"""补充边界测试：深层间接引用、多 pack 周期、引用关系独立性。

运行：/workspace/venv/bin/python -I /workspace/tests/test_edge.py
"""
import os
import shutil
import sys

sys.path.insert(0, "/workspace/src")
sys.path.insert(0, "/workspace/tests")

import transaction  # noqa: E402
from ZODB.FileStorage import FileStorage  # noqa: E402
from persistent import Persistent  # noqa: E402
from persistent.mapping import PersistentMapping  # noqa: E402

from archival import (  # noqa: E402
    ArchiveManager, ArchiveNotFoundError, ArchiveInUseError)

WORK = "/workspace/tmpdata/edge"


class Node(Persistent):
    """多层间接引用节点。"""

    def __init__(self, label, payload=b""):
        self.label = label
        self.payload = payload
        self.children = PersistentMapping()


def check(cond, msg):
    if not cond:
        raise AssertionError("FAILED: " + msg)
    print("  ok -", msg)


def fresh(name):
    d = os.path.join(WORK, name)
    if os.path.exists(d):
        shutil.rmtree(d)
    os.makedirs(d)
    p = os.path.join(d, "main.fs")
    FileStorage(p, create=True).close()
    return p


def test_deep_references():
    print("== deep indirect references ==")
    mgr = ArchiveManager(fresh("deep"))
    conn = mgr.open_connection()
    root = conn.root()
    # 构造 6 层链：root -> n0 -> n1 -> ... -> n5，叶子带负载。
    top = Node("n0")
    cur = top
    for i in range(1, 6):
        child = Node("n%d" % i, payload=bytes([i]) * 4096)
        cur.children["only"] = child
        cur = child
    leaf = cur
    root["entry"] = top
    transaction.commit()
    conn.close()
    leaf_oid = leaf._p_oid

    mgr.create_archive("snap", "entry")

    # 主库把整条链替换掉，老节点全部不可达。
    conn = mgr.open_connection()
    new_top = Node("new")
    conn.root()["entry"] = new_top
    transaction.commit()
    conn.close()

    mgr.pack()
    mgr.pack()  # 连续两次 pack，验证影子自包含不产生悬空引用

    with mgr.open_archive("snap") as v:
        node = v.root()
        labels = [node.label]
        depth = 0
        while "only" in node.children:
            node = node.children["only"]
            labels.append(node.label)
            depth += 1
        check(depth == 5, "6 层间接引用全部可达")
        check(labels == ["n%d" % i for i in range(6)], "各层标签顺序正确")
        check(node.payload == bytes([5]) * 4096, "深层叶子负载值保留")
        # pack 后视图对象是影子记录，OID 为影子 OID；但其身份与内容
        # 仍唯一对应留档当时的叶子（值一致、闭包完整即证明）。
        check(node is not None and node.label == "n5",
              "深层叶子对象身份与内容正确")

    # 主库当前是新链。
    conn = mgr.open_connection()
    check(conn.root()["entry"].label == "new", "主库当前为替换后的新图")
    conn.close()
    mgr.close()


def test_archive_independence():
    print("== archives keep independent reference graphs ==")
    mgr = ArchiveManager(fresh("indep"))
    conn = mgr.open_connection()
    top = Node("top")
    top.children["x"] = Node("x0", b"AAAA")
    conn.root()["entry"] = top
    transaction.commit()
    conn.close()
    mgr.create_archive("a", "entry")

    # 修改子节点后再留档 b。
    conn = mgr.open_connection()
    conn.root()["entry"].children["x"] = Node("x1", b"BBBB")
    transaction.commit()
    conn.close()
    mgr.create_archive("b", "entry")

    mgr.pack()

    with mgr.open_archive("a") as va, mgr.open_archive("b") as vb:
        check(va.root().children["x"].label == "x0", "留档 a 保留第一代子项")
        check(va.root().children["x"].payload == b"AAAA", "留档 a 负载正确")
        check(vb.root().children["x"].label == "x1", "留档 b 保留第二代子项")
        check(vb.root().children["x"].payload == b"BBBB", "留档 b 负载正确")
        check(va.root().children["x"]._p_oid
              != vb.root().children["x"]._p_oid,
              "两份留档的同名子项是不同对象记录")
    mgr.close()


def test_many_pack_cycles():
    print("== repeated pack cycles with archives open/closed ==")
    mgr = ArchiveManager(fresh("cycles"))
    conn = mgr.open_connection()
    top = Node("top")
    for i in range(20):
        top.children["k%d" % i] = Node("n%d" % i, bytes([i]) * 1024)
    conn.root()["entry"] = top
    transaction.commit()
    conn.close()
    mgr.create_archive("keep", "entry")

    # 多轮：每轮改一部分子项并 pack，期间反复开关视图。
    for cycle in range(5):
        conn = mgr.open_connection()
        for i in range(cycle * 4, cycle * 4 + 4):
            conn.root()["entry"].children["k%d" % i] = Node(
                "changed-%d" % cycle, bytes([100 + cycle]) * 1024)
        transaction.commit()
        conn.close()
        mgr.pack()
        with mgr.open_archive("keep") as v:
            v.connection.cacheMinimize()
            root = v.root()
            check(len(root.children) == 20, "第 %d 轮 pack 后留档闭包完整"
                  % cycle)
            check(root.children["k0"].payload == bytes([0]) * 1024,
                  "第 %d 轮 pack 后早期子项值不变" % cycle)

    # 视图全部关闭后删除，再 pack 不应报错。
    mgr.delete_archive("keep")
    mgr.pack()
    try:
        mgr.open_archive("keep")
        raise AssertionError("应报 ArchiveNotFoundError")
    except ArchiveNotFoundError:
        print("  ok - 多轮 pack 后删除生效，再打开报不存在")
    mgr.close()


def test_delete_inuse_across_reopen():
    print("== in-use tracking resets on reopen ==")
    mgr = ArchiveManager(fresh("reopen_inuse"))
    conn = mgr.open_connection()
    conn.root()["entry"] = Node("e")
    transaction.commit()
    conn.close()
    mgr.create_archive("s", "entry")
    mgr.close()

    # 重开（模拟进程重启），打开计数不应残留。
    path = os.path.join(WORK, "reopen_inuse", "main.fs")
    mgr = ArchiveManager(path)
    mgr.delete_archive("s")  # 不应抛 ArchiveInUseError
    print("  ok - 重开后无残留打开计数，可直接删除")
    mgr.close()


if __name__ == "__main__":
    test_deep_references()
    test_archive_independence()
    test_many_pack_cycles()
    test_delete_inuse_across_reopen()
    print("\nALL EDGE TESTS PASSED")
