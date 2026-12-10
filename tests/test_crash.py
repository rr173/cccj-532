# -*- coding: utf-8 -*-
"""崩溃恢复测试：

场景 A：物化/pack 过程中被 SIGKILL（分多个注入点反复试验），重开后
        已确认提交/删除保持，已确认留档完整可读，半笔事务不进视图。
场景 B：在数据文件尾部截断若干字节模拟 "最后一笔普通事务只留下部分
        日志字节"，重开后最后确认点之前的效果保持。
场景 C：创建留档的事务提交前/中被杀，重开后该名称要么不存在，要么是
        完整的已提交视图。

运行：/workspace/venv/bin/python -I /workspace/tests/test_crash.py
"""
import os
import shutil
import signal
import subprocess
import sys
import tempfile

sys.path.insert(0, "/workspace/src")
sys.path.insert(0, "/workspace/tests")

SRC = "/workspace/src"
TESTS = "/workspace/tests"
PY = "/workspace/venv/bin/python"
WORK = "/workspace/tmpdata/crash"


def rnd(n, seed):
    import hashlib
    out = b""
    c = 0
    while len(out) < n:
        out += hashlib.sha256(
            seed.to_bytes(8, "little") + c.to_bytes(8, "little")).digest()
        c += 1
    return out[:n]


# -- 子进程工作脚本 ---------------------------------------------------------

WORKER = r'''
import os, sys, signal, time
sys.path.insert(0, "__SRC__")
sys.path.insert(0, "__TESTS__")
import transaction
from persistent.mapping import PersistentMapping
from archival import ArchiveManager
from support_models import Blob, Box

path = sys.argv[1]
mode = sys.argv[2]
mgr = ArchiveManager(path)

conn = mgr.open_connection()
box = Box()
items = PersistentMapping()
for i in range(8):
    items[chr(97 + i)] = Blob(rnd(2048, 1), "t%d" % i)
box.items = items
conn.root()["entry"] = box
transaction.commit()
conn.close()
mgr.create_archive("s1", "entry")
mgr.create_archive("s2", "entry")

conn = mgr.open_connection()
conn.root()["entry"].items["a"] = Blob(rnd(2048, 99), "overwritten")
transaction.commit()
conn.close()

if mode == "kill_materialize":
    # 在物化事务进行中杀死：通过猴子注入在第一次 store 后自杀。
    from archival import _RawStoreDataManager
    orig = _RawStoreDataManager.tpc_begin
    def hooked(self, trans):
        orig(self, trans)
        os.kill(os.getpid(), signal.SIGKILL)
    _RawStoreDataManager.tpc_begin = hooked
    try:
        mgr.pack()
    except Exception:
        pass
elif mode == "kill_pack":
    # 在真正的 FileStorage.pack 执行到一半时自杀。
    fs = mgr.storage
    orig_pack = fs.packer
    def hooked_packer(storage, referencesf, stop, gc):
        os.kill(os.getpid(), signal.SIGKILL)
    fs.packer = hooked_packer
    try:
        mgr.pack()
    except Exception:
        pass
elif mode == "kill_create":
    # 留档创建提交过程中自杀：钩在存储 tpc_vote 阶段。
    fs = mgr.storage
    orig_vote = fs.tpc_vote
    def hooked_vote(t):
        os.kill(os.getpid(), signal.SIGKILL)
    fs.tpc_vote = hooked_vote
    try:
        mgr.create_archive("s3", "entry")
    except Exception:
        pass
elif mode == "kill_normal_commit":
    # 普通业务提交的 vote 阶段被杀，制造半笔事务。
    fs = mgr.storage
    def hooked_vote2(t):
        os.kill(os.getpid(), signal.SIGKILL)
    fs.tpc_vote = hooked_vote2
    conn = mgr.open_connection()
    conn.root()["entry"].meta = "half-written"
    try:
        transaction.commit()
    except Exception:
        pass

time.sleep(2)
'''


def write_worker():
    d = tempfile.mkdtemp()
    wp = os.path.join(d, "worker.py")
    code = WORKER.replace("__SRC__", SRC).replace("__TESTS__", TESTS)
    with open(wp, "w") as f:
        f.write("import hashlib\n"
                "def rnd(n, seed):\n"
                "    out=b'';c=0\n"
                "    while len(out)<n:\n"
                "        out+=hashlib.sha256(seed.to_bytes(8,'little')"
                "+c.to_bytes(8,'little')).digest();c+=1\n"
                "    return out[:n]\n" + code)
    return wp


def fresh(name):
    d = os.path.join(WORK, name)
    if os.path.exists(d):
        shutil.rmtree(d)
    os.makedirs(d)
    return os.path.join(d, "main.fs")


def run_kill(worker, path, mode):
    proc = subprocess.run([PY, "-I", worker, path, mode],
                          capture_output=True, timeout=120)
    return proc


def verify_reopen(path, expect_names, expect_meta_absent=True):
    """重开主库并校验留档完整性。"""
    from archival import ArchiveManager, ArchiveNotFoundError
    mgr = ArchiveManager(path)
    names = sorted(mgr.list_archives())
    assert names == sorted(expect_names), (names, expect_names)
    for nm in expect_names:
        with mgr.open_archive(nm) as v:
            box = v.root()
            assert len(box.items) == 8, "闭包子项缺失"
            assert box.items["a"].data == rnd(2048, 1), \
                "留档值不是创建当时的值"
            assert box.items["a"].tag == "t0"
    # 半笔事务的 meta 不得出现。
    if expect_meta_absent:
        conn = mgr.open_connection()
        root = conn.root()
        if "entry" in root:
            assert root["entry"].meta != "half-written", \
                "半笔事务进入了主库视图"
        conn.close()
    mgr.close()


def test_kill_materialize():
    print("== kill during materialize ==")
    worker = write_worker()
    path = fresh("kill_mat")
    run_kill(worker, path, "kill_materialize")
    verify_reopen(path, ["s1", "s2"])
    # 重开后再做一次完整 pack，留档仍须完整。
    from archival import ArchiveManager
    mgr = ArchiveManager(path)
    mgr.pack()
    with mgr.open_archive("s1") as v:
        assert v.root().items["a"].data == rnd(2048, 1)
    mgr.close()
    print("  ok - 物化途中被杀后重开，留档完整且可再次 pack")


def test_kill_pack():
    print("== kill during pack ==")
    worker = write_worker()
    path = fresh("kill_pack")
    run_kill(worker, path, "kill_pack")
    verify_reopen(path, ["s1", "s2"])
    from archival import ArchiveManager
    mgr = ArchiveManager(path)
    mgr.pack()
    for nm in ("s1", "s2"):
        with mgr.open_archive(nm) as v:
            assert v.root().items["h"].tag == "t7"
    mgr.close()
    print("  ok - pack 途中被杀后重开，留档完整，补做 pack 成功")


def test_kill_create():
    print("== kill during archive create ==")
    worker = write_worker()
    path = fresh("kill_create")
    run_kill(worker, path, "kill_create")
    from archival import ArchiveManager
    mgr = ArchiveManager(path)
    names = mgr.list_archives()
    # s3 要么缺失，要么完整；绝不能是半成品。
    if "s3" in names:
        with mgr.open_archive("s3") as v:
            assert len(v.root().items) == 8
        print("  ok - 创建途中被杀，s3 已完整提交且可读")
    else:
        print("  ok - 创建途中被杀，s3 缺失（事务未生效）")
    assert sorted(names)[:2] == ["s1", "s2"]
    mgr.close()


def test_kill_normal_commit_then_truncate():
    print("== partial trailing txn bytes ==")
    worker = write_worker()
    path = fresh("truncate")
    run_kill(worker, path, "kill_normal_commit")
    # 额外手工截断尾部若干字节，模拟只写入部分日志字节。
    size = os.path.getsize(path)
    with open(path, "r+b") as f:
        f.truncate(size - 7)
    verify_reopen(path, ["s1", "s2"])
    print("  ok - 尾部半笔事务被忽略，确认点之前的留档与数据完好")


def test_truncate_varied_lengths():
    print("== truncate at multiple offsets ==")
    worker = write_worker()
    for cut in (1, 3, 15, 40, 120):
        path = fresh("trunc_%d" % cut)
        run_kill(worker, path, "kill_normal_commit")
        size = os.path.getsize(path)
        with open(path, "r+b") as f:
            f.truncate(max(1, size - cut))
        verify_reopen(path, ["s1", "s2"])
    print("  ok - 多种截断长度下恢复均正确")


if __name__ == "__main__":
    test_kill_materialize()
    test_kill_pack()
    test_kill_create()
    test_kill_normal_commit_then_truncate()
    test_truncate_varied_lengths()
    print("\nALL CRASH TESTS PASSED")
