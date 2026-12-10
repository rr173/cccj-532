# -*- coding: utf-8 -*-
"""磁盘空间预算测试（严格对应题目负载）。

负载：
  - 同一入口下 64 个各含 256 KiB 不易压缩数据的 *固定* 对象；
  - 另有 1 个含 512 KiB 不易压缩数据的对象，被不同数据覆盖 40 次；
  - 初始状态及第 5、10、15、20、25、30、35 次覆盖后各留一份档（共 8 份）。

计量点：停止写入、所有留档读事务关闭、完成覆盖最后一笔提交的 pack、
数据库正常重开并关闭之后。统计数据目录下数据库及留档相关文件的实际
磁盘占用合计。

约束：
  阶段一 <= 24 MiB，且 8 份留档全部可读；
  阶段二（删除其余 7 个名称、只留最早留档，再次 pack，重开关闭）
          <= 19 MiB，最早留档与主库当前目录各自可读。

运行：/workspace/venv/bin/python -I /workspace/tests/test_space.py
"""
import os
import shutil
import sys

sys.path.insert(0, "/workspace/src")
sys.path.insert(0, "/workspace/tests")

import transaction  # noqa: E402
from ZODB.FileStorage import FileStorage  # noqa: E402

from archival import ArchiveManager  # noqa: E402
from support_models import Blob, Big, Box  # noqa: E402

WORK = "/workspace/tmpdata/space"
LIMIT_1 = 24 * 1024 * 1024
LIMIT_2 = 19 * 1024 * 1024

FIXED_N = 64
FIXED_SIZE = 256 * 1024
BIG_SIZE = 512 * 1024
OVERWRITES = 40
ARCHIVE_POINTS = [0, 5, 10, 15, 20, 25, 30, 35]


def incompressible(n, seed):
    """确定性的高熵（不易压缩）字节。"""
    import hashlib
    out = bytearray()
    c = 0
    while len(out) < n:
        out += hashlib.sha256(
            seed.to_bytes(8, "little") + c.to_bytes(8, "little")).digest()
        c += 1
    return bytes(out[:n])


def dir_usage(path):
    """统计目录下所有常规文件的实际字节合计（题目口径：实际占用）。"""
    total = 0
    files = []
    for dirpath, _dirs, names in os.walk(path):
        for name in names:
            fp = os.path.join(dirpath, name)
            if os.path.isfile(fp):
                sz = os.path.getsize(fp)
                total += sz
                files.append((name, sz))
    return total, sorted(files)


def mib(n):
    return n / (1024.0 * 1024.0)


def main():
    if os.path.exists(WORK):
        shutil.rmtree(WORK)
    os.makedirs(WORK)
    db_path = os.path.join(WORK, "main.fs")
    FileStorage(db_path, create=True).close()

    mgr = ArchiveManager(db_path)

    # 初始目录：入口 Box + 64 个固定对象 + 1 个大对象。
    conn = mgr.open_connection()
    box = Box()
    for i in range(FIXED_N):
        box.items["fixed-%02d" % i] = Blob(
            incompressible(FIXED_SIZE, 1000 + i), "fixed-%02d" % i)
    box.big = Big(incompressible(BIG_SIZE, 5000), rev=0)
    conn.root()["entry"] = box
    transaction.commit()
    conn.close()

    archive_names = []

    def maybe_archive(rev):
        if rev in ARCHIVE_POINTS:
            name = "arch-rev%02d" % rev
            mgr.create_archive(name, "entry")
            archive_names.append(name)

    maybe_archive(0)

    # 40 次覆盖，每次用全新的高熵数据。
    for rev in range(1, OVERWRITES + 1):
        conn = mgr.open_connection()
        conn.root()["entry"].big = Big(
            incompressible(BIG_SIZE, 5000 + rev), rev=rev)
        transaction.commit()
        conn.close()
        maybe_archive(rev)

    assert len(archive_names) == 8, archive_names

    # 关闭所有留档读事务（本测试不在计量前持有视图）。
    # 完成覆盖最后一笔提交的 pack。
    mgr.pack()
    mgr.close()

    # 正常重开并关闭。
    mgr = ArchiveManager(db_path)
    # 计量前确认 8 份留档都能完整读完（含 pack 后首次访问的子项）。
    for name in archive_names:
        with mgr.open_archive(name) as v:
            b = v.root()
            assert len(b.items) == FIXED_N
            assert b.items["fixed-00"].data == incompressible(
                FIXED_SIZE, 1000)
            assert b.items["fixed-63"].data == incompressible(
                FIXED_SIZE, 1000 + 63)
            assert len(b.big.data) == BIG_SIZE
            rev = int(name.split("rev")[1])
            assert b.big.rev == rev
            assert b.big.data == incompressible(BIG_SIZE, 5000 + rev)
    mgr.close()

    total1, files1 = dir_usage(WORK)
    print("== 阶段一 ==")
    for name, sz in files1:
        print("  %-16s %8.3f MiB" % (name, mib(sz)))
    print("  合计 %.3f MiB (上限 24 MiB)" % mib(total1))
    assert total1 <= LIMIT_1, "%.3f > 24 MiB" % mib(total1)
    print("  ok - 8 份留档全部可读，空间 <= 24 MiB")

    # 阶段二：只保留最早的留档，删除其余 7 个名称。
    mgr = ArchiveManager(db_path)
    earliest = archive_names[0]
    for name in archive_names[1:]:
        mgr.delete_archive(name)
    assert mgr.list_archives() == [earliest]
    mgr.pack()
    mgr.close()

    mgr = ArchiveManager(db_path)
    # 最早留档仍完整。
    with mgr.open_archive(earliest) as v:
        b = v.root()
        assert len(b.items) == FIXED_N
        assert b.big.rev == 0
        assert b.big.data == incompressible(BIG_SIZE, 5000)
    # 主库当前目录仍可读，且是第 40 代。
    conn = mgr.open_connection()
    cur = conn.root()["entry"]
    assert len(cur.items) == FIXED_N
    assert cur.big.rev == OVERWRITES
    assert cur.big.data == incompressible(BIG_SIZE, 5000 + OVERWRITES)
    conn.close()
    mgr.close()

    total2, files2 = dir_usage(WORK)
    print("== 阶段二 ==")
    for name, sz in files2:
        print("  %-16s %8.3f MiB" % (name, mib(sz)))
    print("  合计 %.3f MiB (上限 19 MiB)" % mib(total2))
    assert total2 <= LIMIT_2, "%.3f > 19 MiB" % mib(total2)
    print("  ok - 最早留档与主库当前目录各自可读，空间 <= 19 MiB")
    print("\nSPACE BUDGET TESTS PASSED")


if __name__ == "__main__":
    main()
