# -*- coding: utf-8 -*-
"""
archival
========

在基于 ZODB FileStorage 的运行中数据库里，对根映射下的指定入口做
"留档"（归档快照），之后可以按名称打开该留档的只读视图，也可以在该
留档的所有读事务关闭后删除它。

设计概述
--------

FileStorage 自身只按 *当前可达性* 决定 pack 后保留哪些记录：pack 会丢弃
当前对象图不可达的旧修订。直接用历史 tid 回看（或深拷贝整棵子树）都无法
同时满足 "pack 后仍完整可读" 与 "磁盘空间上限" 两个要求。

本模块采用 *延迟影子记录（lazy shadow records）+ 归档视图 OID 重定向*
方案：

1. 创建留档（:meth:`ArchiveManager.create_archive`）时，只在一个普通
   事务里记录名称 -> 入口 OID/当时各可达对象的修订号（pin 表）。这是一个
   普通提交，因此具备 FileStorage 的全部崩溃原子性。

2. pin 表通过 pickle 引用扫描（``ZODB.serialize.referencesf``）对入口做
   传递可达性遍历得到，只包含本库普通持久引用（弱引用/跨库引用本来就不会
   出现在引用流里）。

3. 在 *每次 pack 之前*，把每个留档 pin 住、但当前记录已变化或已不可达
   的对象修订物化成一个影子 OID（shadow oid）。影子记录是独立的当前
   记录，其 pickle 字节取自被 pin 的修订，并把内部持久引用 OID 精确
   重写为对应影子 OID（对仍存活、当前修订即 pin 修订的对象则映射到其
   自身 OID），从而影子子图完全自包含、不含任何会被 pack 回收的悬空
   引用。影子 OID 由持久化的持有者列表（holder）以幽灵方式引用，属于
   pack 时的当前可达对象，不会被回收。

4. 打开留档得到一个只读视图存储（:class:`ArchiveViewStorage`）。视图里
   ``load(oid)`` 被重定向：影子 OID 直接读当前记录；原 OID 若已物化则
   读对应影子，否则（pack 尚未发生）按当前修订或 ``loadSerial`` 取历史
   修订。由于影子 pickle 的引用已改写为影子 OID，沿引用遍历时整棵子图
   自洽，对象值与引用关系就是留档当时的样子。

5. 删除留档在一个普通事务里完成：移除名称与 pin 表，按引用计数释放只被
   该留档使用的影子，并从 holder 中摘掉对应幽灵，使这些影子记录在下一次
   pack 时被 GC 真正回收（这是磁盘空间能随删除而下降的关键）。删除要求
   该名称没有打开中的视图。

适用范围（题目限定）：本地 Linux、单进程持有的 FileStorage、多线程访问、
单库普通持久对象；不涉及 Blob、弱引用、跨库引用。
"""

import threading
import time
from io import BytesIO

import transaction
from ZODB.FileStorage import FileStorage
from ZODB.POSException import POSKeyError, ReadOnlyError
from ZODB.serialize import referencesf
from persistent.list import PersistentList
from persistent.mapping import PersistentMapping


# ---------------------------------------------------------------------------
# pickle 引用重写
# ---------------------------------------------------------------------------

def rewrite_pickle_refs(data, oid_map):
    """把 ZODB 记录 pickle ``data`` 中的持久引用 OID 按 ``oid_map`` 重写。

    ZODB 记录由 "类描述 pickle" + "状态 pickle" 两段（各自以 STOP 结尾）
    拼接而成。这里用标准库 ``pickletools.genops`` 分别遍历两段、维护
    模拟操作数栈，在每条 BINPERSID 处取得它消费的持久引用以及 OID 在
    原始字节流中的精确区间，然后仅在这些区间做定长原位替换。因此：
      - 只改真正的持久引用 OID，绝不误伤普通字节/字符串字段；
      - 长度不变，类描述、状态结构与全部操作码保持原样。
    不在映射表中的引用保持原 OID（用于 pack 后仍存活的活对象）。
    """
    import pickletools
    import struct
    from ZODB._compat import PersistentUnpickler

    refs = referencesf(data)
    if not any(oid in oid_map for oid in refs):
        return data

    # ZODB 记录 = 类描述 pickle + 状态 pickle，两段各自以 STOP 结尾。
    # 不能用 b'.' 切分（0x2e 可能出现在二进制载荷里）；用 noload 解析
    # 第一段，依据流当前位置得到准确边界。
    boundary_file = BytesIO(data)
    boundary_unp = PersistentUnpickler(None, lambda ref: None,
                                       boundary_file)
    boundary_unp.noload()
    first_stop = boundary_file.tell()
    segments = [(0, first_stop), (first_stop, len(data))]

    buf = bytearray(data)

    for seg_start, seg_end in segments:
        seg = bytes(data[seg_start:seg_end])
        stack = []
        for opcode, arg, rel_pos in pickletools.genops(BytesIO(seg)):
            name = opcode.name
            abs_pos = seg_start + rel_pos

            if name == "SHORT_BINBYTES":
                length = seg[rel_pos + 1]
                payload_start = abs_pos + 2
                stack.append(["bytes", arg, payload_start,
                              payload_start + length])
            elif name == "BINBYTES":
                (length,) = struct.unpack("<I",
                                          seg[rel_pos + 1:rel_pos + 5])
                payload_start = abs_pos + 5
                stack.append(["bytes", arg, payload_start,
                              payload_start + length])
            elif name in ("TUPLE1", "TUPLE2", "TUPLE3"):
                cnt = int(name[-1])
                items = stack[-cnt:]
                del stack[-cnt:]
                stack.append(["tuple", items])
            elif name == "BINPERSID":
                ref_item = stack.pop()
                if ref_item[0] == "bytes":
                    _k, oid, s, e = ref_item
                    stack.append(["ref", oid, s, e])
                else:  # (oid, klass) 元组，首元素即 OID 字节项
                    oid_item = ref_item[1][0]
                    _k, oid, s, e = oid_item
                    stack.append(["ref", oid, s, e])
            elif name in ("BINPUT", "LONG_BINPUT", "MEMOIZE", "PROTO",
                          "FRAME", "MARK", "STOP"):
                # 不压栈、不影响操作数结构。
                pass
            elif name in ("TUPLE",):
                stack.append(["tuple_mark", None, abs_pos, abs_pos])
            else:
                # 其余操作码（GLOBAL/UNICODE/容器/数值等）压通用项，
                # 仅用于维持栈深度；BINPERSID 的操作数由 TUPLE2 与
                # SHORT_BINBYTES 明确建模，不受影响。
                stack.append(["other", arg, abs_pos, abs_pos])

        for item in stack:
            if item[0] == "ref":
                _k, oid, s, e = item
                new_oid = oid_map.get(oid)
                if new_oid is not None:
                    assert e - s == len(new_oid) == len(oid)
                    buf[s:e] = new_oid

    return bytes(buf)


# ---------------------------------------------------------------------------
# 异常类型
# ---------------------------------------------------------------------------

class ArchiveError(Exception):
    """留档相关错误的基类。"""


class ArchiveExistsError(ArchiveError):
    """同名留档已经存在。"""


class ArchiveNotFoundError(ArchiveError):
    """打开/删除的名称不存在或已被删除。"""


class ArchiveInUseError(ArchiveError):
    """删除时该留档仍有打开中的只读视图。"""


class EntryNotFoundError(ArchiveError):
    """创建留档时指定入口在根映射下不存在。"""


# ---------------------------------------------------------------------------
# 内部常量
# ---------------------------------------------------------------------------

_ROOT_KEY = "_archival_registry_v1"

# 注册表内部结构（根映射下的一个 PersistentMapping）：
#   "archives" : PersistentMapping  name -> PersistentMapping(
#                    entry_oid=bytes,
#                    pins=[(oid, tid), ...]  # 普通不可变 list/tuple，
#                                            # 创建后不再修改，避免其作为
#                                            # 独立持久对象产生新修订)
#   "shadows"  : PersistentMapping  _shadow_key(oid,tid) -> PersistentMapping(
#                    "oid"=shadow_oid, "refs"=int, "holder"=holder 下标)
#   "holders"  : PersistentList      每个元素是 PersistentList，
#                                    里面放影子 OID（幽灵状态），保证影子
#                                    记录在 pack 时作为当前可达对象保留。
# 注意 PersistentMapping 的键必须是字符串，因此 (oid, tid) 用
# _shadow_key 编码，而不能直接用元组。


def _shadow_key(oid, tid):
    return oid + b"|" + tid


# ---------------------------------------------------------------------------
# 原始存储事务辅助
# ---------------------------------------------------------------------------

class _RawStoreDataManager:
    """把若干底层 ``storage.store`` 调用并入当前事务的数据管理器。

    普通 Connection 在提交时也会驱动同一个底层存储的两阶段提交，而
    FileStorage 在 ``tpc_begin`` 之后才接受 ``store``。本数据管理器
    的 sortKey 排在 Connection 之后，因此它的 ``tpc_begin`` 执行时
    存储已经进入 tpc 状态，可以安全地追加原始记录；之后由 Connection
    的 tpc_vote / tpc_finish 统一完成整个事务，保证这些原始记录与
    普通对象修改在同一个事务点原子生效。
    """

    def __init__(self, storage):
        self._storage = storage
        self._jobs = []
        self._aborted = False

    def add(self, oid, oldserial, data):
        self._jobs.append((oid, oldserial, data))

    # IDataManager
    def abort(self, trans):
        self._aborted = True

    def tpc_begin(self, trans):
        # 本 DM 的 sortKey 排在 ZODB Connection 之后，因此执行到这里时
        # Connection 已经调用过底层存储的 tpc_begin，存储处于 tpc 状态，
        # 其当前事务对象（TransactionMetaData）记录在 _transaction 上。
        # FileStorage.store 只接受这个对象，而不是全局 transaction。
        storage_txn = self._storage._transaction
        for oid, oldserial, data in self._jobs:
            self._storage.store(oid, oldserial, data, b"", storage_txn)

    def commit(self, trans):
        pass

    def tpc_vote(self, trans):
        pass

    def tpc_finish(self, trans):
        pass

    def tpc_abort(self, trans):
        self._aborted = True

    def sortKey(self):
        # ZODB Connection 的 sortKey 形如 "ZODB.connections:...:N"，
        # 这里用一个字典序更大的键，保证本 DM 在 Connection 之后进入
        # tpc_begin（此时底层存储已处于 tpc 状态）。
        return "~~archival-rawstore-%d" % id(self)


# ---------------------------------------------------------------------------
# 只读视图存储
# ---------------------------------------------------------------------------

class ArchiveViewStorage:
    """归档留档的只读存储：在底层 FileStorage 上做 OID 重定向。

    每个打开的留档拥有一个独立实例，彼此互不影响；底层存储由
    :class:`ArchiveManager` 统一持有，FileStorage 本身支持多线程
    并发读。
    """

    def __init__(self, manager, name, pins):
        self._manager = manager
        self._name = name
        # 原 OID -> 被 pin 的修订 tid（留档入口的完整传递闭包）。
        self._pins = dict(pins) if isinstance(pins, dict) else dict(pins)
        # 影子 OID 集合：物化后影子 pickle 的内部引用已经指向影子 OID。
        # 这部分在视图打开后只会增加（pack 物化），用锁保护并惰性刷新。
        self._shadow_oids = set()
        self._shadow_by_orig = {}
        self._view_lock = threading.RLock()
        self._refresh_shadows()

    def _refresh_shadows(self):
        """从注册表镜像刷新影子映射（pack 可能在视图打开后才物化影子）。"""
        with self._view_lock:
            for oid, tid in self._pins.items():
                if oid in self._shadow_by_orig:
                    continue
                soid = self._manager._find_shadow_oid(oid, tid)
                if soid is not None:
                    self._shadow_oids.add(soid)
                    self._shadow_by_orig[oid] = soid

    # -- 读操作：归档重定向的核心 ----------------------------------------

    def load(self, oid, version=b""):
        storage = self._manager._storage

        # 情况 1：oid 本身就是某条影子记录（沿影子 pickle 内部引用而来）。
        # 影子是当前记录，直接读，serial 即其当前修订。
        with self._view_lock:
            if oid in self._shadow_oids:
                return storage.load(oid)

            tid = self._pins.get(oid)
            if tid is None:
                # 不在 pin 表、也不是影子 OID：理论上不会被视图内引用触达
                # （pin 表是完整闭包）。交给底层存储，给出标准 POSKeyError。
                return storage.load(oid)

            # 惰性刷新：视图可能在某次 pack 之前打开，pack 之后才第一次
            # 访问该 OID。
            shadow_oid = self._shadow_by_orig.get(oid)
            if shadow_oid is None:
                self._refresh_shadows()
                shadow_oid = self._shadow_by_orig.get(oid)

            # 情况 2：原 OID 已物化出影子 -> 读影子当前记录。
            if shadow_oid is not None:
                data, _serial = storage.load(shadow_oid)
                # 对外暴露留档当时的修订号，保持视图一致性语义。
                return data, tid

        # 情况 3：尚未物化（pack 还没发生）。先按当前记录读；若当前
        # 修订恰好就是 pin 修订，直接可用。
        data, current_tid = storage.load(oid)
        if current_tid == tid:
            return data, current_tid
        # 当前修订已变化但 pack 未运行：历史修订仍在，按 pin 修订取。
        data = storage.loadSerial(oid, tid)
        return data, tid

    def loadBefore(self, oid, tid):
        # 视图是某一固定提交点的快照，没有 "更早历史" 语义；ZODB 普通
        # （非历史）连接只调用 load，这里给出与 load 一致的结果。
        data, serial = self.load(oid)
        return data, serial, None

    def loadSerial(self, oid, serial):
        data, _serial = self.load(oid)
        return data

    def new_oid(self):
        raise ReadOnlyError()

    # -- 写操作一律拒绝 ---------------------------------------------------

    def store(self, *args, **kwargs):
        raise ReadOnlyError()

    def deleteObject(self, *args, **kwargs):
        raise ReadOnlyError()

    def tpc_begin(self, *args, **kwargs):
        raise ReadOnlyError()

    def tpc_vote(self, *args, **kwargs):
        raise ReadOnlyError()

    def tpc_finish(self, *args, **kwargs):
        raise ReadOnlyError()

    def tpc_abort(self, *args, **kwargs):
        raise ReadOnlyError()

    def pack(self, *args, **kwargs):
        raise ReadOnlyError()

    def isReadOnly(self):
        return True

    @property
    def is_read_only(self):
        return True

    def getName(self):
        return "archive-view:%s" % self._name

    def __len__(self):
        return len(self._pins)

    def close(self):
        # 视图不持有底层存储（存储归 manager 所有），这里只做注销。
        self._manager._view_closed(self._name)

    # 其余属性/方法委托给底层存储（registerDB、sortKey、history、
    # iterator、getSize、lastTransaction 等只读元信息）。
    def __getattr__(self, attr):
        return getattr(self._manager._storage, attr)


# ---------------------------------------------------------------------------
# 主管理器
# ---------------------------------------------------------------------------

class ArchiveManager:
    """留档管理器：在一个打开的 FileStorage 数据库上提供留档接口。

    参数
    ----
    path_or_storage:
        FileStorage 数据文件路径，或一个已经打开的 FileStorage 实例。
    典型用法::

        mgr = ArchiveManager("/data/archive.fs")
        tid = mgr.create_archive("entry-name")
        with mgr.open_archive("entry-name") as conn:
            obj = conn.root()  # 视图根即留档入口对象
        mgr.delete_archive("entry-name")
        mgr.close()
    """

    def __init__(self, path_or_storage):
        if isinstance(path_or_storage, FileStorage):
            self._storage = path_or_storage
            self._owns_storage = False
        else:
            # pack_keep_old=False：pack 成功后立即删除 .old，避免历史
            # 整库副本长期占用磁盘（崩溃恢复不依赖它：pack 中途崩溃时
            # 原数据文件仍在，.pack 临时文件在下次打开时被忽略/清理）。
            self._storage = FileStorage(
                path_or_storage, create=False, read_only=False,
                pack_keep_old=False)
            self._owns_storage = True

        # 延迟导入 DB，避免模块导入时的循环依赖。
        from ZODB import DB
        # 整个进程只允许这一个 DB 包装该存储：ZODB 的 OID 分配器挂在
        # DB/连接层，若在同一存储上另开 DB，会出现 OID 分配冲突。
        # 业务侧应通过 open_connection() 取主库连接，而不是自行再包 DB。
        self._db = DB(self._storage)
        self._lock = threading.RLock()
        # name -> 打开中的视图数量
        self._open_views = {}
        # 影子表内存镜像：(oid, tid) 键字符串 -> shadow_oid。视图 load
        # 热路径直接查内存，避免每个对象都新开一次数据库连接。
        self._shadow_mirror = {}
        self._bootstrap_registry()
        self._reload_shadow_mirror()

    def _reload_shadow_mirror(self):
        """从已提交的注册表重建影子表内存镜像。"""
        conn = self._conn()
        try:
            shadows = self._get_registry(conn)["shadows"]
            self._shadow_mirror = {key: rec["oid"]
                                   for key, rec in shadows.items()}
        finally:
            transaction.abort()
            conn.close()

    # -- 主库连接 ---------------------------------------------------------

    def open_connection(self):
        """返回主库的一个普通读写连接。

        同一存储上的所有访问（业务提交与留档内部元数据）都必须经过本
        manager 持有的唯一 DB，以保证 OID 分配一致。连接用毕由调用方
        关闭，并配合全局 ``transaction`` 模块提交/中止。
        """
        return self._db.open()

    @property
    def db(self):
        return self._db

    @property
    def storage(self):
        return self._storage

    # -- 注册表引导 -------------------------------------------------------

    def _conn(self):
        return self._db.open()

    def _bootstrap_registry(self):
        """确保根映射下存在留档注册表（幂等，普通事务）。"""
        conn = self._conn()
        try:
            root = conn.root()
            if _ROOT_KEY not in root:
                registry = PersistentMapping()
                registry["archives"] = PersistentMapping()
                registry["shadows"] = PersistentMapping()
                registry["holders"] = PersistentList()
                root[_ROOT_KEY] = registry
                transaction.commit()
            else:
                transaction.abort()
        except BaseException:
            transaction.abort()
            raise
        finally:
            conn.close()

    def _get_registry(self, conn):
        return conn.root()[_ROOT_KEY]

    # -- 引用闭包遍历 -----------------------------------------------------

    def _compute_closure(self, conn, entry_oid):
        """从 entry_oid 出发，按普通持久引用求传递闭包。

        返回 dict: oid -> 当前修订 tid（即留档 pin 表）。
        """
        storage = self._storage
        pins = {}
        queue = [entry_oid]
        seen = {entry_oid}
        while queue:
            oid = queue.pop()
            data, tid = storage.load(oid)
            pins[oid] = tid
            for ref in referencesf(data):
                if ref not in seen:
                    seen.add(ref)
                    queue.append(ref)
        return pins

    def _compute_live_closure(self):
        """返回当前主库根（z64）传递可达的全部 OID 集合。

        用于区分 "当前记录仍会在 pack 后存活"（活对象）与
        "当前修订虽等于 pin 修订、但对象已不可达、会被 GC 回收"
        （被移出/替换的不可变对象）两种情况。
        """
        from ZODB.utils import z64
        storage = self._storage
        seen = set()
        queue = [z64]
        seen.add(z64)
        while queue:
            oid = queue.pop()
            try:
                data, _tid = storage.load(oid)
            except POSKeyError:
                continue
            for ref in referencesf(data):
                if ref not in seen:
                    seen.add(ref)
                    queue.append(ref)
        return seen

    # -- 影子表（含内存镜像） --------------------------------------------

    def _find_shadow_oid(self, oid, tid):
        """供视图存储热路径调用：查 (oid,tid) 的影子 OID（走内存镜像）。"""
        with self._lock:
            return self._shadow_mirror.get(_shadow_key(oid, tid))

    # -- 创建留档 ---------------------------------------------------------

    def create_archive(self, name, entry_name=None):
        """对根映射下的入口 ``entry_name`` 创建留档。

        - ``entry_name`` 省略时与 ``name`` 相同。
        - 同名留档已存在抛 :class:`ArchiveExistsError`。
        - 入口不存在抛 :class:`EntryNotFoundError`。
        - 返回留档实际所在的完整提交点事务号（bytes，8 字节）。
          内容对应该提交点（创建开始至返回之间唯一的一次完整提交）。
        """
        if not isinstance(name, str) or not name:
            raise ValueError("archive name must be a non-empty string")
        if entry_name is None:
            entry_name = name

        with self._lock:
            conn = self._conn()
            try:
                root = conn.root()
                registry = self._get_registry(conn)
                archives = registry["archives"]
                if name in archives:
                    raise ArchiveExistsError(
                        "archive %r already exists" % name)
                if entry_name not in root:
                    raise EntryNotFoundError(
                        "entry %r not found under root mapping" % entry_name)

                entry_obj = root[entry_name]
                # 确保入口已持久化并拿到 OID。
                conn.add(entry_obj)
                entry_oid = entry_obj._p_oid

                pins = self._compute_closure(conn, entry_oid)

                record = PersistentMapping()
                record["entry_oid"] = entry_oid
                # 关键：pin 表用 *普通* list/tuple 保存而不是
                # PersistentMapping。它在创建事务之后永不修改，普通
                # 不可变值随后续注册表提交时只会被内嵌拷贝、不会作为
                # 独立持久对象产生新修订，因此其中保存的修订号始终是
                # 留档当时对象的真实修订号。
                record["pins"] = list(pins.items())
                archives[name] = record

                transaction.commit()
                # 返回的事务号就是本次完整提交点的 tid。
                return self._storage.lastTransaction()
            except BaseException:
                transaction.abort()
                raise
            finally:
                conn.close()

    # -- 打开只读视图 -----------------------------------------------------

    def open_archive(self, name):
        """按名称打开留档，返回一个已打开的 :class:`ArchiveView`。

        名称不存在或已删除时抛 :class:`ArchiveNotFoundError`。
        不同名称（或同名多次打开）各自保有独立视图与连接，可并存。
        """
        with self._lock:
            conn = self._conn()
            try:
                registry = self._get_registry(conn)
                record = registry["archives"].get(name)
                if record is None:
                    raise ArchiveNotFoundError(
                        "archive %r does not exist" % name)
                entry_oid = record["entry_oid"]
                # pin 表以普通元组列表持久化，这里转成 dict 便于重定向。
                pins = dict(record["pins"])
            finally:
                transaction.abort()
                conn.close()

            view_storage = ArchiveViewStorage(self, name, pins)
            from ZODB import DB
            view_db = DB(view_storage, cache_size=200,
                         database_name="archive-view:%s" % name)
            view_conn = view_db.open()
            view = ArchiveView(name, view_conn, view_db, view_storage,
                               entry_oid)
            self._open_views[name] = self._open_views.get(name, 0) + 1
            return view

    def _view_closed(self, name):
        with self._lock:
            count = self._open_views.get(name, 0)
            if count <= 1:
                self._open_views.pop(name, None)
            else:
                self._open_views[name] = count - 1

    # -- 删除留档 ---------------------------------------------------------

    def delete_archive(self, name):
        """删除留档。要求该名称没有打开中的视图，否则抛
        :class:`ArchiveInUseError`；名称不存在抛
        :class:`ArchiveNotFoundError`。删除是一个完整事务。"""
        with self._lock:
            if self._open_views.get(name, 0) > 0:
                raise ArchiveInUseError(
                    "archive %r still has open read views" % name)
            conn = self._conn()
            try:
                registry = self._get_registry(conn)
                archives = registry["archives"]
                if name not in archives:
                    raise ArchiveNotFoundError(
                        "archive %r does not exist" % name)
                record = archives.pop(name)
                shadows = registry["shadows"]
                holders = registry["holders"]
                # 收集本次删除后引用计数归零、需要真正释放的影子 OID
                # 及其所在 holder 下标。
                to_release = []
                for oid, tid in record["pins"]:
                    key = _shadow_key(oid, tid)
                    rec = shadows.get(key)
                    if rec is None:
                        continue
                    rec["refs"] -= 1
                    if rec["refs"] <= 0:
                        to_release.append((key, rec["oid"],
                                           rec["holder"]))
                for key, shadow_oid, holder_idx in to_release:
                    del shadows[key]
                    # 从 holder 中移除该幽灵引用。holder 是
                    # PersistentList，移除会把它标记为脏并在本次事务
                    # 持久化；移除后影子 OID 不再被任何存活对象引用，
                    # 下一次 pack 的 GC 即回收其记录字节。
                    holder = holders[holder_idx]
                    for idx in range(len(holder) - 1, -1, -1):
                        if holder[idx]._p_oid == shadow_oid:
                            del holder[idx]
                            break
                transaction.commit()
                # 提交成功后同步内存镜像。
                for key, _shadow_oid, _h in to_release:
                    self._shadow_mirror.pop(key, None)
                return self._storage.lastTransaction()
            except BaseException:
                transaction.abort()
                raise
            finally:
                conn.close()

    def list_archives(self):
        """返回现存留档名称列表（快照）。"""
        with self._lock:
            conn = self._conn()
            try:
                return list(self._get_registry(conn)["archives"].keys())
            finally:
                transaction.abort()
                conn.close()

    # -- pack 前的影子物化 -----------------------------------------------

    def _materialize_before_pack(self):
        """pack 钩子：把所有留档需要、但还没有影子的修订物化成影子记录。

        物化在独立的完整事务（可能多笔）里完成，先于真正的 pack：
        一旦事务提交，影子记录就是 pack 视角下的当前可达对象；若进程
        在这些事务之间或 pack 过程中崩溃，已提交的影子同样安全，未完成
        的部分可在下次 pack 时重新物化（幂等）。
        """
        with self._lock:
            # 用独立连接做物化，避免污染调用方连接的缓存状态。
            self._materialize_once()
            # 处理 "物化过程中新数据刚好覆盖了旧当前修订" 的理论交错：
            # 本方法持有 manager 锁，create/delete 不会并发，但其他业务
            # 线程的普通提交仍可能发生。第二遍保证收敛；每遍都是幂等的。
            self._materialize_once()

    def _materialize_once(self):
        conn = self._conn()
        try:
            # 关键：连接可能持有打开前的 MVCC 快照，导致 storage.load
            # 经连接缓存返回过期修订。同步到存储最新已提交状态后再判断
            # "当前修订是否仍等于被 pin 修订"。
            conn.sync()
            registry = self._get_registry(conn)
            archives = registry["archives"]
            shadows = registry["shadows"]
            holders = registry["holders"]

            # 收集所有 (oid, tid) 需求。
            needed = {}
            for record in archives.values():
                for oid, tid in record["pins"]:
                    needed.setdefault(_shadow_key(oid, tid), (oid, tid))

            # 当前主库根的传递可达集合：只有同时满足 "当前修订==pin
            # 修订" 且 "仍在存活闭包中" 的对象才能靠活记录躲过 pack；
            # 已不可达的对象（即使其唯一/当前修订恰好等于 pin 修订）
            # 也必须物化影子，否则会被 pack 的 GC 回收。
            live = self._compute_live_closure()

            # 第一阶段：确定待物化集合，并为每个需要影子的 (oid,tid)
            # 分配影子 OID。
            # entries: [(key, orig_oid, tid, orig_data, shadow_oid)]
            entries = []
            # 本批覆盖到的全部 (oid,tid)，用于让影子子图完全自包含：
            # 即使某个对象恰好是活对象、不必新建影子，它若被本批其他
            # 影子 pickle 引用，也要能解析到一个稳定 OID。
            batch_pins = {}
            for key, (oid, tid) in needed.items():
                batch_pins[(oid, tid)] = key
                if key in shadows:
                    continue
                try:
                    _data, current_tid = self._storage.load(oid)
                except POSKeyError:
                    current_tid = None
                if current_tid == tid and oid in live:
                    # 活对象且当前修订就是被 pin 的修订，pack 会保留，
                    # 不需要为它单独建影子。
                    continue
                try:
                    orig_data = self._storage.loadSerial(oid, tid)
                except POSKeyError:
                    # 历史暂不可读（理论不会发生，钩子先于 pack），
                    # 留给下一轮处理。
                    continue
                shadow_oid = self._storage.new_oid()
                entries.append((key, oid, tid, orig_data, shadow_oid))

            if not entries:
                transaction.abort()
                return

            # 第二阶段：建立 原 OID -> 影子 OID 映射。
            # 对本批新建的影子，直接指向新影子 OID；对 "活且当前修订==
            # pin 修订" 的对象，映射到它自己的原 OID（该记录 pack 后仍
            # 在）。这样每条影子 pickle 的内部引用都能解析到一个 pack
            # 后必然存在的 OID，彻底避免悬空引用；同时不会无谓复制活
            # 对象，节省空间。
            oid_map = {orig_oid: shadow_oid
                       for _k, orig_oid, _t, _d, shadow_oid in entries}
            for (oid, tid), key in batch_pins.items():
                if oid in oid_map:
                    continue
                if key in shadows:
                    # 之前批次已建影子：指向既有影子 OID。
                    oid_map[oid] = shadows[key]["oid"]
                else:
                    # 活对象，原记录 pack 后保留，映射到自身。
                    oid_map[oid] = oid

            holder = PersistentList()
            holders.append(holder)
            holder_idx = len(holders) - 1

            raw_dm = None
            mirror_adds = []
            from persistent.interfaces import GHOST
            from ZODB.utils import z64
            for key, orig_oid, tid, orig_data, shadow_oid in entries:
                # 重写 pickle 内部持久引用，使影子子图自包含、所有
                # 内部引用都指向影子 OID，杜绝指向已被回收原 OID 的
                # 悬空引用（否则后续 pack 的 GC 会报错）。
                new_data = rewrite_pickle_refs(orig_data, oid_map)

                # 用重写后的 pickle 构造幽灵挂入缓存，holder 持有它，
                # 使影子记录在 pack 可达性分析中存活；幽灵不会被连接
                # 重新序列化，存储字节就是 new_data。
                ghost = conn._reader.getGhost(new_data)
                conn._cache.new_ghost(shadow_oid, ghost)
                if ghost._p_state != GHOST:
                    ghost._p_state = GHOST
                holder.append(ghost)

                rec = PersistentMapping()
                rec["oid"] = shadow_oid
                rec["refs"] = self._count_refs(archives, orig_oid, tid)
                rec["holder"] = holder_idx
                shadows[key] = rec

                if raw_dm is None:
                    raw_dm = _RawStoreDataManager(self._storage)
                    transaction.get().join(raw_dm)
                raw_dm.add(shadow_oid, z64, new_data)
                mirror_adds.append((key, shadow_oid))

            transaction.commit()
            # 提交成功后再更新内存镜像，保证镜像只反映已确认状态。
            for key, shadow_oid in mirror_adds:
                self._shadow_mirror[key] = shadow_oid
        except BaseException:
            transaction.abort()
            raise
        finally:
            conn.close()

    @staticmethod
    def _count_refs(archives, oid, tid):
        n = 0
        for record in archives.values():
            for ref_oid, ref_tid in record["pins"]:
                if ref_oid == oid and ref_tid == tid:
                    n += 1
        return n

    # -- 带钩子的 pack ----------------------------------------------------

    def pack(self, t=None):
        """执行 pack。调用前自动完成影子物化，保证所有留档 pack 后可读。"""
        if t is None:
            t = time.time()
        self._materialize_before_pack()
        # FileStorage.pack 需要 referencesf；DB.pack 用的就是
        # ZODB.serialize.referencesf（本模块导入的同名函数）。
        self._storage.pack(t, referencesf)

    # -- 关闭 -------------------------------------------------------------

    def close(self):
        with self._lock:
            if getattr(self, "_db", None) is not None:
                self._db.close()
                self._db = None
            if self._owns_storage and self._storage is not None:
                self._storage.close()
                self._storage = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()


class ArchiveView:
    """一个已打开的留档只读视图。

    ``conn`` 是基于归档视图存储的 ZODB 连接；``conn.root()`` 返回留档
    入口对象本身（视图里没有主库根映射，入口即根）。支持上下文管理，
    退出时关闭连接并注销视图。
    """

    def __init__(self, name, conn, db, storage, entry_oid):
        self.name = name
        self._conn = conn
        self._db = db
        self._storage = storage
        self._entry_oid = entry_oid
        self._closed = False

    def root(self):
        """返回留档入口对象（即该视图的根）。"""
        return self._conn.get(self._entry_oid)

    # 便于需要直接操作连接的场景。
    @property
    def connection(self):
        return self._conn

    def close(self):
        if self._closed:
            return
        self._closed = True
        try:
            self._conn.close()
        finally:
            self._db.close()
            self._storage.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
