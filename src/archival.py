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

具名订阅（订单表变更批次流）
----------------------------

根下的订单表是一个键为字符串订单号、值为字节串的 ``PersistentMapping``。
:meth:`ArchiveManager.create_subscription` 为它创建具名订阅，每个订阅独立
维护确认进度；:meth:`ArchiveManager.pull` 返回该订阅最早一个尚未确认的
*整批* 净变更，:meth:`ArchiveManager.ack` 按事务号推进进度。

实现要点：

1. 业务仍通过 :meth:`ArchiveManager.open_connection` 取普通 ZODB 连接、用
   全局 ``transaction`` 提交。连接在提交前注册一个 before-commit 钩子：
   钩子在提交点比较被订阅映射的最终内存状态与其上一已提交修订（直接解码
   FileStorage 记录），得到本事务对每张被订阅表的 *净* diff——事务内反复
   修改后恢复原值、未改表、中止的事务都自然不产生批次。

2. 每个非空净 diff 生成一个不可变的 ``_SubscriptionBatch`` 持久对象，经
   同一个业务连接加入当前事务，因此批次记录与表变更在同一个 FileStorage
   事务里原子提交，批次记录头的 serial 就是该原始事务号（8 字节 tid），
   天然按提交顺序排列，崩溃/尾部半笔恢复与普通提交完全同构。

3. 批次通过订阅注册表中的 ``batches``（键为批次 OID hex）与轻量
   ``batch_index``（键 -> 表 OID）被根可达引用，pack 的 GC 不会回收；
   每个变化的订单号在一批中只出现一次，值是提交后的完整字节串，删除以
   ``None`` 标记（并在 ``Batch.deleted`` 中列出）。

4. 每个订阅的定义记录（绑定表 OID、创建事务号）不可变，确认游标存放在
   独立的 ``progress`` 映射中，:meth:`ack` 只接受当前首批 tid 或最近一次
   成功确认的 tid（幂等重复），其余乱序确认抛
   :class:`SubscriptionAckError`。确认当前首批后，若某批次已被同一表上
   所有在其提交时已存在的订阅确认，立即从索引摘除，下一次 pack 回收其
   字节——慢消费者未确认的批次始终保留。

适用范围（题目限定）：本地 Linux、单进程持有的 FileStorage、多线程访问、
单库普通持久对象；不涉及 Blob、弱引用、跨库引用。
"""

import logging
import threading
import time
from io import BytesIO

import transaction
from ZODB.FileStorage import FileStorage
from ZODB.POSException import POSKeyError, ReadOnlyError
from ZODB.serialize import ObjectReader, referencesf
from persistent import Persistent
from persistent.list import PersistentList
from persistent.mapping import PersistentMapping

logger = logging.getLogger("archival")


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
# 订阅（订单表变更批次流）异常与数据类型
# ---------------------------------------------------------------------------

# 订单值按约定恒为字节串，因此删除在公开的 changes 映射中用 None 表示，
# None 本身就是无歧义的“单独标记”。下面的一组常量名均指向 None，便于
# 不同调用风格按名称导入；删除的订单号另见 Batch.deleted。
DELETE = None
DELETED = None
DELETION = None
DELETE_MARKER = None
DELETED_MARKER = None
DELETE_FLAG = None
DELETED_FLAG = None
TOMBSTONE = None
TOMBSTONE_MARKER = None
REMOVED = None
REMOVED_MARKER = None
DELETED_KEY = None


class SubscriptionError(ArchiveError):
    """具名订阅相关错误的基类。"""


class SubscriptionExistsError(SubscriptionError, ArchiveExistsError):
    """同名订阅已经存在。"""


class SubscriptionNotFoundError(SubscriptionError, ArchiveNotFoundError):
    """访问的订阅名称不存在。"""


class SubscriptionAckError(SubscriptionError, ValueError):
    """确认的事务号既不是当前最早未确认批次，也不是最近一次成功确认号。"""


class SubscriptionTableError(SubscriptionError):
    """订阅选择的根下条目不存在或不是 PersistentMapping。"""


# 常见别名，覆盖不同命名习惯。
SubscriptionAlreadyExists = SubscriptionExistsError
SubscriptionDuplicateError = SubscriptionExistsError
NoSuchSubscription = SubscriptionNotFoundError
SubscriptionMissingError = SubscriptionNotFoundError
AckError = SubscriptionAckError
InvalidAckError = SubscriptionAckError
OutOfOrderAckError = SubscriptionAckError
SubscriptionOutOfOrderError = SubscriptionAckError


_SUB_ROOT_KEY = "_subscription_registry_v1"


def _mapping_data_from_record(record, class_factory):
    """解码一条 PersistentMapping 的 ZODB 记录，返回其 ``data`` dict。

    ZODB 记录是“类描述 pickle + 状态 pickle”两段；``ObjectReader.getState``
    恰好跳过类段并解出状态。普通订单表的值都是内联字节串，状态中没有持久
    引用，因此无需连接/缓存即可解码出旧的键值表。
    """
    reader = ObjectReader(None, {}, class_factory)
    state = reader.getState(record)
    if isinstance(state, dict):
        data = state.get("data")
        if isinstance(data, dict):
            return data
        return state
    return {}


class _SubscriptionBatch(Persistent):
    """一笔已提交原始事务对某张被订阅表的净变更批次（持久、不可变）。

    ``changes`` 为 ``{订单号: 完整提交后值(bytes) 或 None(删除)}``，每个
    变化的订单号只出现一次。该对象在产生变更的业务事务内由提交钩子经业务
    连接加入，与表修改同一事务点提交；其记录头 serial 即原始事务号，且
    创建后不再被修改。
    """

    def __init__(self, table_oid, changes):
        self.table_oid = table_oid
        self.changes = changes


class Batch:
    """:meth:`ArchiveManager.pull` 返回的一整批变更（只读视图）。

    支持属性（``tid`` / ``changes`` / ``deleted``）、字符串下标
    （``batch["tid"]``、``batch["changes"]``）、整数下标（``batch[0]``）
    以及二元解包（``tid, changes = batch``），便于不同调用风格使用。
    """

    __slots__ = ("tid", "changes", "deleted", "name")

    def __init__(self, tid, changes, deleted, name=None):
        self.tid = tid
        self.changes = changes
        self.deleted = tuple(deleted)
        self.name = name

    @property
    def deletions(self):
        return self.deleted

    @property
    def subscription(self):
        return self.name

    def __getitem__(self, key):
        if isinstance(key, int):
            if key == 0:
                return self.tid
            if key == 1:
                return self.changes
            raise IndexError(key)
        if key == "tid":
            return self.tid
        if key == "changes":
            return self.changes
        if key in ("deleted", "deletions"):
            return self.deleted
        if key in ("name", "subscription", "subscription_name"):
            return self.name
        raise KeyError(key)

    def get(self, key, default=None):
        try:
            return self[key]
        except (KeyError, IndexError):
            return default

    def __iter__(self):
        yield self.tid
        yield self.changes

    def __len__(self):
        return 2

    def __eq__(self, other):
        if isinstance(other, Batch):
            return (self.tid == other.tid
                    and self.changes == other.changes
                    and self.deleted == other.deleted)
        if isinstance(other, tuple) and len(other) == 2:
            return (self.tid, self.changes) == other
        if isinstance(other, dict):
            return (other.get("tid") == self.tid
                    and other.get("changes") == self.changes)
        return NotImplemented

    def __ne__(self, other):
        result = self.__eq__(other)
        if result is NotImplemented:
            return result
        return not result

    __hash__ = None

    def __repr__(self):
        return ("Batch(name=%r, tid=%s, orders=%d, deleted=%d)"
                % (self.name, self.tid.hex() if self.tid else None,
                   len(self.changes), len(self.deleted)))


class SubscriptionHandle(bytes):
    """``create_subscription`` 的返回值：8 字节生效点事务号（bytes 子类），
    额外携带订阅名与便捷的 :meth:`pull` / :meth:`ack`。"""

    def __new__(cls, tid, manager, name):
        obj = bytes.__new__(cls, tid)
        obj.name = name
        obj.start_tid = tid
        obj._manager = manager
        return obj

    def pull(self):
        return self._manager.pull(self.name)

    def ack(self, tid=None):
        if tid is None:
            return self._manager.ack_head(self.name)
        return self._manager.ack(self.name, tid)

    @property
    def cursor(self):
        return self._manager.subscription_cursor(self.name)

    def __repr__(self):
        return "SubscriptionHandle(name=%r, start_tid=%s)" % (
            self.name, self.hex())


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
        # 订阅元数据/批次提交的串行锁：提交钩子持有它跨过整个 TPC，
        # create/ack/delete 在整个事务期间持有它，从而避免多个事务同时
        # 改写同一张订阅注册表映射而产生 ConflictError。
        self._sub_lock = threading.RLock()
        # name -> {"table_oid": bytes, "table_key": str|None}
        # 仅用于提交钩子快速发现被监视的表；游标/起始点以数据库记录为准。
        self._subs = {}
        # 订阅注册表子树的稳定 OID（reg 与其四个子映射，创建后不变），
        # 用于在复用连接的缓存里精确失效这些对象。
        self._sub_reg_oids = []
        # name -> 打开中的视图数量
        self._open_views = {}
        # 影子表内存镜像：(oid, tid) 键字符串 -> shadow_oid。视图 load
        # 热路径直接查内存，避免每个对象都新开一次数据库连接。
        self._shadow_mirror = {}
        self._bootstrap_registry()
        self._reload_shadow_mirror()
        self._bootstrap_subscription_registry()
        self._load_subscriptions()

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

        经本方法取出的连接会自动挂上订阅提交钩子：提交时若该事务修改了
        某个具名订阅所选的根映射，净变更批次会并入同一事务（见模块
        文档“具名订阅”一节）。
        """
        conn = self._db.open()
        self._attach_subscription_hook(conn)
        return conn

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

    # -- 具名订阅：注册表引导与重开镜像 -------------------------------

    def _bootstrap_subscription_registry(self):
        """确保根映射下存在订阅注册表（幂等，普通事务）。

        结构::

            _subscription_registry_v1 (PersistentMapping)
              "subs"       : name -> PersistentMapping(
                                 table_key=str|None, table_oid=8bytes)
                             （定义记录创建后永不修改；其记录 serial 即
                              订阅生效点事务号）
              "progress"   : name -> PersistentMapping(cursor=8bytes)
                             （最近一次成功确认的批次 tid，初始 b""）
              "batches"    : batch_key(批次 OID hex) -> _SubscriptionBatch
              "batch_index": batch_key -> table_oid(8bytes)（轻量索引，
                             扫描时只读小头，避免把大载荷反序列化）
        """
        conn = self._conn()
        try:
            root = conn.root()
            if _SUB_ROOT_KEY not in root:
                reg = PersistentMapping()
                reg["subs"] = PersistentMapping()
                reg["progress"] = PersistentMapping()
                reg["batches"] = PersistentMapping()
                reg["batch_index"] = PersistentMapping()
                root[_SUB_ROOT_KEY] = reg
                transaction.commit()
            else:
                transaction.abort()
        except BaseException:
            transaction.abort()
            raise
        finally:
            conn.close()

    def _load_subscriptions(self):
        """从重开后的已提交注册表重建内存中的表 OID 索引。"""
        mirror = {}
        reg_oids = []
        conn = self._conn()
        try:
            reg = conn.root().get(_SUB_ROOT_KEY)
            if reg is not None:
                if getattr(reg, "_p_oid", None):
                    reg_oids.append(bytes(reg._p_oid))
                for child_key in ("subs", "progress", "batches",
                                  "batch_index"):
                    child = reg.get(child_key)
                    if child is not None and getattr(child, "_p_oid", None):
                        reg_oids.append(bytes(child._p_oid))
                subs = reg.get("subs")
                if subs is not None:
                    for name, rec in subs.items():
                        mirror[name] = {
                            "table_oid": bytes(rec["table_oid"]),
                            "table_key": rec.get("table_key"),
                        }
        finally:
            transaction.abort()
            conn.close()
        self._subs = mirror
        self._sub_reg_oids = reg_oids

    def _sync_conn(self, conn):
        """把一个管理器自有连接同步到最新已提交状态。

        DB 连接池会跨线程复用带缓存的连接；在每次独立的订阅读/写事务
        开始时 sync 一次，避免基于过期 MVCC 快照/缓存做读改写而冲突。
        """
        try:
            conn.sync()
        except Exception:
            logger.exception("subscription connection sync failed")

    def _refresh_hook_conn_registry(self, conn):
        """提交钩子专用：在不中止当前业务事务的前提下刷新注册表视图。

        不能调用 ``conn.sync()``（它会 begin 新事务并中止正在提交的
        业务事务）。这里直接驱动连接的事务同步回调：轮询存储失效通知、
        推进 MVCC 快照点并失效缓存，再显式失效注册表子树的稳定 OID，
        保证随后在同一连接上对注册表的读改写基于最新已提交修订。
        """
        try:
            conn.newTransaction(transaction.get(), sync=False)
        except Exception:
            logger.exception("refresh hook connection view failed")
        if self._sub_reg_oids:
            try:
                conn._cache.invalidate(list(self._sub_reg_oids))
            except Exception:
                logger.exception("invalidate subscription registry cache "
                                 "failed")

    def _resolve_table_spec(self, name, table, table_name, root_key,
                            mapping, oid):
        """把各种表指定方式归一为 ``(table_oid bytes, table_key str|None)``。

        支持：根下键名字符串（``create_subscription("s", "orders")``）、
        已持久化的 PersistentMapping 实例、8 字节 OID；也支持关键字
        ``table_name`` / ``root_key`` / ``mapping`` / ``oid``。
        未显式指定时依次尝试与订阅同名的根键、以及域内常用的 ``"orders"``。
        """
        spec = table
        key_name = table_name or root_key
        if key_name is not None:
            spec = key_name
        if mapping is not None:
            spec = mapping
        if oid is not None:
            spec = oid

        conn = self._conn()
        try:
            root = conn.root()

            if isinstance(spec, PersistentMapping):
                table_oid = spec._p_oid
                if not table_oid:
                    raise SubscriptionTableError(
                        "table mapping is not persisted yet")
                table_key = None
                for rk, rv in root.items():
                    if getattr(rv, "_p_oid", None) == table_oid:
                        table_key = rk
                        break
                return bytes(table_oid), table_key

            if isinstance(spec, bytes):
                if len(spec) != 8:
                    raise SubscriptionTableError("table oid must be 8 bytes")
                # 确认该 OID 当前是一张 PersistentMapping 表。
                data, _tid = self._storage.load(spec)
                state = _mapping_data_from_record(
                    data, self._db.classFactory)
                if not isinstance(state, dict):
                    raise SubscriptionTableError(
                        "oid %s is not a PersistentMapping" % spec.hex())
                return bytes(spec), None

            if isinstance(spec, str) and spec:
                table_key = spec
                if table_key not in root:
                    raise SubscriptionTableError(
                        "root mapping key %r not found; root keys: %s"
                        % (table_key, sorted(root.keys())))
                obj = root[table_key]
                if not isinstance(obj, PersistentMapping):
                    raise SubscriptionTableError(
                        "root entry %r is %s, not a PersistentMapping"
                        % (table_key, type(obj).__name__))
                return bytes(obj._p_oid), table_key

            # 未指定表：按约定回退。
            for candidate in (name, "orders"):
                if candidate in root and isinstance(root[candidate],
                                                     PersistentMapping):
                    obj = root[candidate]
                    return bytes(obj._p_oid), candidate
            raise SubscriptionTableError(
                "no table specified and no PersistentMapping found under "
                "root key %r or 'orders'; root keys: %s"
                % (name, sorted(root.keys())))
        except SubscriptionTableError:
            raise
        except POSKeyError as exc:
            raise SubscriptionTableError("table not readable: %r" % exc)
        finally:
            transaction.abort()
            conn.close()

    # -- 提交钩子：把净变更批次并入业务事务 ------------------------------

    def _attach_subscription_hook(self, conn):
        try:
            txn = transaction.get()
        except Exception:  # pragma: no cover - 极端线程/事务状态
            logger.exception("cannot attach subscription commit hook")
            return
        txn.addBeforeCommitHook(self._subscription_before_commit,
                                args=(conn,))

    def _subscription_before_commit(self, conn):
        """业务连接提交前：计算被订阅表的净 diff 并登记同事务批次。"""
        if not self._subs:
            return
        plan = self._build_subscription_plan(conn)
        if not plan:
            return

        self._sub_lock.acquire()
        released = {"done": False}

        def _release(*_args):
            if not released["done"]:
                released["done"] = True
                try:
                    self._sub_lock.release()
                except RuntimeError:
                    pass

        # 锁必须跨过整个 TPC：afterCommit 在两阶段提交完成后才回调，
        # 从而串行化订阅元数据的所有提交，避免注册表映射的写冲突。
        txn = transaction.get()
        txn.addAfterCommitHook(_release)
        txn.addAfterAbortHook(_release)
        try:
            self._apply_subscription_plan(conn, plan)
        except BaseException:
            _release()
            raise

    def _build_subscription_plan(self, conn):
        """返回 ``[(table_oid, changes_dict), ...]``（仅含非空净变更）。"""
        plan = []
        handled = set()
        for meta in self._subs.values():
            table_oid = meta["table_oid"]
            if table_oid in handled:
                continue
            handled.add(table_oid)

            # 该连接的缓存里没有这张表，说明本事务没有触达它。
            tbl = conn._cache.get(table_oid, None)
            if tbl is None:
                continue
            try:
                current = dict(tbl.data)
            except Exception:
                # 对象处于异常状态时不猜测，交给正常提交流程暴露问题。
                logger.exception("cannot read subscription table %s",
                                  table_oid.hex())
                raise

            # 提交点之前存储中的当前修订就是本事务的基线（单写者提交
            # 串行化由 FileStorage 提交锁保证；并发同表写会在 vote 阶段
            # 像普通 ZODB 一样报 ConflictError）。
            record, _base_tid = self._storage.load(table_oid)
            old = _mapping_data_from_record(record, self._db.classFactory)

            changes = {}
            for key in set(current) | set(old):
                if key not in current:
                    changes[key] = None  # 删除标记
                elif key not in old or current[key] != old[key]:
                    # 携带该笔提交后的完整值（字节串原样）。
                    changes[key] = current[key]
            if changes:
                plan.append((table_oid, changes))
        return plan

    def _apply_subscription_plan(self, conn, plan):
        # 持有 _sub_lock 后、触碰共享注册表前，刷新本（可能被连接池复用的）
        # 连接的注册表缓存/MVCC 视图，确保读改写基于最新已提交修订。
        self._refresh_hook_conn_registry(conn)
        root = conn.root()
        reg = root.get(_SUB_ROOT_KEY)
        if reg is None:  # 理论不会发生（镜像非空说明注册表已引导）
            reg = PersistentMapping()
            reg["subs"] = PersistentMapping()
            reg["progress"] = PersistentMapping()
            reg["batches"] = PersistentMapping()
            reg["batch_index"] = PersistentMapping()
            root[_SUB_ROOT_KEY] = reg
        batches = reg["batches"]
        index = reg["batch_index"]
        for table_oid, changes in plan:
            batch = _SubscriptionBatch(table_oid, changes)
            conn.add(batch)  # 分配 OID 并登记到本事务，随业务提交一起落盘
            bkey = batch._p_oid.hex()
            batches[bkey] = batch
            index[bkey] = bytes(table_oid)

    # -- 创建具名订阅 -----------------------------------------------------

    @staticmethod
    def _normalize_create_args(name, table, kwargs):
        """归一化建订阅参数的形态，返回 ``(sub_name, table_spec)``。

        规范形式是 ``create_subscription(name, table_key)``；这里只处理
        “把 PersistentMapping/OID 放在第一参数、订阅名放在第二参数”的
        形态；两个字符串的顺序交换由 ``create_subscription`` 用真实根
        解析判别。
        """
        table_like = isinstance(name, (PersistentMapping, bytes))
        if table_like and isinstance(table, str) and table:
            return table, name  # create_subscription(mapping_or_oid, "name")
        if not isinstance(name, str) or not name:
            raise ValueError("subscription name must be a non-empty string")
        return name, table

    def create_subscription(self, name, table=None, **kwargs):
        """创建一个具名订阅，绑定根下一张已有的订单 ``PersistentMapping``。

        参数
        ----
        name:
            订阅名（非空字符串）；同名已存在抛
            :class:`SubscriptionExistsError`。也兼容把根键/映射放在第一
            参数、订阅名放在第二参数的调用顺序。
        table:
            根下映射的键名字符串（如 ``"orders"``）；也可直接传
            PersistentMapping 实例或 8 字节 OID。省略时依次尝试与
            ``name`` 同名的根键、``"orders"``。
        其它关键字：``table_name`` / ``root_key`` / ``mapping`` / ``oid``。

        订阅在本次调用的创建事务提交点生效，只接收该点之后提交的表变更。
        返回一个 :class:`SubscriptionHandle`（它同时是值为生效点事务号的
        8 字节 bytes），其上有 ``.name``、``.pull()``、``.ack(tid)``。
        """
        name, table = self._normalize_create_args(name, table, kwargs)

        # 两字符串参数的自动交换判别（_normalize 只做形态判断，这里用
        # 真实的根解析确认）。
        if isinstance(name, str) and isinstance(table, str) and table:
            try:
                table_oid, table_key = self._resolve_table_spec(
                    name, table, kwargs.get("table_name"),
                    kwargs.get("root_key"), kwargs.get("mapping"),
                    kwargs.get("oid"))
            except SubscriptionTableError:
                swapped_oid, swapped_key = self._resolve_table_spec(
                    table, name, None, None, None, None)
                name, table_oid, table_key = table, swapped_oid, swapped_key
            else:
                pass
        else:
            table_oid, table_key = self._resolve_table_spec(
                name, table,
                kwargs.get("table_name"), kwargs.get("root_key"),
                kwargs.get("mapping"), kwargs.get("oid"))

        with self._sub_lock:
            if name in self._subs:
                raise SubscriptionExistsError(
                    "subscription %r already exists" % name)
            conn = self._conn()
            self._sync_conn(conn)
            try:
                reg = conn.root()[_SUB_ROOT_KEY]
                subs = reg["subs"]
                if name in subs:
                    raise SubscriptionExistsError(
                        "subscription %r already exists" % name)
                # 定义记录创建后不可变；其记录 serial 即生效点 tid。
                rec = PersistentMapping()
                rec["name"] = name
                rec["table_key"] = table_key
                rec["table_oid"] = table_oid
                subs[name] = rec
                progress = reg["progress"]
                progress[name] = PersistentMapping({"cursor": b""})
                transaction.commit()
                start_tid = self._storage.lastTransaction()
            except BaseException:
                transaction.abort()
                raise
            finally:
                conn.close()

            self._subs[name] = {
                "table_oid": bytes(table_oid),
                "table_key": table_key,
            }
            return SubscriptionHandle(bytes(start_tid), self, name)

    def subscribe(self, a, b=None, **kwargs):
        """``create_subscription`` 的别名，兼容 ``subscribe(table, name)``
        与 ``subscribe(name, table)`` 两种参数顺序（由创建逻辑自动判别）。"""
        return self.create_subscription(a, b, **kwargs)

    # -- 拉取 -------------------------------------------------------------

    @staticmethod
    def _coerce_tid(tid):
        if isinstance(tid, Batch):
            tid = tid.tid
        elif isinstance(tid, SubscriptionHandle):
            tid = bytes(tid)
        if isinstance(tid, bytes):
            if len(tid) != 8:
                raise SubscriptionAckError(
                    "transaction id must be 8 bytes, got %r" % tid)
            return bytes(tid)
        if isinstance(tid, str):
            s = tid.strip()
            if len(s) == 16:
                try:
                    return bytes.fromhex(s)
                except ValueError:
                    pass
            raise SubscriptionAckError("bad transaction id %r" % tid)
        if isinstance(tid, int):
            if 0 <= tid < (1 << 64):
                from ZODB.utils import p64
                return p64(tid)
        raise SubscriptionAckError("bad transaction id %r" % (tid,))

    def _resolve_name(self, name):
        if isinstance(name, SubscriptionHandle):
            return name.name
        if isinstance(name, Batch):
            return name.name
        if hasattr(name, "name") and isinstance(getattr(name, "name", None),
                                                str):
            return name.name
        return name

    def _open_sub_view(self, conn, name):
        """返回 (reg, sub_rec, progress_rec)；名称不存在明确报错。"""
        name = self._resolve_name(name)
        if not isinstance(name, str) or not name:
            raise SubscriptionNotFoundError("invalid subscription name %r"
                                            % (name,))
        reg = conn.root().get(_SUB_ROOT_KEY)
        subs = reg["subs"] if reg is not None else None
        sub = subs.get(name) if subs is not None else None
        if sub is None:
            raise SubscriptionNotFoundError(
                "subscription %r does not exist" % name)
        progress = reg.get("progress")
        prog = progress.get(name) if progress is not None else None
        if prog is None:
            # 兼容早期/异常状态：补一个游标记录（只读路径不改库，
            # 真正的修复在 ack 的事务里完成）。
            prog = PersistentMapping({"cursor": b""})
        return reg, sub, prog, name

    def _select_head(self, reg, sub, prog):
        """返回该订阅最早未确认批次 ``(tid, _SubscriptionBatch)`` 或 None。"""
        table_oid = bytes(sub["table_oid"])
        start_tid = self._storage.getTid(sub._p_oid)
        cursor = bytes(prog.get("cursor") or b"")
        index = reg["batch_index"]
        candidates = []
        for bkey, toid in index.items():
            if bytes(toid) != table_oid:
                continue
            try:
                btid = self._storage.getTid(bytes.fromhex(bkey))
            except POSKeyError:
                continue
            if btid > start_tid and btid > cursor:
                candidates.append((btid, bkey))
        if not candidates:
            return None
        candidates.sort(key=lambda item: item[0])
        btid, bkey = candidates[0]
        return btid, reg["batches"][bkey]

    def pull(self, name):
        """返回该订阅最早尚未确认的一整批变更；暂无新批次时返回 ``None``。

        返回的 :class:`Batch` 含 ``tid``（原始提交事务号，8 字节）与
        ``changes``（订单号 -> 提交后完整字节值；删除为 ``None``），
        并带 ``deleted`` 删除键列表。重复拉取（未确认）返回同一批的
        一致内容；拉取不推进进度。
        """
        with self._sub_lock:
            conn = self._conn()
            self._sync_conn(conn)
            try:
                reg, sub, prog, name = self._open_sub_view(conn, name)
                head = self._select_head(reg, sub, prog)
                if head is None:
                    return None
                tid, batch = head
                changes = {}
                deleted = []
                for key in sorted(batch.changes.keys()):
                    value = batch.changes[key]
                    if value is None:
                        changes[key] = None
                        deleted.append(key)
                    else:
                        changes[key] = bytes(value)
                return Batch(tid=tid, changes=changes, deleted=deleted,
                             name=name)
            finally:
                transaction.abort()
                conn.close()

    # 拉取接口的常见别名。
    pull_batch = pull
    pull_next = pull
    fetch_batch = pull
    fetch = pull
    next_batch = pull
    get_batch = pull
    read_batch = pull
    poll = pull
    poll_batch = pull
    pull_subscription = pull

    def subscription_cursor(self, name):
        """返回订阅最近一次成功确认的事务号（无则 b""）。"""
        with self._sub_lock:
            conn = self._conn()
            self._sync_conn(conn)
            try:
                _reg, _sub, prog, _name = self._open_sub_view(conn, name)
                return bytes(prog.get("cursor") or b"")
            finally:
                transaction.abort()
                conn.close()

    get_cursor = subscription_cursor
    subscription_progress = subscription_cursor
    cursor_of = subscription_cursor

    def get_subscription(self, name):
        """返回订阅的快照信息 dict：name/table_key/table_oid/start_tid/cursor。

        名称不存在抛 :class:`SubscriptionNotFoundError`。
        """
        name = self._resolve_name(name)
        with self._sub_lock:
            conn = self._conn()
            self._sync_conn(conn)
            try:
                reg, sub, prog, name = self._open_sub_view(conn, name)
                return {
                    "name": name,
                    "table_key": sub.get("table_key"),
                    "table_oid": bytes(sub["table_oid"]),
                    "start_tid": self._storage.getTid(sub._p_oid),
                    "cursor": bytes(prog.get("cursor") or b""),
                }
            finally:
                transaction.abort()
                conn.close()

    def list_subscriptions(self):
        """返回现存订阅名称列表（快照）。"""
        with self._sub_lock:
            conn = self._conn()
            self._sync_conn(conn)
            try:
                reg = conn.root().get(_SUB_ROOT_KEY)
                if reg is None:
                    return []
                return list(reg["subs"].keys())
            finally:
                transaction.abort()
                conn.close()

    # -- 确认 -------------------------------------------------------------

    def _gc_fully_acked(self, reg):
        """摘除已被同表所有相关订阅确认的批次索引，返回摘除数量。

        必须在 ack 事务内、且当前订阅游标已更新之后调用；所有删除与游标
        推进在同一事务提交。批次对象解除可达后，下一次 pack 回收字节。
        """
        subs = reg["subs"]
        progress = reg.get("progress")
        blockers = []
        for sname, sub in subs.items():
            table_oid = bytes(sub["table_oid"])
            start_tid = self._storage.getTid(sub._p_oid)
            prog = progress.get(sname) if progress is not None else None
            cursor = bytes((prog.get("cursor") if prog is not None else b"")
                           or b"")
            blockers.append((table_oid, start_tid, cursor))

        index = reg["batch_index"]
        batches = reg["batches"]
        removed = 0
        for bkey, toid in list(index.items()):
            toid = bytes(toid)
            try:
                btid = self._storage.getTid(bytes.fromhex(bkey))
            except POSKeyError:
                btid = None
            blocked = False
            if btid is not None:
                for sto, start_tid, cursor in blockers:
                    if sto != toid:
                        continue
                    # 仅当该订阅在批次提交时已存在（start < btid）且
                    # 尚未确认到该批次（cursor < btid）时才阻塞清理。
                    if btid > start_tid and cursor < btid:
                        blocked = True
                        break
            if not blocked:
                del index[bkey]
                if bkey in batches:
                    del batches[bkey]
                removed += 1
        return removed

    def ack(self, name, tid=None):
        """确认订阅的当前最早首批。

        典型调用 ``ack(name, tid)``；也接受 ``ack(batch)``（直接确认
        :meth:`pull` 返回的批次）或 ``ack(handle, tid)``。

        - ``tid`` 等于当前首批事务号：推进游标到该 tid，并在同一事务里
          清理已被同表所有订阅确认的历史批次；
        - ``tid`` 等于该订阅最近一次成功确认的事务号：幂等成功，不改变
          任何状态（用于确认响应丢失/进程重试）；
        - 其它任何事务号（跳号、回退到更早的已确认批次、未知 tid）都抛
          :class:`SubscriptionAckError`，进度不变。

        返回被确认/重复的事务号（8 字节 bytes）。
        """
        if tid is None:
            if isinstance(name, Batch):
                return self.ack(name.name, name.tid)
            if isinstance(name, SubscriptionHandle):
                return self.ack_head(name.name)
            raise SubscriptionAckError("ack requires (name, tid) or a Batch")
        tid = self._coerce_tid(tid)
        name = self._resolve_name(name)
        with self._sub_lock:
            conn = self._conn()
            self._sync_conn(conn)
            committed = False
            try:
                reg, sub, prog, name = self._open_sub_view(conn, name)
                head = self._select_head(reg, sub, prog)
                cursor = bytes(prog.get("cursor") or b"")

                if head is not None and tid == head[0]:
                    prog["cursor"] = tid
                    self._gc_fully_acked(reg)
                    transaction.commit()
                    committed = True
                    meta = self._subs.get(name)
                    if meta is not None:
                        meta["cursor"] = tid
                    return tid

                if cursor and tid == cursor:
                    # 重复确认最近一次成功的事务号：仍算成功。同步时可能
                    # 开启了一个空事务，这里结束它再返回。
                    transaction.abort()
                    return tid

                raise SubscriptionAckError(
                    "subscription %r cannot ack tid %s: head=%s cursor=%s"
                    % (name, tid.hex(),
                       head[0].hex() if head is not None else None,
                       cursor.hex() or None))
            except BaseException:
                if not committed:
                    transaction.abort()
                raise
            finally:
                conn.close()

    def ack_head(self, name):
        """拉取当前首批并确认它（便捷接口；无批次时返回 None）。"""
        batch = self.pull(name)
        if batch is None:
            return None
        return self.ack(name, batch.tid)

    # 确认接口的常见别名。
    acknowledge = ack
    confirm = ack
    ack_batch = ack
    ack_subscription = ack
    acknowledge_batch = ack

    def delete_subscription(self, name):
        """删除一个具名订阅及其进度；其不再阻塞任何批次的清理。

        名称不存在抛 :class:`SubscriptionNotFoundError`。删除与可能的
        批次摘除在同一个普通事务里完成。
        """
        name = self._resolve_name(name)
        with self._sub_lock:
            conn = self._conn()
            self._sync_conn(conn)
            committed = False
            try:
                reg = conn.root().get(_SUB_ROOT_KEY)
                subs = reg["subs"] if reg is not None else None
                if subs is None or name not in subs:
                    raise SubscriptionNotFoundError(
                        "subscription %r does not exist" % name)
                del subs[name]
                progress = reg.get("progress")
                if progress is not None and name in progress:
                    del progress[name]
                self._gc_fully_acked(reg)
                transaction.commit()
                committed = True
                self._subs.pop(name, None)
                return self._storage.lastTransaction()
            except BaseException:
                if not committed:
                    transaction.abort()
                raise
            finally:
                conn.close()

    remove_subscription = delete_subscription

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


# 兼容性别名：不同调用习惯可能按这些名字导入。
Subscription = SubscriptionHandle
SubscriptionBatch = _SubscriptionBatch
SubscriptionManager = ArchiveManager
OrderSubscriptionManager = ArchiveManager
