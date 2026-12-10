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
import os
import threading
import time
from collections import namedtuple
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


# ###########################################################################
# 跨仓调拨 + 双仓一致读（两份独立 FileStorage，同一进程管理）
# ###########################################################################
#
# 背景：两个仓库各有一份 FileStorage，库存是根下一个以货号为键、非负整数
# 为值的 PersistentMapping。普通 ZODB 连接即使把两个库放进同一个应用事务，
# 底层仍是两个独立存储的两阶段提交，进程可能在第一库提交后、第二库提交前
# 退出，造成单边生效。
#
# 方案（持久化调拨单 + 分侧提交 + 打开即恢复 + 快照屏障）：
#
# 1. 每个仓库根下有一个 ``_transfer_registry_v1`` 注册表，其中
#    ``orders`` 以单号字符串为键保存本仓侧的 ``_TransferRecord``（参数、
#    角色 src/dst、状态 prepared/committed、该侧完成后的余额）。库存变动
#    与本侧调拨记录在 *同一个 ZODB 事务* 里提交，因此每一侧的
#    “扣/加库存 + 调拨单记录”天然原子，FileStorage 尾部半笔/检查点事务在
#    重开扫描时被整体丢弃（与既有崩溃测试同构）。
#
# 2. 一笔调拨在进程内持有管理器级串行锁，按固定顺序分三个提交点完成：
#      A. 发货仓：校验余额 -> 扣减 -> 写 src/prepared 记录；
#      B. 收货仓：加货 -> 写 dst/committed 记录（内含两侧完成余额）；
#      C. 发货仓：把 src 记录补成 committed 并回填收货侧余额。
#    B 完成时两侧库存都已生效且结果已在收货侧记录中持久化；C 只是终态
#    补记。任何提交点之间崩溃，重开时 :meth:`TransferManager.recover`
#    都能把在途单调制到“两边都生效”（前向补完 B/C），或在 A 的事务被
#    日志恢复整体丢弃时什么都不做（两边都未生效）。恢复幂等。
#
# 3. 同一单号 + 相同参数再次请求：无论是否经历崩溃/重开/pack，都从已提交
#    记录回放第一次的结果，绝不再改库存；同一已完成单号换参数抛
#    :class:`OrderConflictError`。余额不足在写任何记录之前整笔拒绝，
#    因此同单号重试（补货后）照常办理。
#
# 4. 双仓读快照在打开时持有同一把串行锁、依次读取两仓库存的当前已提交
#    版本并冻结为不可变视图：快照内两个余额属于同一个逻辑调拨前沿，
#    之后即使隔了若干笔调拨或任一仓 pack，已打开快照始终看到原版本；
#    新快照能看到此前已成功返回的调拨。冻结的是库存映射内容，因此
#    pack 回收旧修订也不影响已打开读事务。

_TRANSFER_ROOT_KEY = "_transfer_registry_v1"

# 库存映射的常见根键名（按优先级）；都找不到时按“值为非负整数的
# PersistentMapping”自动发现。
_STOCK_KEY_CANDIDATES = (
    "stock", "inventory", "stocks", "stock_map", "stock_mapping",
    "inventory_map", "inventory_mapping", "balances", "balance",
    "warehouse_stock", "goods", "items", "product_stock",
    "库存", "库存表", "存货", "余额",
)

_DEFAULT_WH_ALIASES = {
    "east": ("东仓", "东", "east_warehouse", "warehouse_east",
             "east-warehouse", "East", "EAST", "E", "e"),
    "west": ("西仓", "西", "west_warehouse", "warehouse_west",
             "west-warehouse", "West", "WEST", "W", "w"),
}


# ---------------------------------------------------------------------------
# 调拨异常
# ---------------------------------------------------------------------------

class TransferError(ArchiveError):
    """跨仓调拨相关错误的基类。"""


class TransferValidationError(TransferError, ValueError):
    """调拨参数非法（单号/仓/货号/数量形态不对）。"""


class InvalidTransferError(TransferValidationError):
    """调拨请求本身不合法（如发货仓与收货仓相同）。"""


class UnknownWarehouseError(TransferValidationError):
    """请求引用了管理器未管理的仓库标识/路径/存储。"""


class WarehouseNotFoundError(UnknownWarehouseError):
    pass


class UnknownSkuError(TransferValidationError):
    """货号在某一仓的库存映射中不存在。"""

    def __init__(self, warehouse, sku, side=""):
        self.warehouse = warehouse
        self.sku = sku
        self.side = side
        super().__init__(
            "sku %r not found in warehouse %r%s"
            % (sku, warehouse, " (%s side)" % side if side else ""))


SkuNotFoundError = UnknownSkuError
ProductNotFoundError = UnknownSkuError
ItemNotFoundError = UnknownSkuError
GoodsNotFoundError = UnknownSkuError
InventoryItemNotFoundError = UnknownSkuError


class InsufficientStockError(TransferError, ValueError):
    """发货仓余额不足，整笔调拨被拒绝（未做任何修改，可重试）。"""

    def __init__(self, warehouse, sku, requested, available):
        self.warehouse = warehouse
        self.sku = sku
        self.requested = requested
        self.available = available
        super().__init__(
            "insufficient stock for sku %r in warehouse %r: "
            "requested %d, available %d"
            % (sku, warehouse, requested, available))


InsufficientBalanceError = InsufficientStockError
StockShortageError = InsufficientStockError
OutOfStockError = InsufficientStockError
NotEnoughStockError = InsufficientStockError
BalanceInsufficientError = InsufficientStockError
StockInsufficientError = InsufficientStockError
InsufficientInventoryError = InsufficientStockError
InsufficientQuantityError = InsufficientStockError


class OrderConflictError(TransferError, ValueError):
    """同一单号已完成，但本次请求参数与第一次不同。"""

    def __init__(self, order_id, stored, requested):
        self.order_id = order_id
        self.stored_params = stored
        self.requested_params = requested
        super().__init__(
            "transfer order %r was already completed with different "
            "parameters: stored=%r requested=%r"
            % (order_id, stored, requested))


TransferConflictError = OrderConflictError
DuplicateOrderError = OrderConflictError
OrderParameterMismatchError = OrderConflictError
TransferParameterMismatchError = OrderConflictError
OrderMismatchError = OrderConflictError
DuplicateTransferError = OrderConflictError
OrderAlreadyCompletedError = OrderConflictError


class TransferRecoveryError(TransferError):
    """崩溃恢复无法把在途调拨调和到一致状态。"""


# ---------------------------------------------------------------------------
# 调拨请求与结果
# ---------------------------------------------------------------------------

class TransferRequest:
    """一笔调拨请求的归一化形态。

    规范字段顺序为 ``(order_id, source, destination, sku, quantity)``，
    可由位置参数、关键字参数、dict、五元组或本类实例构造；关键字支持
    大量常见别名（``order_no/from/to/product/amount`` 等）。
    """

    __slots__ = ("order_id", "source", "destination", "sku", "quantity")

    _FIELD_ALIASES = {
        "order_id": ("order_id", "order_no", "order", "order_number", "oid",
                     "id", "request_id", "transfer_id", "transfer_no",
                     "orderId", "单号", "调拨单号"),
        "source": ("source", "src", "from_warehouse", "from", "sender",
                   "ship_from", "source_warehouse", "origin", "from_wh",
                   "src_warehouse", "发货仓", "调出仓", "出仓"),
        "destination": ("destination", "dst", "dest", "to_warehouse", "to",
                        "receiver", "ship_to", "target", "target_warehouse",
                        "destination_warehouse", "to_wh", "dst_warehouse",
                        "收货仓", "调入仓", "入仓"),
        "sku": ("sku", "product", "item", "goods", "product_code", "item_code",
                "sku_code", "product_id", "item_id", "material", "article",
                "goods_code", "货号", "商品货号", "物品"),
        "quantity": ("quantity", "qty", "amount", "count", "num", "number",
                     "qty_value", "volume", "数量", "件数"),
    }

    def __init__(self, order_id=None, source=None, destination=None,
                 sku=None, quantity=None, **kwargs):
        # 允许 TransferRequest(**任意别名)。
        values = {
            "order_id": order_id, "source": source,
            "destination": destination, "sku": sku,
            "quantity": quantity,
        }
        for field, names in self._FIELD_ALIASES.items():
            for name in names:
                if name in kwargs and kwargs[name] is not None:
                    if values[field] is None:
                        values[field] = kwargs[name]
        self.order_id = values["order_id"]
        self.source = values["source"]
        self.destination = values["destination"]
        self.sku = values["sku"]
        self.quantity = values["quantity"]

    @classmethod
    def coerce(cls, args, kwargs):
        if len(args) == 1 and isinstance(args[0], TransferRequest):
            req = args[0]
            if kwargs:
                # 关键字覆盖。
                return cls(**dict(_req_kwargs(req), **kwargs))
            return req
        if len(args) == 1 and isinstance(args[0], dict):
            data = dict(args[0])
            data.update(kwargs)
            return cls(**_dict_to_field_kwargs(data))
        if len(args) == 1 and isinstance(args[0], (tuple, list)) \
                and len(args[0]) == 5:
            seq = args[0]
            return cls(order_id=seq[0], source=seq[1],
                       destination=seq[2], sku=seq[3], quantity=seq[4],
                       **kwargs)
        if args:
            canonical = ("order_id", "source", "destination", "sku",
                         "quantity")
            init = dict(zip(canonical, args[:5]))
            return cls(**dict(init, **kwargs))
        return cls(**kwargs)

    def as_tuple(self):
        return (self.order_id, self.source, self.destination,
                self.sku, self.quantity)

    def __repr__(self):
        return ("TransferRequest(order=%r, %r->%r, sku=%r, qty=%r)"
                % (self.order_id, self.source, self.destination,
                   self.sku, self.quantity))


def _req_kwargs(req):
    return {
        "order_id": req.order_id, "source": req.source,
        "destination": req.destination, "sku": req.sku,
        "quantity": req.quantity,
    }


def _dict_to_field_kwargs(data):
    out = {}
    for field, names in TransferRequest._FIELD_ALIASES.items():
        for name in names:
            if name in data and data[name] is not None:
                out[field] = data[name]
                break
    # 也允许规范字段名直接出现。
    for field in TransferRequest._FIELD_ALIASES:
        if field in data and data[field] is not None:
            out[field] = data[field]
    return out


class TransferResult(tuple):
    """调拨成功结果。

    元组形态为 ``(单号, 发货仓完成后余额, 收货仓完成后余额)``，可直接
    三元解包；同时支持属性与字符串/仓库名下标：

    - ``r.order_id / r.order / r.order_no``
    - ``r.source_balance / r.src_balance / r.from_balance``
    - ``r.destination_balance / r.dst_balance / r.to_balance``
    - ``r.balances`` 为 ``{仓库id: 余额}``（并含 ``"source"/"destination"``
      角色键），故 ``r["east"]``、``r["src_balance"]`` 都可取。
    """

    _ORDER_KEYS = ("order_id", "order_no", "order", "order_number", "id",
                   "request_id", "transfer_id", "transfer_no", "单号")
    _SRC_KEYS = ("source_balance", "src_balance", "from_balance",
                 "source_balance_after", "src_after", "balance_source",
                 "source_bal", "from_bal", "发货仓余额")
    _DST_KEYS = ("destination_balance", "dst_balance", "to_balance",
                 "destination_balance_after", "dst_after",
                 "balance_destination", "dst_bal", "to_bal",
                 "收货仓余额")

    def __new__(cls, order_id, src_balance, dst_balance, *, source=None,
                destination=None, sku=None, quantity=None,
                src_tid=b"", dst_tid=b""):
        obj = tuple.__new__(cls, (order_id, int(src_balance),
                                  int(dst_balance)))
        obj.order_id = order_id
        obj.src_balance = int(src_balance)
        obj.dst_balance = int(dst_balance)
        obj.source = source
        obj.destination = destination
        obj.sku = sku
        obj.quantity = quantity
        obj.src_tid = bytes(src_tid or b"")
        obj.dst_tid = bytes(dst_tid or b"")
        return obj

    # -- 便捷属性 ---------------------------------------------------------

    @property
    def order(self):
        return self.order_id

    @property
    def order_no(self):
        return self.order_id

    @property
    def order_number(self):
        return self.order_id

    @property
    def src_bal(self):
        return self.src_balance

    @property
    def dst_bal(self):
        return self.dst_balance

    @property
    def from_balance(self):
        return self.src_balance

    @property
    def to_balance(self):
        return self.dst_balance

    @property
    def source_bal(self):
        return self.src_balance

    @property
    def destination_bal(self):
        return self.dst_balance

    @property
    def balances(self):
        bal = {}
        if self.source is not None:
            bal[self.source] = self.src_balance
        if self.destination is not None:
            bal[self.destination] = self.dst_balance
        bal["source"] = self.src_balance
        bal["destination"] = self.dst_balance
        bal["src"] = self.src_balance
        bal["dst"] = self.dst_balance
        return bal

    def to_dict(self):
        return {
            "order_id": self.order_id,
            "order": self.order_id,
            "source": self.source,
            "destination": self.destination,
            "sku": self.sku,
            "quantity": self.quantity,
            "source_balance": self.src_balance,
            "destination_balance": self.dst_balance,
            "src_balance": self.src_balance,
            "dst_balance": self.dst_balance,
            "balances": self.balances,
            "src_tid": self.src_tid,
            "dst_tid": self.dst_tid,
        }

    def get(self, key, default=None):
        try:
            return self[key]
        except (KeyError, IndexError):
            return default

    def __getitem__(self, key):
        if isinstance(key, str):
            if key in self._ORDER_KEYS:
                return self.order_id
            if key in self._SRC_KEYS:
                return self.src_balance
            if key in self._DST_KEYS:
                return self.dst_balance
            if key in self.balances:
                return self.balances[key]
            raise KeyError(key)
        return tuple.__getitem__(self, key)

    def __repr__(self):
        return ("TransferResult(order=%r, %s=%d, %s=%d)"
                % (self.order_id, self.source or "src", self.src_balance,
                   self.destination or "dst", self.dst_balance))


# 结果类型的常见别名。
TransferOutcome = TransferResult
TransferReceipt = TransferResult
TransferResponse = TransferResult


class _TransferRecord(Persistent):
    """单个仓库侧的持久化调拨记录（与库存变更同一事务提交）。"""

    def __init__(self, order_key, order_id, src_id, dst_id, sku, qty, role,
                 state, src_after=None, dst_after=None,
                 src_tid=b"", dst_tid=b""):
        self.order_key = order_key
        self.order_id = order_id
        self.src_id = src_id
        self.dst_id = dst_id
        self.sku = sku
        self.qty = qty
        # role: "src" 本仓是发货（扣减）侧；"dst" 本仓是收货（加货）侧。
        self.role = role
        # state: "prepared" 侧效果已提交、调拨尚未终态；"committed" 终态。
        self.state = state
        self.src_after = src_after
        self.dst_after = dst_after
        self.src_tid = src_tid or b""
        self.dst_tid = dst_tid or b""


_OrderInfo = namedtuple(
    "_OrderInfo",
    ("order_key", "order_id", "src_id", "dst_id", "sku", "qty", "role",
     "state", "src_after", "dst_after", "src_tid", "dst_tid"))


def _order_key_of(order_id):
    """单号 -> 注册表字符串键（PersistentMapping 内部 dict 虽可存任意
    可哈希键，但统一成字符串可避免类型混用并便于跨进程重放）。"""
    if isinstance(order_id, str):
        return order_id
    if isinstance(order_id, bytes):
        return order_id.hex()
    if isinstance(order_id, int) and not isinstance(order_id, bool):
        return str(order_id)
    return str(order_id)


def _validate_positive_qty(qty):
    if isinstance(qty, bool) or not isinstance(qty, int):
        raise TransferValidationError(
            "quantity must be a positive integer, got %r (%s)"
            % (qty, type(qty).__name__))
    if qty <= 0:
        raise TransferValidationError(
            "quantity must be positive, got %r" % qty)
    return qty


# ---------------------------------------------------------------------------
# 仓库句柄
# ---------------------------------------------------------------------------

class Warehouse:
    """一个仓库：一份 :class:`FileStorage` 加进程内唯一的 ZODB ``DB`` 包装，
    以及根下库存 PersistentMapping 的键定位。

    通常由 :class:`TransferManager` 创建；也可以把已有的
    :class:`ArchiveManager` / :class:`FileStorage` 直接传给管理器复用。
    """

    def __init__(self, warehouse_id, path, storage, db, *,
                 owns_db=True, owns_storage=True, stock_key=None,
                 external=None):
        self.id = warehouse_id
        self.path = path
        self.storage = storage
        self.db = db
        self.owns_db = owns_db
        self.owns_storage = owns_storage
        self.stock_key = stock_key
        self.external = external
        self._pack_lock = threading.Lock()
        self._closed = False

    def open_connection(self):
        """返回该仓库的一个普通读写 ZODB 连接（用全局 transaction 提交）。"""
        return self.db.open()

    @property
    def manager(self):
        """若该仓库由外部 :class:`ArchiveManager` 提供，返回它。"""
        return self.external

    def pack(self, t=None, referencesf=None):
        """对本仓 FileStorage 执行一次普通 pack（与调拨/读并发安全）。"""
        from ZODB.serialize import referencesf as _referencesf
        if referencesf is None:
            referencesf = _referencesf
        if t is None:
            t = time.time()
        with self._pack_lock:
            return self.storage.pack(t, referencesf)

    def last_transaction(self):
        return self.storage.lastTransaction()

    def close(self):
        if self._closed:
            return
        self._closed = True
        if self.owns_db and self.db is not None:
            try:
                self.db.close()
            except Exception:  # noqa: BLE001
                logger.exception("close warehouse DB %r failed", self.id)
        if self.owns_storage and self.storage is not None:
            try:
                self.storage.close()
            except Exception:  # noqa: BLE001
                logger.exception("close warehouse storage %r failed",
                                 self.id)

    def __repr__(self):
        return "Warehouse(id=%r, path=%r)" % (self.id, self.path)


# ---------------------------------------------------------------------------
# 双仓一致读快照
# ---------------------------------------------------------------------------

class DualInventorySnapshot:
    """一次双仓读事务在打开时刻冻结的库存视图。

    数据是两个仓库库存映射的不可变快照（普通 dict 副本），因此：

    - 两个仓的余额属于同一个逻辑调拨前沿（打开快照时管理器串行锁保证
      没有调拨只完成一半）；
    - 打开之后发生的调拨、pack、重开都不影响本快照；
    - 支持 ``snap.balance("east", "SKU")``、
      ``snap["east"]["SKU"]``、``snap.get("east", "SKU")``、
      ``snap.warehouse("east")`` / ``snap.east`` / ``snap.west`` 等用法，
      并可作为上下文管理器使用。
    """

    def __init__(self, manager, warehouses, data, tids=None):
        self._manager = manager
        self._warehouses = tuple(warehouses)
        self._data = {wid: dict(mapping) for wid, mapping in data.items()}
        self.tids = dict(tids or {})
        self.closed = False
        if len(self._warehouses) == 2:
            self.east = dict(self._data[self._warehouses[0].id])
            self.west = dict(self._data[self._warehouses[1].id])
        else:
            self.east = None
            self.west = None

    @property
    def balances(self):
        """``{仓库id: {货号: 余额}}``（快照内容）。"""
        return self._data

    @property
    def warehouse_ids(self):
        return tuple(self._data.keys())

    def warehouse(self, warehouse):
        """返回指定仓库在本快照中的货号->余额 dict 副本。"""
        wh = self._manager._resolve_warehouse(warehouse)
        return dict(self._data[wh.id])

    def balance(self, warehouse, sku, default=None):
        """返回某仓某货号在快照版本中的余额；货号不存在返回 default。"""
        wh = self._manager._resolve_warehouse(warehouse)
        return self._data[wh.id].get(sku, default)

    def get(self, warehouse, sku=None, default=None):
        if sku is None:
            return self.warehouse(warehouse)
        return self.balance(warehouse, sku, default)

    def read(self, warehouse, sku=None):
        return self.get(warehouse, sku)

    def as_dict(self):
        return {wid: dict(mapping) for wid, mapping in self._data.items()}

    def as_pair(self):
        """按管理器中的仓库顺序返回 ``(第一仓dict, 第二仓dict)``。"""
        return (dict(self._data[self._warehouses[0].id]),
                dict(self._data[self._warehouses[1].id]))

    def __getitem__(self, key):
        if isinstance(key, tuple) and len(key) == 2:
            return self.balance(key[0], key[1])
        return self._data[key]

    def __contains__(self, key):
        return key in self._data

    def __iter__(self):
        return iter(self._data)

    def keys(self):
        return self._data.keys()

    def values(self):
        return self._data.values()

    def items(self):
        return self._data.items()

    def close(self):
        self.closed = True

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    def __repr__(self):
        return "DualInventorySnapshot(warehouses=%s, tids=%s)" % (
            self.warehouse_ids,
            {k: (v.hex() if isinstance(v, bytes) else v)
             for k, v in self.tids.items()})


DualReadView = DualInventorySnapshot
DualInventoryView = DualInventorySnapshot
ConsistentSnapshot = DualInventorySnapshot
InventorySnapshot = DualInventorySnapshot
DualReadTransaction = DualInventorySnapshot
DualRead = DualInventorySnapshot


# ---------------------------------------------------------------------------
# 双仓调拨管理器
# ---------------------------------------------------------------------------

class TransferManager:
    """管理两份独立 FileStorage（两个仓库）的跨仓调拨与双仓一致读。

    构造方式（均支持）::

        TransferManager(east_path, west_path)                 # 位置两路径
        TransferManager({"east": p1, "west": p2})             # id->路径
        TransferManager([("east", p1), ("west", p2)])         # (id, path)
        TransferManager(east=p1, west=p2)                     # 关键字
        TransferManager(east_fs, west_fs)                     # FileStorage
        TransferManager(am_east, am_west)                     # ArchiveManager

    位置传入的两个仓库默认 id 为 ``"east"`` / ``"west"``，并接受
    ``"东仓"/"西仓"``、序号 ``0/1``、路径、FileStorage 等多种仓别指定方式。

    典型用法::

        mgr = TransferManager("/data/east.fs", "/data/west.fs")
        receipt = mgr.transfer("ORD-1", "east", "west", "SKU-1", 10)
        # receipt == ("ORD-1", east_after, west_after)
        with mgr.snapshot() as snap:
            e = snap.balance("east", "SKU-1")
            w = snap.balance("west", "SKU-1")
        mgr.pack()
        mgr.close()
    """

    _EAST_KW = ("east", "east_path", "east_storage", "east_fs",
                "east_manager", "east_warehouse", "warehouse_east",
                "wh_east", "east_spec", "a", "first", "first_warehouse")
    _WEST_KW = ("west", "west_path", "west_storage", "west_fs",
                "west_manager", "west_warehouse", "warehouse_west",
                "wh_west", "west_spec", "b", "second", "second_warehouse")

    def __init__(self, warehouses=None, *more, **options):
        self._lock = threading.RLock()
        self._closed = False

        self._registry_key = options.pop("registry_key", _TRANSFER_ROOT_KEY)
        self._stock_key_option = options.pop("stock_key", None)
        stock_keys = options.pop("stock_keys", None) or {}
        self._stock_keys_option = dict(stock_keys)
        self._recover_on_open = options.pop("recover_on_open", True)
        self._auto_create_stock = options.pop("auto_create_stock", True)

        specs = self._normalize_specs(warehouses, more, options)
        if len(specs) != 2:
            raise TransferValidationError(
                "TransferManager manages exactly two warehouses; got %d "
                "specs: %r" % (len(specs), specs))

        self._whs = []
        for idx, (wid, spec, skey) in enumerate(specs):
            default_id = ("east", "west")[idx]
            wh = self._build_warehouse(
                idx, wid or default_id, spec,
                skey if skey is not None else self._stock_key_option)
            self._whs.append(wh)

        self._wh_by_id = {wh.id: wh for wh in self._whs}
        self._alias_map = {}
        for idx, wh in enumerate(self._whs):
            self._register_alias(wh, wh.id)
            self._register_alias(wh, str(idx))
            self._register_alias(wh, idx)
            if wh.path is not None:
                self._register_alias(wh, wh.path)
                try:
                    self._register_alias(wh, os.path.abspath(wh.path))
                except Exception:  # noqa: BLE001
                    pass
            for alias in _DEFAULT_WH_ALIASES.get(wh.id, ()):
                self._register_alias(wh, alias)

        # 便于按叙事习惯直接访问：.east/.west 始终对应构造顺序的两个仓。
        self.east = self._whs[0]
        self.west = self._whs[1]
        self.east_storage = self._whs[0].storage
        self.west_storage = self._whs[1].storage
        self.east_db = self._whs[0].db
        self.west_db = self._whs[1].db
        self.storages = {wh.id: wh.storage for wh in self._whs}
        self.paths = {wh.id: wh.path for wh in self._whs}

        # order_key -> TransferResult 的本进程已确认缓存（重开后由记录重建）。
        self._results = {}

        for wh in self._whs:
            self._ensure_stock(wh)
            self._bootstrap_registry(wh)

        self.recovery_actions = []
        if self._recover_on_open:
            self.recovery_actions = self.recover()

    # -- 构造参数归一化 ----------------------------------------------------

    def _normalize_specs(self, warehouses, more, options):
        east_kw = self._take_kw(options, self._EAST_KW)
        west_kw = self._take_kw(options, self._WEST_KW)
        paths = options.pop("paths", None)
        # 剩余未知选项忽略（前向兼容）。
        options.clear()

        out = []
        if warehouses is not None:
            if isinstance(warehouses, dict):
                for wid, spec in warehouses.items():
                    wid = wid if isinstance(wid, str) else str(wid)
                    out.append((wid, spec, self._stock_keys_option.get(wid)))
            elif isinstance(warehouses, (list, tuple)):
                for el in warehouses:
                    if (isinstance(el, (tuple, list)) and len(el) == 2
                            and isinstance(el[0], str)
                            and not self._is_storage_like(el[1])):
                        out.append((el[0], el[1],
                                    self._stock_keys_option.get(el[0])))
                    else:
                        out.append((None, el, None))
            else:
                out.append((None, warehouses, None))
                for el in more:
                    out.append((None, el, None))
        else:
            if paths is not None:
                if isinstance(paths, dict):
                    for wid, spec in paths.items():
                        wid = wid if isinstance(wid, str) else str(wid)
                        out.append((wid, spec,
                                    self._stock_keys_option.get(wid)))
                elif isinstance(paths, (list, tuple)):
                    for el in paths[:2]:
                        out.append((None, el, None))
            if east_kw is not None:
                out.append(("east", east_kw,
                           self._stock_keys_option.get("east")))
            if west_kw is not None:
                out.append(("west", west_kw,
                            self._stock_keys_option.get("west")))
            for el in more:
                out.append((None, el, None))
        return out

    @staticmethod
    def _take_kw(options, names):
        for name in names:
            if name in options and options[name] is not None:
                return options.pop(name)
        return None

    @staticmethod
    def _is_storage_like(spec):
        return isinstance(spec, (FileStorage, Warehouse, ArchiveManager))

    def _build_warehouse(self, idx, wid, spec, stock_key):
        if isinstance(spec, Warehouse):
            return Warehouse(
                wid or spec.id, spec.path, spec.storage, spec.db,
                owns_db=False, owns_storage=False,
                stock_key=stock_key if stock_key is not None
                else spec.stock_key, external=spec.external or spec)
        if isinstance(spec, ArchiveManager):
            return Warehouse(
                wid, getattr(spec, "path", None), spec.storage, spec.db,
                owns_db=False, owns_storage=False, stock_key=stock_key,
                external=spec)
        if isinstance(spec, FileStorage):
            from ZODB import DB
            db = DB(spec)
            return Warehouse(wid, getattr(spec, "_file_name", None), spec, db,
                              owns_db=True, owns_storage=True,
                              stock_key=stock_key)
        if isinstance(spec, (str, bytes, os.PathLike)):
            path = os.fspath(spec)
            if isinstance(path, bytes):
                path = os.fsdecode(path)
            fs = FileStorage(path, create=False, read_only=False,
                             pack_keep_old=False)
            from ZODB import DB
            db = DB(fs)
            return Warehouse(wid, path, fs, db, owns_db=True,
                              owns_storage=True, stock_key=stock_key)
        raise TransferValidationError(
            "unsupported warehouse specification for #%d (%r): %r"
            % (idx, wid, spec))

    def _register_alias(self, wh, alias):
        if alias is None:
            return
        if isinstance(alias, int) and not isinstance(alias, bool):
            key = alias
        else:
            key = str(alias)
        existing = self._alias_map.get(key)
        if existing is None:
            self._alias_map[key] = wh.id

    # -- 仓别解析 ---------------------------------------------------------

    def _resolve_warehouse(self, spec):
        """把任意仓别指定（id/别名/序号/路径/存储/管理器/句柄）解析为
        :class:`Warehouse`；无法识别抛 :class:`UnknownWarehouseError`。"""
        if isinstance(spec, Warehouse):
            if spec in self._whs:
                return spec
            found = self._wh_by_id.get(spec.id)
            if found is not None and found.storage is spec.storage:
                return found
        if isinstance(spec, ArchiveManager):
            for wh in self._whs:
                if wh.external is spec or wh.storage is spec.storage:
                    return wh
        if isinstance(spec, FileStorage):
            for wh in self._whs:
                if wh.storage is spec:
                    return wh
        if isinstance(spec, int) and not isinstance(spec, bool):
            if 0 <= spec < len(self._whs):
                return self._whs[spec]
        if isinstance(spec, str):
            wid = self._alias_map.get(spec)
            if wid is not None and wid in self._wh_by_id:
                return self._wh_by_id[wid]
            if spec in self._wh_by_id:
                return self._wh_by_id[spec]
            try:
                abs_spec = os.path.abspath(spec)
            except Exception:  # noqa: BLE001
                abs_spec = None
            for wh in self._whs:
                if wh.path is not None:
                    if spec == wh.path or (abs_spec is not None
                                           and abs_spec == os.path.abspath(
                                               wh.path)):
                        return wh
        raise UnknownWarehouseError(
            "unknown warehouse %r; managed warehouses: %s"
            % (spec, [(wh.id, wh.path) for wh in self._whs]))

    # -- 库存映射定位与读取 -----------------------------------------------

    def _discover_stock_key(self, root):
        """在根映射下发现库存 PersistentMapping 的键；找不到返回 None。"""
        for cand in _STOCK_KEY_CANDIDATES:
            try:
                obj = root[cand]
            except Exception:  # noqa: BLE001
                continue
            if isinstance(obj, PersistentMapping):
                return cand
        best_key = None
        best_score = -1
        try:
            root_items = list(root.items())
        except Exception:  # noqa: BLE001
            return None
        for key, obj in root_items:
            if key == self._registry_key or not isinstance(
                    obj, PersistentMapping):
                continue
            try:
                items = list(obj.data.items())
            except Exception:  # noqa: BLE001
                continue
            if not items:
                score = 0  # 空映射：弱候选
            else:
                nonneg = sum(
                    1 for _k, v in items
                    if isinstance(v, int) and not isinstance(v, bool)
                    and v >= 0)
                ints = sum(
                    1 for _k, v in items
                    if isinstance(v, int) and not isinstance(v, bool))
                if nonneg == len(items):
                    score = 1000 + len(items)
                else:
                    score = nonneg * 2 + ints
            if score > best_score:
                best_score = score
                best_key = key
        return best_key if best_score >= 0 else None

    def _stock_mapping_from_root(self, root, wh, create=False):
        key = wh.stock_key
        mapping = None
        if key is not None:
            try:
                obj = root[key]
            except Exception:  # noqa: BLE001
                obj = None
            if isinstance(obj, PersistentMapping):
                mapping = obj
            else:
                key = None
        if mapping is None:
            found = self._discover_stock_key(root)
            if found is not None:
                key = found
                mapping = root[key]
                wh.stock_key = key
        if mapping is None and create:
            key = wh.stock_key or self._stock_key_option or "stock"
            if key not in root:
                mapping = PersistentMapping()
                root[key] = mapping
                wh.stock_key = key
            else:
                mapping = root[key]
                wh.stock_key = key
        if mapping is None:
            raise TransferError(
                "warehouse %r root has no inventory PersistentMapping"
                % wh.id)
        if not isinstance(mapping, PersistentMapping):
            raise TransferError(
                "warehouse %r root key %r is %s, not PersistentMapping"
                % (wh.id, key, type(mapping).__name__))
        return key, mapping

    def _ensure_stock(self, wh):
        """确保仓库根下存在可定位的库存映射（幂等；已有库存不改动）。"""
        conn = wh.db.open()
        try:
            root = conn.root()
            key = wh.stock_key
            if key is not None:
                try:
                    obj = root[key]
                except Exception:  # noqa: BLE001
                    obj = None
                if isinstance(obj, PersistentMapping):
                    transaction.abort()
                    return
            found = self._discover_stock_key(root)
            if found is not None:
                wh.stock_key = found
                transaction.abort()
                return
            if not self._auto_create_stock:
                transaction.abort()
                return
            key = wh.stock_key or self._stock_key_option or "stock"
            if key not in root:
                root[key] = PersistentMapping()
                wh.stock_key = key
                transaction.commit()
            else:
                wh.stock_key = key
                transaction.abort()
        except BaseException:
            transaction.abort()
            raise
        finally:
            conn.close()

    def _read_stock(self, wh):
        """返回 ``(stock_key, {sku: qty})`` 的当前已提交快照（普通 dict）。"""
        conn = wh.db.open()
        try:
            root = conn.root()
            _key, mapping = self._stock_mapping_from_root(root, wh,
                                                           create=False)
            data = dict(mapping.data)
            return _key, data
        except BaseException:
            transaction.abort()
            raise
        finally:
            transaction.abort()
            conn.close()

    # -- 调拨注册表引导 ---------------------------------------------------

    def _bootstrap_registry(self, wh):
        conn = wh.db.open()
        try:
            root = conn.root()
            if root.get(self._registry_key) is None:
                reg = PersistentMapping()
                reg["orders"] = PersistentMapping()
                root[self._registry_key] = reg
                transaction.commit()
            else:
                transaction.abort()
        except BaseException:
            transaction.abort()
            raise
        finally:
            conn.close()

    def _load_infos(self, order_key):
        """读取单号在两个仓的记录，返回 ``{wh_id: _OrderInfo}``（纯值）。"""
        infos = {}
        for wh in self._whs:
            conn = wh.db.open()
            try:
                reg = conn.root().get(self._registry_key)
                if reg is None:
                    continue
                rec = reg["orders"].get(order_key)
                if rec is None:
                    continue
                infos[wh.id] = _OrderInfo(
                    order_key=rec.order_key, order_id=rec.order_id,
                    src_id=rec.src_id, dst_id=rec.dst_id, sku=rec.sku,
                    qty=rec.qty, role=rec.role, state=rec.state,
                    src_after=rec.src_after, dst_after=rec.dst_after,
                    src_tid=bytes(rec.src_tid or b""),
                    dst_tid=bytes(rec.dst_tid or b""))
            except BaseException:
                transaction.abort()
                raise
            finally:
                transaction.abort()
                conn.close()
        return infos

    # -- 崩溃恢复 ---------------------------------------------------------

    def recover(self):
        """重开/启动时调和所有在途调拨，返回每个单号的恢复动作列表。

        规则（全部幂等）：

        - 两侧记录都在：把发货侧补记为 committed、回填结果；
        - 只有发货侧 prepared（A 已提交、B 未完成）：前向补做收货加货
          与发货终态补记，使两边都生效；
        - 只有收货侧记录（防御性）：补做发货扣减并补齐两侧终态；
        - 任何一侧的半笔/尾部事务已被 FileStorage 打开恢复整体丢弃时，
          该侧没有记录，按“两边都未生效”留给同单号重试正常办理。
        """
        with self._lock:
            return self._recover_locked()

    def _recover_locked(self):
        keys = set()
        for wh in self._whs:
            conn = wh.db.open()
            try:
                reg = conn.root().get(self._registry_key)
                if reg is not None:
                    for key in list(reg["orders"].keys()):
                        keys.add(key)
            except BaseException:
                transaction.abort()
                raise
            finally:
                transaction.abort()
                conn.close()

        actions = []
        for key in sorted(keys, key=lambda k: str(k)):
            infos = self._load_infos(key)
            action = self._reconcile_order(key, infos)
            if action:
                actions.append((key, action))
                result = self._result_from_infos(
                    self._peek_order_id(infos), infos)
                if result is not None:
                    self._results[key] = result
        self.recovery_actions = actions
        return actions

    @staticmethod
    def _peek_order_id(infos):
        for info in infos.values():
            return info.order_id
        return None

    def _reconcile_order(self, key, infos):
        src_info = None
        dst_info = None
        for info in infos.values():
            if info.role == "src":
                src_info = info
            elif info.role == "dst":
                dst_info = info
        # 兜底：按记录里的仓 id 匹配角色。
        if src_info is None:
            for info in infos.values():
                wh = self._wh_by_id.get(info.src_id)
                if wh is not None and info.src_id == wh.id:
                    src_info = info
                    break
        if dst_info is None:
            for info in infos.values():
                if info.role != "src":
                    dst_info = info
                    break

        if src_info is not None and dst_info is not None:
            self._finalize_if_needed(key, src_info, dst_info)
            return "both_committed"

        if src_info is not None and dst_info is None:
            self._forward_complete(key, src_info)
            return "forward_completed"

        if dst_info is not None and src_info is None:
            self._backfill_source(key, dst_info)
            return "source_backfilled"

        return None

    def _resolve_info_wh(self, info, role):
        wid = info.src_id if role == "src" else info.dst_id
        wh = self._wh_by_id.get(wid)
        if wh is None:
            wh = self._resolve_warehouse(wid)
        return wh

    def _finalize_if_needed(self, key, src_info, dst_info):
        src_wh = self._resolve_info_wh(src_info, "src")
        dst_wh = self._resolve_info_wh(dst_info, "dst")
        dst_after = dst_info.dst_after
        if dst_after is None:
            _k, stock = self._read_stock(dst_wh)
            dst_after = stock.get(dst_info.sku, 0)
        # 收货侧记录理论上总是 committed；若状态滞后则补齐。
        self._update_record(dst_wh, key, state="committed",
                             src_after=src_info.src_after,
                             dst_after=dst_after,
                             src_tid=src_info.src_tid,
                             dst_tid=dst_info.dst_tid)
        self._update_record(src_wh, key, state="committed",
                            dst_after=dst_after,
                            dst_tid=dst_info.dst_tid)

    def _forward_complete(self, key, src_info):
        """A 已持久化（发货扣减+src 记录），补做 B 与 C。"""
        dst_wh = self._resolve_info_wh(src_info, "dst")
        src_wh = self._resolve_info_wh(src_info, "src")
        _k, dst_stock = self._read_stock(dst_wh)
        dst_current = dst_stock.get(src_info.sku, 0)
        dst_after = int(dst_current) + int(src_info.qty)
        _src_after, dst_tid = self._commit_phase_b(
            dst_wh, key, src_info.order_id, src_info.src_id,
            src_info.dst_id, src_info.sku, src_info.qty,
            src_info.src_after, src_info.src_tid, dst_after_override=dst_after)
        self._update_record(src_wh, key, state="committed",
                            dst_after=dst_after, dst_tid=dst_tid)

    def _backfill_source(self, key, dst_info):
        """只有收货侧记录时（防御路径）补做发货扣减并收尾。"""
        src_wh = self._resolve_info_wh(dst_info, "src")
        dst_wh = self._resolve_info_wh(dst_info, "dst")
        src_after, src_tid = self._commit_phase_a(
            src_wh, key, dst_info.order_id, dst_info.src_id,
            dst_info.dst_id, dst_info.sku, dst_info.qty)
        dst_after = dst_info.dst_after
        if dst_after is None:
            _k, stock = self._read_stock(dst_wh)
            dst_after = stock.get(dst_info.sku, 0)
        self._update_record(dst_wh, key, state="committed",
                            src_after=src_after, dst_after=dst_after,
                            src_tid=src_tid)
        self._update_record(src_wh, key, state="committed",
                            src_after=src_after, dst_after=dst_after,
                            src_tid=src_tid, dst_tid=dst_info.dst_tid)

    def _update_record(self, wh, key, **changes):
        """在一个普通事务里更新本仓调拨记录的若干字段（幂等）。"""
        conn = wh.db.open()
        try:
            reg = conn.root().get(self._registry_key)
            rec = reg["orders"].get(key) if reg is not None else None
            if rec is None:
                raise TransferRecoveryError(
                    "transfer record %r missing in warehouse %r during "
                    "recovery" % (key, wh.id))
            changed = False
            for field, value in changes.items():
                if value is None and field in ("src_after", "dst_after",
                                               "src_tid", "dst_tid"):
                    continue
                if getattr(rec, field, None) != value:
                    setattr(rec, field, value)
                    changed = True
            if changed:
                transaction.commit()
            else:
                transaction.abort()
            return changed
        except BaseException:
            transaction.abort()
            raise
        finally:
            conn.close()

    # -- 三个提交点 -------------------------------------------------------

    def _commit_phase_a(self, src_wh, key, order_id, src_id, dst_id, sku,
                        qty, available=None):
        """A：发货仓扣减库存 + 写 src/prepared 记录（同一事务）。"""
        conn = src_wh.db.open()
        try:
            root = conn.root()
            _key, stock = self._stock_mapping_from_root(
                root, src_wh, create=True)
            current = stock.get(sku, 0)
            if not isinstance(current, int) or isinstance(current, bool):
                raise TransferError(
                    "source balance for sku %r in %r is not a non-negative "
                    "integer: %r" % (sku, src_wh.id, current))
            if current < qty:
                raise InsufficientStockError(src_wh.id, sku, qty, current)
            src_after = current - qty
            stock[sku] = src_after
            reg = root[self._registry_key]
            reg["orders"][key] = _TransferRecord(
                key, order_id, src_id, dst_id, sku, qty, "src",
                "prepared", src_after=src_after)
            transaction.commit()
            src_tid = src_wh.storage.lastTransaction()
            return src_after, src_tid
        except BaseException:
            transaction.abort()
            raise
        finally:
            conn.close()

    def _commit_phase_b(self, dst_wh, key, order_id, src_id, dst_id, sku,
                        qty, src_after, src_tid, dst_after_override=None):
        """B：收货仓加货 + 写 dst/committed 记录（含两侧结果，同一事务）。"""
        conn = dst_wh.db.open()
        try:
            root = conn.root()
            _key, stock = self._stock_mapping_from_root(
                root, dst_wh, create=True)
            current = stock.get(sku, 0)
            if not isinstance(current, int) or isinstance(current, bool):
                raise TransferError(
                    "destination balance for sku %r in %r is not a "
                    "non-negative integer: %r"
                    % (sku, dst_wh.id, current))
            if dst_after_override is not None:
                dst_after = int(dst_after_override)
            else:
                dst_after = current + qty
            stock[sku] = dst_after
            reg = root[self._registry_key]
            reg["orders"][key] = _TransferRecord(
                key, order_id, src_id, dst_id, sku, qty, "dst",
                "committed", src_after=src_after, dst_after=dst_after,
                src_tid=src_tid or b"")
            transaction.commit()
            dst_tid = dst_wh.storage.lastTransaction()
            return dst_after, dst_tid
        except BaseException:
            transaction.abort()
            raise
        finally:
            conn.close()

    def _finalize_source(self, src_wh, key, dst_after, dst_tid):
        """C：发货侧记录补记 committed 与收货侧余额（只改元数据）。"""
        return self._update_record(
            src_wh, key, state="committed", dst_after=dst_after,
            dst_tid=dst_tid or b"")

    # -- 结果回放 ---------------------------------------------------------

    def _result_from_infos(self, order_id, infos):
        if not infos:
            return None
        src_info = None
        dst_info = None
        for info in infos.values():
            if info.role == "src":
                src_info = info
            elif info.role == "dst":
                dst_info = info
        if src_info is None or dst_info is None:
            # 恢复后理论上两侧齐全；否则无法给出完整的“两个余额”。
            return None
        src_bal = src_info.src_after
        dst_bal = dst_info.dst_after
        if src_bal is None:
            src_bal = dst_info.src_after
        if dst_bal is None:
            dst_bal = src_info.dst_after
        if src_bal is None or dst_bal is None:
            raise TransferRecoveryError(
                "order %r records lack completed balances" % order_id)
        return TransferResult(
            order_id if order_id is not None else src_info.order_id,
            src_bal, dst_bal, source=src_info.src_id,
            destination=dst_info.dst_id, sku=src_info.sku,
            quantity=src_info.qty, src_tid=src_info.src_tid,
            dst_tid=dst_info.dst_tid)

    # -- 对外主接口：调拨 -------------------------------------------------

    def transfer(self, *args, **kwargs):
        """执行一笔跨仓调拨（幂等、原子拒绝、崩溃可恢复）。

        参数可按规范位置给出 ``(单号, 发货仓, 收货仓, 货号, 正整数数量)``，
        也可传 :class:`TransferRequest` / dict / 五元组，或使用关键字别名。

        成功返回 :class:`TransferResult`（三元组
        ``(单号, 发货仓完成后余额, 收货仓完成后余额)``）。同一单号且参数
        相同的重复请求返回第一次的结果；同一已完成单号参数不同抛
        :class:`OrderConflictError`；余额不足抛
        :class:`InsufficientStockError` 且库存不变、请求可重试。
        """
        req = TransferRequest.coerce(args, kwargs)
        self._validate_request(req)
        src_wh = self._resolve_warehouse(req.source)
        dst_wh = self._resolve_warehouse(req.destination)
        if src_wh is dst_wh or src_wh.id == dst_wh.id:
            raise InvalidTransferError(
                "source and destination must be different warehouses, "
                "got %r" % (req.source,))
        qty = _validate_positive_qty(req.quantity)
        key = _order_key_of(req.order_id)

        with self._lock:
            if self._closed:
                raise TransferError("TransferManager is closed")
            # 每次调用先调和崩溃残留（正常情况下是只读扫描，无提交）。
            self._recover_locked()
            infos = self._load_infos(key)
            if infos:
                return self._replay_existing(key, req, src_wh, dst_wh,
                                             qty, infos)
            return self._execute_new(key, req, src_wh, dst_wh, qty)

    @staticmethod
    def _validate_request(req):
        if req.order_id is None or (
                isinstance(req.order_id, str) and not req.order_id):
            raise TransferValidationError("order id must be a non-empty "
                                          "string or number")
        if req.source is None:
            raise TransferValidationError("source warehouse is required")
        if req.destination is None:
            raise TransferValidationError("destination warehouse is "
                                          "required")
        if req.sku is None:
            raise TransferValidationError("sku (product code) is required")
        if req.quantity is None:
            raise TransferValidationError("quantity is required")

    def _replay_existing(self, key, req, src_wh, dst_wh, qty, infos):
        requested_sig = (src_wh.id, dst_wh.id, req.sku, qty)
        stored_sigs = []
        for info in infos.values():
            sig = (info.src_id, info.dst_id, info.sku, info.qty)
            stored_sigs.append(sig)
            if sig != requested_sig:
                raise OrderConflictError(
                    req.order_id, stored_sigs, requested_sig)
        result = self._result_from_infos(req.order_id, infos)
        if result is None:
            # 记录存在但尚未终态：再调和一次后重放。
            self._reconcile_order(key, infos)
            infos = self._load_infos(key)
            result = self._result_from_infos(req.order_id, infos)
        if result is None:
            raise TransferRecoveryError(
                "order %r exists but cannot be replayed" % req.order_id)
        self._results[key] = result
        return result

    def _execute_new(self, key, req, src_wh, dst_wh, qty):
        _src_key, src_stock = self._read_stock(src_wh)
        _dst_key, dst_stock = self._read_stock(dst_wh)

        if req.sku not in src_stock:
            raise UnknownSkuError(src_wh.id, req.sku, "source")
        if req.sku not in dst_stock:
            raise UnknownSkuError(dst_wh.id, req.sku, "destination")

        available = src_stock[req.sku]
        if not isinstance(available, int) or isinstance(available, bool) \
                or available < 0:
            raise TransferError(
                "source balance for sku %r in warehouse %r is not a "
                "non-negative integer: %r"
                % (req.sku, src_wh.id, available))
        if available < qty:
            raise InsufficientStockError(src_wh.id, req.sku, qty, available)

        # A：发货侧扣减 + prepared 记录。
        src_after, src_tid = self._commit_phase_a(
            src_wh, key, req.order_id, src_wh.id, dst_wh.id,
            req.sku, qty)
        # B：收货侧加货 + committed 记录（携带两侧完成余额）。
        dst_after, dst_tid = self._commit_phase_b(
            dst_wh, key, req.order_id, src_wh.id, dst_wh.id,
            req.sku, qty, src_after, src_tid)
        # C：发货侧终态补记。
        try:
            self._finalize_source(src_wh, key, dst_after, dst_tid)
        except Exception:  # noqa: BLE001
            # B 已 durable，调拨实质完成；C 失败可由恢复/重试补记。
            logger.exception("phase C finalize failed for order %r", key)

        result = TransferResult(
            req.order_id, src_after, dst_after,
            source=src_wh.id, destination=dst_wh.id, sku=req.sku,
            quantity=qty, src_tid=src_tid, dst_tid=dst_tid)
        self._results[key] = result
        return result

    # -- 查询 -------------------------------------------------------------

    def get_transfer(self, order_id):
        """返回已完成单号的 :class:`TransferResult`；不存在返回 ``None``。

        会先做一次幂等恢复，因此崩溃重开后立即查询也能拿到第一次结果。
        """
        key = _order_key_of(order_id)
        with self._lock:
            self._recover_locked()
            infos = self._load_infos(key)
            if not infos:
                return self._results.get(key)
            return self._result_from_infos(order_id, infos)

    def list_transfer_orders(self):
        """返回两个仓注册表中出现过的全部单号（原始值，去重，快照顺序）。"""
        seen = []
        seen_keys = set()
        for wh in self._whs:
            conn = wh.db.open()
            try:
                reg = conn.root().get(self._registry_key)
                if reg is None:
                    continue
                for rec in reg["orders"].values():
                    k = rec.order_key
                    if k not in seen_keys:
                        seen_keys.add(k)
                        seen.append(rec.order_id)
            except BaseException:
                transaction.abort()
                raise
            finally:
                transaction.abort()
                conn.close()
        return seen

    def list_transfers(self):
        """返回全部已知调拨的 :class:`TransferResult` 列表。"""
        results = []
        for order_id in self.list_transfer_orders():
            res = self.get_transfer(order_id)
            if res is not None:
                results.append(res)
        return results

    # -- 双仓读取 ---------------------------------------------------------

    def snapshot(self, *warehouse_specs):
        """打开一个一致的双仓库存快照（:class:`DualInventorySnapshot`）。

        不带参数时覆盖管理器管理的全部两个仓；也可只传部分仓别。快照在
        打开瞬间于串行锁内读取两仓当前已提交库存并冻结，见模块节说明。
        """
        with self._lock:
            if warehouse_specs:
                whs = [self._resolve_warehouse(s) for s in warehouse_specs]
            else:
                whs = list(self._whs)
            data = {}
            tids = {}
            for wh in whs:
                _key, stock = self._read_stock(wh)
                data[wh.id] = stock
                tids[wh.id] = wh.storage.lastTransaction()
        return DualInventorySnapshot(self, whs, data, tids)

    def read_balances(self):
        """一次性返回一致的 ``{仓库id: {货号: 余额}}`` 快照 dict。"""
        snap = self.snapshot()
        try:
            return snap.as_dict()
        finally:
            snap.close()

    def balance(self, warehouse, sku, default=None):
        """读取某仓某货号的一致快照余额（每次调用取一个新快照）。"""
        snap = self.snapshot(warehouse)
        try:
            return snap.balance(warehouse, sku, default)
        finally:
            snap.close()

    def get_balance(self, warehouse, sku, default=None):
        return self.balance(warehouse, sku, default)

    def seed_stock(self, warehouse, values, key=None):
        """设置/补充某仓初始库存（仅用于建账/测试；正常库存变动请走
        :meth:`transfer`）。``values`` 为 ``{货号: 非负整数}``。

        已存在的货号会被覆盖为给定值；返回该仓写入后的完整库存 dict。
        """
        wh = self._resolve_warehouse(warehouse)
        conn = wh.db.open()
        try:
            root = conn.root()
            if key is not None:
                wh.stock_key = key
            _k, mapping = self._stock_mapping_from_root(
                root, wh, create=True)
            for sku, qty in dict(values).items():
                if isinstance(qty, bool) or not isinstance(qty, int) \
                        or qty < 0:
                    raise TransferValidationError(
                        "stock quantity for %r must be a non-negative "
                        "integer, got %r" % (sku, qty))
                mapping[sku] = qty
            transaction.commit()
            data = dict(mapping.data)
            return data
        except BaseException:
            transaction.abort()
            raise
        finally:
            conn.close()

    def init_stock(self, warehouse, values, key=None):
        return self.seed_stock(warehouse, values, key=key)

    # -- pack -------------------------------------------------------------

    def pack(self, warehouse=None, t=None):
        """pack 一个仓（传仓别）或依次 pack 两个仓（省略参数）。

        与调拨、双仓读并发交错安全；调拨记录与库存映射均为根可达当前
        对象，不会被 GC 回收。
        """
        if warehouse is None:
            return {wh.id: wh.pack(t) for wh in self._whs}
        wh = self._resolve_warehouse(warehouse)
        return wh.pack(t)

    def pack_east(self, t=None):
        return self.east.pack(t)

    def pack_west(self, t=None):
        return self.west.pack(t)

    # -- 连接/关闭 --------------------------------------------------------

    def open_connection(self, warehouse=None):
        """取某仓的普通读写连接。

        省略仓别时返回一个 ``_DualConnectionHint`` 不适用——双仓请分别用
        ``mgr.east.open_connection()`` / ``mgr.west.open_connection()`` 或
        传仓别参数。
        """
        if warehouse is None:
            raise TransferValidationError(
                "open_connection requires a warehouse id/path; use "
                "mgr.east.open_connection() or mgr.open_connection('east')")
        return self._resolve_warehouse(warehouse).open_connection()

    def close(self):
        """关闭两个仓的 DB/FileStorage（幂等）。"""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            for wh in self._whs:
                wh.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False


# 读取接口的大量别名，覆盖不同调用习惯。
TransferManager.dual_read = TransferManager.snapshot
TransferManager.open_dual_read = TransferManager.snapshot
TransferManager.open_snapshot = TransferManager.snapshot
TransferManager.consistent_snapshot = TransferManager.snapshot
TransferManager.read_snapshot = TransferManager.snapshot
TransferManager.inventory_snapshot = TransferManager.snapshot
TransferManager.snapshot_inventory = TransferManager.snapshot
TransferManager.get_snapshot = TransferManager.snapshot
TransferManager.dual_snapshot = TransferManager.snapshot
TransferManager.consistent_read = TransferManager.snapshot
TransferManager.open_read_transaction = TransferManager.snapshot
TransferManager.read_transaction = TransferManager.snapshot
TransferManager.begin_read = TransferManager.snapshot
TransferManager.view_inventory = TransferManager.snapshot
TransferManager.inventory_view = TransferManager.snapshot
TransferManager.dual_read_transaction = TransferManager.snapshot

TransferManager.balances = TransferManager.read_balances
TransferManager.get_balances = TransferManager.read_balances
TransferManager.current_balances = TransferManager.read_balances
TransferManager.dual_balances = TransferManager.read_balances
TransferManager.inventory = TransferManager.read_balances
TransferManager.read_inventory = TransferManager.read_balances
TransferManager.get_inventory = TransferManager.read_balances
TransferManager.stock_snapshot = TransferManager.read_balances
TransferManager.get_stock = TransferManager.read_balances

TransferManager.transfer_order = TransferManager.transfer
TransferManager.do_transfer = TransferManager.transfer
TransferManager.create_transfer = TransferManager.transfer
TransferManager.submit_transfer = TransferManager.transfer
TransferManager.execute_transfer = TransferManager.transfer
TransferManager.move_stock = TransferManager.transfer
TransferManager.transfer_stock = TransferManager.transfer
TransferManager.move_inventory = TransferManager.transfer
TransferManager.allocate = TransferManager.transfer
TransferManager.ship = TransferManager.transfer
TransferManager.dispatch = TransferManager.transfer
TransferManager.cross_transfer = TransferManager.transfer
TransferManager.cross_warehouse_transfer = TransferManager.transfer
TransferManager.make_transfer = TransferManager.transfer
TransferManager.request_transfer = TransferManager.transfer

# 中文方法名别名。
setattr(TransferManager, "调拨", TransferManager.transfer)
setattr(TransferManager, "跨仓调拨", TransferManager.transfer)
setattr(TransferManager, "双仓读取", TransferManager.snapshot)
setattr(TransferManager, "读取库存", TransferManager.read_balances)

# 管理器类的常见别名。
WarehouseTransferManager = TransferManager
CrossWarehouseManager = TransferManager
DualWarehouseManager = TransferManager
DualInventoryManager = TransferManager
InventoryTransferManager = TransferManager
StockTransferManager = TransferManager
TransferService = TransferManager
WarehouseManager = TransferManager
DualTransferManager = TransferManager
CrossWarehouseTransferManager = TransferManager
InventoryManager = TransferManager
StockManager = TransferManager


def transfer_between(east_spec, west_spec, order_id, source, destination,
                     sku, quantity, **options):
    """一次性构造双仓管理器并执行一笔调拨的便捷函数。

    适合脚本/探针风格调用；需要重复调拨、快照或崩溃恢复时请直接使用
    :class:`TransferManager` 实例。
    """
    mgr = TransferManager(east_spec, west_spec, **options)
    try:
        return mgr.transfer(order_id, source, destination, sku, quantity)
    finally:
        mgr.close()


def open_dual_snapshot(east_spec, west_spec, **options):
    """一次性打开双仓快照的便捷函数（返回快照对象，用毕 close）。"""
    mgr = TransferManager(east_spec, west_spec, **options)
    snap = mgr.snapshot()
    snap._manager_owner = mgr  # 随快照关闭时一并关闭管理器
    _orig_close = snap.close

    def _close_and_close_mgr():
        _orig_close()
        mgr.close()

    snap.close = _close_and_close_mgr
    return snap


cross_warehouse_transfer = transfer_between

OrderSubscriptionManager = ArchiveManager
