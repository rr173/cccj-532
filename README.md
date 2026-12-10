# archival —— FileStorage 留档（归档快照）接口

在运行中的 ZODB FileStorage 数据库里，对根映射下的指定入口做**留档**，
之后按名称打开**只读视图**回看，并可在该留档的所有读事务关闭后删除它。
留档内容在主库后续的普通提交与 `pack` 交错下保持完整、pack 后仍可读，
同时把磁盘开销控制在预算内。

## 适用范围

本地 Linux、单进程持有的 FileStorage、允许多线程访问；单库普通持久对象。
不涉及 Blob、弱引用、跨库引用。

## 安装

依赖 ZODB（本仓库在 `/workspace/venv` 中安装了 ZODB 6.4）：

```bash
/workspace/venv/bin/python -m pip install ZODB
```

## 接口

`archival.ArchiveManager`（构造参数：数据文件路径，或已打开的 FileStorage）：

| 方法 | 说明 |
| --- | --- |
| `create_archive(name, entry_name=None)` | 对根映射下入口 `entry_name`（默认同名）留档；返回实际留档的 8 字节事务号，内容对应创建期间一次完整提交点。同名抛 `ArchiveExistsError`，入口不存在抛 `EntryNotFoundError`。 |
| `open_archive(name)` | 打开只读视图，返回 `ArchiveView`（上下文管理器）。名称不存在/已删除抛 `ArchiveNotFoundError`。不同名称、同名多次打开各自独立、可并存。 |
| `delete_archive(name)` | 删除留档；有打开中的视图抛 `ArchiveInUseError`，名称不存在抛 `ArchiveNotFoundError`。 |
| `pack(t=None)` | 带留档保护的 pack：先物化影子，再执行底层 pack。 |
| `open_connection()` | 取主库普通读写连接（**所有主库访问都应走这里**，不要在同一存储上另开 `DB`）。 |
| `list_archives()` | 现存留档名称。 |
| `close()` / `with` | 关闭管理器持有的 DB 与存储。 |

`ArchiveView`：`view.root()` 返回留档入口对象（视图根即入口）；
`view.connection` 是底层 ZODB 连接。视图为只读，任何写操作抛
`ZODB.POSException.ReadOnlyError`。

异常层次：`ArchiveError` 为基类，下设 `ArchiveExistsError`、
`ArchiveNotFoundError`、`ArchiveInUseError`、`EntryNotFoundError`。

### 用法示例

```python
from archival import ArchiveManager
import transaction

mgr = ArchiveManager("/data/main.fs")

# 业务写入（连接都从 manager 取）
conn = mgr.open_connection()
conn.root()["catalog"] = build_catalog()
transaction.commit()
conn.close()

# 留档
tid = mgr.create_archive("2026-12-09", "catalog")

# 回看（即使主库之后 pack 过也完整可读）
with mgr.open_archive("2026-12-09") as view:
    catalog = view.root()          # 留档当时的目录
    ...

# 删除（须无打开中的视图）
mgr.delete_archive("2026-12-09")
mgr.pack()
mgr.close()
```

## 工作原理

FileStorage 的 pack 只保留 *当前可达* 的对象修订，会丢弃旧目录/被移走
子项的历史记录，因此单纯用历史事务号回看无法在 pack 后存活，而全量深拷贝
又会超出磁盘预算。本实现采用 **延迟影子记录 + 视图 OID 重定向**：

1. **创建**只在一个普通事务里记录 `名称 -> 入口 OID + 各可达对象修订号
   (pin 表)`。pin 表用 `ZODB.serialize.referencesf` 对入口做传递引用
   遍历得到，只含本库普通持久引用（弱引用/跨库引用天然不在引用流中）。
   pin 表以不可变的 `(oid, tid)` 列表存储，避免后续注册表提交把它推进到
   新修订而丢失原始修订号。

2. **pack 前的物化**：对每个 pin，若其当前记录已变化或已不可达，就把被
   pin 的修订字节复制成一条独立的“影子记录”（新 OID），并用 pickle 操作码
   级精确重写把其内部持久引用改指向对应影子 OID（仍存活的活对象映射到自身
   OID）。影子子图因此**完全自包含、无悬空引用**；影子由持久化 holder 以
   幽灵方式引用，成为 pack 视角下的当前可达对象。

3. **只读视图**是一个包装底层 FileStorage 的存储，`load` 按 pin 表/影子表
   重定向：影子 OID 直接读当前记录，未物化时读当前修订或 `loadSerial`
   历史修订。视图在 pack 前后打开都能读完，包括 pack 后才首次访问的子项。

4. **删除**在一个普通事务里移除名称/pin，按引用计数释放影子并从 holder
   摘除幽灵，使这些影子记录在下次 pack 时被 GC 真正回收——空间随之下降。

所有结构变更都是普通 ZODB 事务，天然具备 FileStorage 的崩溃原子性：
半笔事务在重开时被忽略，已确认的创建/删除/pack 效果保持。

## 测试

```bash
/workspace/venv/bin/python -I /workspace/tests/run_all.py
```

- `test_functional.py`：生命周期、同名/入口/名称错误、覆盖与删除后回看、
  pack 前后读取、多视图并存、多线程读写与 pack 交错、重开持久化。
- `test_edge.py`：深层间接引用、留档间引用图独立、多轮 pack、重开后状态。
- `test_crash.py`：物化/pack/创建/普通提交各阶段 SIGKILL，以及尾部半笔
  事务字节截断后的恢复。
- `test_space.py`：题目给定负载（64×256 KiB 固定对象 + 512 KiB 对象覆盖
  40 次，8 个留档点）。实测：
  - 阶段一合计 **≈20.53 MiB ≤ 24 MiB**，8 份留档全部可读；
  - 删到只剩最早留档并再次 pack 后 **≈17.01 MiB ≤ 19 MiB**，最早留档与
    主库当前目录各自可读。
