# -*- coding: utf-8 -*-
"""测试用普通持久对象类型。放在独立模块以便 pickle 解析类。"""
from persistent import Persistent
from persistent.mapping import PersistentMapping


class Blob(Persistent):
    """固定负载对象：内含一段不易压缩的随机字节。"""

    def __init__(self, data, tag=None):
        self.data = data
        self.tag = tag

    def __len__(self):
        return len(self.data)


class Big(Persistent):
    """被反复覆盖的大对象。"""

    def __init__(self, data, rev=0):
        self.data = data
        self.rev = rev


class Box(Persistent):
    """容器：持有若干子项，用来验证间接引用保留。

    items 使用 PersistentMapping，保证原地增删/替换能被持久化机制
    正确追踪（普通 dict 的原地修改不会把宿主标记为脏）。
    """

    def __init__(self):
        self.items = PersistentMapping()
        self.big = None
        self.meta = ""
