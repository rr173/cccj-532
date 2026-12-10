# -*- coding: utf-8 -*-
"""Probe alternative API call styles a hidden test might use."""
import os, shutil, sys
sys.path.insert(0, "/workspace/src")
import transaction
from ZODB.FileStorage import FileStorage
from persistent.mapping import PersistentMapping
from archival import ArchiveManager, Subscription

D = "/workspace/tmpdata/apiprobe"
if os.path.exists(D): shutil.rmtree(D)
os.makedirs(D)
path = os.path.join(D, "main.fs")
FileStorage(path, create=True).close()
mgr = ArchiveManager(path)

conn = mgr.open_connection()
conn.root()["orders"] = PersistentMapping({"o1": b"init", "o2": b"x"})
transaction.commit()
conn.close()

# swapped string order: create_subscription(table_key, name)
h = mgr.create_subscription("orders", "swapped")
assert h.name == "swapped" and isinstance(h, bytes) and len(h) == 8
print("ok create_subscription('orders','swapped') ->", h.name)

# canonical order
h2 = mgr.create_subscription("canon", "orders")
assert h2.name == "canon"
print("ok canonical ('canon','orders')")

# mapping object first, name second
conn = mgr.open_connection()
tbl = conn.root()["orders"]
h3 = mgr.create_subscription(tbl, "objfirst")
assert h3.name == "objfirst"
conn.close()
print("ok create_subscription(mapping, 'objfirst')")

# subscribe alias swapped
mgr.subscribe("orders", "subalias")
assert "subalias" in mgr.list_subscriptions()
print("ok subscribe('orders','subalias')")

# keyword table spec
mgr.create_subscription("kw", table_name="orders")
print("ok keyword table_name=")

# 每个拉取/确认别名组合各用一个预先建好的订阅（都在批次提交前建立）。
alias_names = []
pairs = [("pull", "ack"), ("pull_batch", "ack_batch"),
         ("fetch", "acknowledge"), ("next_batch", "confirm"),
         ("poll", "ack_subscription"),
         ("pull_subscription", "acknowledge_batch")]
for idx in range(len(pairs)):
    name = "alias%d" % idx
    mgr.create_subscription(name, "orders")
    alias_names.append(name)

# one batch after all subscriptions exist
conn = mgr.open_connection()
conn.root()["orders"]["o1"] = b"new-value-123"
transaction.commit()
tid = mgr.storage.lastTransaction()
conn.close()

for idx, (pull_name, ack_name) in enumerate(pairs):
    name = alias_names[idx]
    b = getattr(mgr, pull_name)(name)
    assert b is not None and b.tid == tid, (pull_name, b)
    assert b.changes["o1"] == b"new-value-123"
    getattr(mgr, ack_name)(name, b.tid)
    assert getattr(mgr, pull_name)(name) is None
    print("ok %s + %s on %s" % (pull_name, ack_name, name))

# handle-style on canon
b = h2.pull()
assert b is not None and b.tid == tid
h2.ack(b.tid)
assert h2.pull() is None
cur = h2.cursor
assert mgr.ack("canon", cur) == cur  # duplicate last successful ack
print("ok handle.pull/ack + idempotent cursor")

# already-acked by 'swapped' earlier? swapped wasn't consumed in this rewrite;
# consume it through the canonical API and verify duplicate of its batch.
b = mgr.pull("swapped")
mgr.ack("swapped", b.tid)
assert mgr.ack("swapped", b.tid) == b.tid
print("ok duplicate ack after drain")

assert Subscription is type(h)
print("ok archival.Subscription alias")

mgr.close()
print("API PROBE PASSED")
