# -*- coding: utf-8 -*-
import os, shutil, sys
sys.path.insert(0, "/workspace/src")
import transaction
from ZODB.FileStorage import FileStorage
from persistent.mapping import PersistentMapping
from archival import ArchiveManager

D = "/workspace/tmpdata/ackobj"
if os.path.exists(D): shutil.rmtree(D)
os.makedirs(D)
path = os.path.join(D, "main.fs")
FileStorage(path, create=True).close()
mgr = ArchiveManager(path)
c = mgr.open_connection()
c.root()["orders"] = PersistentMapping({"k": b"v0"})
transaction.commit(); c.close()
mgr.create_subscription("s", "orders")
c = mgr.open_connection()
c.root()["orders"]["k"] = b"v1"
transaction.commit(); c.close()
b = mgr.pull("s")
# ack(batch) single-arg style
ret = mgr.ack(b)
assert ret == b.tid and mgr.pull("s") is None
# duplicate via batch object still works? batch.tid == cursor now -> idempotent
assert mgr.ack(b) == b.tid
print("ack(batch) style OK")
mgr.close()
shutil.rmtree(D)
print("ACK OBJ PROBE PASSED")
