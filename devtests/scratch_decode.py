# -*- coding: utf-8 -*-
"""Scratch experiment: decode committed PersistentMapping records."""
import os
import shutil
import sys

sys.path.insert(0, "/workspace/src")

import transaction
from ZODB.FileStorage import FileStorage
from ZODB.serialize import ObjectReader
from persistent.mapping import PersistentMapping

D = "/workspace/tmpdata/scratch_decode"
if os.path.exists(D):
    shutil.rmtree(D)
os.makedirs(D)
path = os.path.join(D, "main.fs")
FileStorage(path, create=True).close()

from ZODB import DB

fs = FileStorage(path)
db = DB(fs)
conn = db.open()
orders = PersistentMapping()
orders["o1"] = b"A" * 100
orders["o2"] = b"bb"
conn.root()["orders"] = orders
transaction.commit()
oid = orders._p_oid
print("oid", oid.hex(), "serial after commit", orders._p_serial.hex())

# second revision
conn2 = db.open()
o2 = conn2.root()["orders"]
print("loaded serial", o2._p_serial.hex(), "changed?", o2._p_changed)
o2["o1"] = b"B" * 100
del o2["o2"]
o2["o3"] = b"C"
transaction.commit()
print("after commit serial", o2._p_serial.hex())

# decode the FIRST revision record via loadSerial
first_tid = None
data1, tid1 = fs.load(oid)
print("current tid", tid1.hex(), "len", len(data1))
# walk prev chain to first
h_pos = fs._index[oid]
from ZODB.FileStorage.format import DataHeader
pos = fs._index[oid]
while True:
    with fs._files.get() as f:
        h = fs._read_data_header(pos, oid, f)
    print("hdr tid", h.tid.hex(), "prev", h.prev, "plen", h.plen)
    if h.tid == orders._p_serial if False else False:
        pass
    if not h.prev:
        first_pos = pos
        first_h = h
        break
    pos = h.prev

rec_first = fs.loadSerial(oid, first_h.tid)
print("loadSerial first len", len(rec_first))
reader = ObjectReader(None, {}, db.classFactory)
state = reader.getState(rec_first)
print("decoded state type", type(state))
print("state", {k: (v[:10] if isinstance(v, bytes) else v) for k, v in state.items()} if isinstance(state, dict) else state)

# decode current record state
rec_cur, cur_tid = fs.load(oid)
state_cur = reader.getState(rec_cur)
print("cur state", {k: (v[:10] if isinstance(v, bytes) else v) for k, v in state_cur.items()} if isinstance(state_cur, dict) else state_cur)

# getTid header-only
print("getTid", fs.getTid(oid).hex())

conn.close()
db.close()
fs.close()
print("SCRATCH OK")
