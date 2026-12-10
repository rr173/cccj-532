# -*- coding: utf-8 -*-
"""Focused concurrency repro with full tracebacks."""
import os, shutil, sys, threading, time, traceback
sys.path.insert(0, "/workspace/src")
sys.path.insert(0, "/workspace/tests")
import transaction
from ZODB.FileStorage import FileStorage
from persistent.mapping import PersistentMapping
from archival import ArchiveManager

D = "/workspace/tmpdata/repro_conc"
if os.path.exists(D): shutil.rmtree(D)
os.makedirs(D)
path = os.path.join(D, "main.fs")
FileStorage(path, create=True).close()
mgr = ArchiveManager(path)

conn = mgr.open_connection()
t = PersistentMapping({"o0": b"init0", "o1": b"init1"})
conn.root()["orders"] = t
transaction.commit(); conn.close()
mgr.create_subscription("c0", "orders")
mgr.create_subscription("c1", "orders")

stop = threading.Event()
errs = []

def writer():
    i = 0
    while not stop.is_set():
        try:
            conn = mgr.open_connection()
            tt = conn.root()["orders"]
            tt["o0"] = b"w0-%06d" % i + b"x"*60
            tt["o1"] = b"w1-%06d" % i + b"y"*60
            transaction.commit()
            conn.close()
            i += 1
            time.sleep(0.0005)
        except BaseException:
            errs.append(("writer", traceback.format_exc()))
            stop.set()
            return

def consumer(name):
    while not stop.is_set():
        try:
            b = mgr.pull(name)
            if b is None:
                time.sleep(0.001); continue
            mgr.ack(name, b.tid)
        except BaseException:
            errs.append((name, traceback.format_exc()))
            stop.set()
            return

def packer():
    for _ in range(3):
        time.sleep(0.05)
        try:
            mgr.pack()
        except BaseException:
            errs.append(("packer", traceback.format_exc()))
            stop.set(); return

tw = threading.Thread(target=writer)
tc0 = threading.Thread(target=consumer, args=("c0",))
tc1 = threading.Thread(target=consumer, args=("c1",))
tp = threading.Thread(target=packer)
tw.start(); tc0.start(); tc1.start(); tp.start()
time.sleep(2.0)
stop.set()
tw.join(); tc0.join(); tc1.join(); tp.join()
for name, tb in errs:
    print("="*30, name)
    print(tb[-3000:])
print("errors:", len(errs))
mgr.close()
