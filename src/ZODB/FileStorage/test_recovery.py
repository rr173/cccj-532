##############################################################################
#
# Copyright (c) 2026 Zope Foundation and Contributors.
# All Rights Reserved.
#
# This software is subject to the provisions of the Zope Public License,
# Version 2.1 (ZPL).  A copy of the ZPL should accompany this distribution.
# THIS SOFTWARE IS PROVIDED "AS IS" AND ANY AND ALL EXPRESS OR IMPLIED
# WARRANTIES ARE DISCLAIMED, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
# WARRANTIES OF TITLE AND NON-INFRINGEMENT. IN NO EVENT SHALL THE AUTHORS
# OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
# FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER
# DEALINGS IN THE SOFTWARE.
#
##############################################################################
"""Tests for ZODB.FileStorage.recovery."""

import fcntl
import os
import shutil
import struct
import tempfile
import threading
import time
import unittest

import transaction
import ZODB
from persistent import Persistent

from ZODB.FileStorage import FileStorage
from ZODB.FileStorage import recovery
from ZODB.FileStorage.recovery import COMPLETE
from ZODB.FileStorage.recovery import CONFLICT
from ZODB.FileStorage.recovery import GAP
from ZODB.FileStorage.recovery import Recoverer
from ZODB.FileStorage.recovery import RecoveryError
from ZODB.FileStorage.recovery import recover
from ZODB.POSException import POSKeyError
from ZODB.serialize import referencesf
from ZODB.utils import p64
from ZODB.utils import u64


class P(Persistent):

    def __init__(self, value=None):
        self.value = value


MISSING = object()


def dump_txns(path):
    """[(tid, status, user, description, extension_bytes, records)]"""
    st = FileStorage(path, read_only=True)
    try:
        return [(t.tid, t.status, t.user, t.description, t.extension_bytes,
                 tuple((r.oid, r.data) for r in t))
                for t in st.iterator()]
    finally:
        st.close()


def read_states(path, tid, oids):
    """Map oid -> stored data (or MISSING) as of ``tid`` (inclusive)."""
    st = FileStorage(path, read_only=True)
    try:
        before = p64(u64(tid) + 1)
        out = {}
        for oid in oids:
            try:
                r = st.loadBefore(oid, before)
            except POSKeyError:
                out[oid] = MISSING
            else:
                out[oid] = MISSING if r is None else r[0]
        return out
    finally:
        st.close()


def all_oids(dump):
    return {rec[0] for txn in dump for rec in txn[5]}


def last_tid(path):
    st = FileStorage(path, read_only=True)
    try:
        return st.lastTransaction()
    finally:
        st.close()


def read_file(path):
    with open(path, 'rb') as f:
        return f.read()


class Builder:
    """Drives a primary FileStorage, one transaction at a time."""

    def __init__(self, path):
        self.path = path
        self.storage = FileStorage(path, create=True)
        self.db = ZODB.DB(self.storage)
        self.conn = self.db.open()
        self.root = self.conn.root()
        self.tids = [self.storage.lastTransaction()]

    def commit(self, ops=(), user=None, note=None, ext=None):
        txn = transaction.get()
        if user is not None:
            txn.setUser(user)
        if note is not None:
            txn.note(note)
        if ext:
            for k, v in ext.items():
                txn.setExtendedInfo(k, v)
        for op in ops:
            kind = op[0]
            if kind == 'create':
                self.root[op[1]] = P(op[2])
            elif kind == 'set':
                self.root[op[1]].value = op[2]
            elif kind == 'link':
                self.root[op[1]].friend = self.root[op[2]]
            elif kind == 'del':
                del self.root[op[1]]
            else:  # pragma: no cover
                raise ValueError(op)
        transaction.commit()
        tid = self.storage.lastTransaction()
        self.tids.append(tid)
        return tid

    def undo(self, note_substr, note=None):
        for entry in self.db.undoLog(0, 500):
            if note_substr in entry['description']:
                if note is not None:
                    transaction.get().note(note)
                self.db.undo(entry['id'])
                transaction.commit()
                tid = self.storage.lastTransaction()
                self.tids.append(tid)
                return tid
        raise AssertionError('no undoable transaction matching %r'
                             % (note_substr,))

    def oid_of(self, key):
        return self.root[key]._p_oid

    def snapshot(self, name, pack_time=None):
        """A copy of the primary's data file, optionally packed."""
        dst = os.path.join(os.path.dirname(self.path), name)
        shutil.copyfile(self.path, dst)
        if pack_time is not None:
            st = FileStorage(dst)
            try:
                st.pack(pack_time, referencesf)
            finally:
                st.close()
            for suffix in ('.old', '.index', '.lock', '.tmp', '.pack'):
                if os.path.exists(dst + suffix):
                    os.remove(dst + suffix)
        return dst

    def packtime(self):
        """Return a pack time safely after the last commit."""
        time.sleep(0.01)
        return time.time()

    def pack_between(self, tid_a, tid_b):
        """Return a pack time falling between two transaction ids."""
        from ZODB.TimeStamp import TimeStamp
        ta = TimeStamp(tid_a).timeTime()
        tb = TimeStamp(tid_b).timeTime()
        assert ta < tb
        return (ta + tb) / 2.0

    def close(self):
        self.db.close()


class RecoveryTests(unittest.TestCase):

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix='fsrecovery-')
        self._builders = []

    def tearDown(self):
        for b in self._builders:
            try:
                b.close()
            except Exception:
                pass
        shutil.rmtree(self.dir, ignore_errors=True)

    def path(self, name):
        return os.path.join(self.dir, name)

    def build(self, name='primary.fs'):
        b = Builder(self.path(name))
        self._builders.append(b)
        return b

    def assert_recovered(self, backup, golden, base, progress):
        """The backup's (base, progress] range matches the golden file,
        transaction by transaction and object state by object state."""
        b_dump = dump_txns(backup)
        g_dump = dump_txns(golden)
        b_range = [t for t in b_dump if base < t[0] <= progress]
        g_range = [t for t in g_dump if base < t[0] <= progress]
        self.assertEqual(b_range, g_range)
        oids = all_oids(g_dump)
        for txn in g_range:
            tid = txn[0]
            self.assertEqual(
                read_states(backup, tid, oids),
                read_states(golden, tid, oids),
                'object states differ as of %s' % tid.hex())
        st = FileStorage(backup, read_only=True)
        gst = FileStorage(golden, read_only=True)
        try:
            self.assertEqual(st.lastTransaction(), progress)
            # history() walks the prev chains: it must see the same
            # revisions in the recovered range on both storages
            for oid in oids:
                try:
                    b_hist = st.history(oid, size=1 << 30)
                except POSKeyError:
                    b_hist = []
                try:
                    g_hist = gst.history(oid, size=1 << 30)
                except POSKeyError:
                    g_hist = []
                b_hist = [(h['tid'], h['user_name'], h['description'])
                          for h in b_hist
                          if base < h['tid'] <= progress]
                g_hist = [(h['tid'], h['user_name'], h['description'])
                          for h in g_hist
                          if base < h['tid'] <= progress]
                self.assertEqual(b_hist, g_hist,
                                 'histories of %s differ' % oid.hex())
        finally:
            st.close()
            gst.close()

    # -- basic recovery -------------------------------------------------

    def test_basic_recovery(self):
        b = self.build()
        for i in range(6):
            b.commit([('create', 'k%d' % i, i)], note='create k%d' % i)
        base = b.tids[-1]
        backup = b.snapshot('backup.fs')
        for i in range(6):
            b.commit([('set', 'k%d' % i, 100 + i), ('create', 'n%d' % i, i)],
                     note='round two #%d' % i)
        target = b.tids[-1]
        img = b.snapshot('img.fs')
        golden = b.snapshot('golden.fs')
        b.close()

        report = recover(backup, base, [img], target)
        self.assertEqual(report.status, COMPLETE)
        self.assertEqual(report.progress, target)
        self.assertEqual(report.applied, 6)
        self.assertTrue(report.reached_target)
        self.assertIsNone(report.conflict)
        self.assert_recovered(backup, golden, base, target)

    def test_metadata_preserved(self):
        b = self.build()
        b.commit([('create', 'a', 1)])
        base = b.tids[-1]
        backup = b.snapshot('backup.fs')
        b.commit([('set', 'a', 2)], user='alice', note='second commit',
                 ext={'foo': 'bar', 'n': 42})
        b.commit([('set', 'a', 3)], user='bob', note='third commit',
                 ext={'x': [1, 2, 3]})
        target = b.tids[-1]
        img = b.snapshot('img.fs')
        golden = b.snapshot('golden.fs')
        b.close()

        report = recover(backup, base, [img], target)
        self.assertEqual(report.status, COMPLETE)
        self.assert_recovered(backup, golden, base, target)
        # explicit metadata check against the golden file
        b_txns = [t for t in dump_txns(backup) if t[0] > base]
        g_txns = [t for t in dump_txns(golden) if t[0] > base]
        self.assertEqual(len(b_txns), 2)
        for b_txn, g_txn in zip(b_txns, g_txns):
            self.assertEqual(b_txn[2], g_txn[2])          # user
            self.assertEqual(b_txn[3], g_txn[3])          # description
            self.assertEqual(b_txn[4], g_txn[4])          # extension
        self.assertEqual(b_txns[0][3], b'second commit')
        self.assertEqual(b_txns[1][3], b'third commit')

    def test_large_values(self):
        b = self.build()
        b.commit([('create', 'big', b'x')])
        base = b.tids[-1]
        backup = b.snapshot('backup.fs')
        big1 = os.urandom(1 << 20)
        big2 = os.urandom(1 << 21)
        b.commit([('set', 'big', big1)], note='big1')
        b.commit([('set', 'big', big2)], note='big2')
        target = b.tids[-1]
        img = b.snapshot('img.fs')
        golden = b.snapshot('golden.fs')
        b.close()

        report = recover(backup, base, [img], target)
        self.assertEqual(report.status, COMPLETE)
        self.assert_recovered(backup, golden, base, target)

    # -- packs, gaps and resumption -------------------------------------

    def _build_packed_scenario(self):
        """A primary with a pack in the middle of its history.

        Returns (builder, base, backup, images, target, golden, tids).
        The pack boundary falls between tids[-7] and tids[-6] of the
        13 commits made here.
        """
        b = self.build()
        for i in range(4):
            b.commit([('create', 'k%d' % i, i)], note='A%d' % i)
        base = b.tids[-1]
        backup = b.snapshot('backup.fs')
        for i in range(2):
            b.commit([('set', 'k%d' % i, 10 + i)], note='B%d' % i)
        img_a6 = b.snapshot('imgA6.fs')          # full, up to T6
        pt = b.packtime()
        for i in range(2):
            b.commit([('set', 'k%d' % i, 20 + i)], note='C%d' % i)
        img_b8 = b.snapshot('imgB8.fs')          # full, up to T8
        for i in range(4):
            b.commit([('set', 'k%d' % i, 30 + i), ('create', 'n%d' % i, i)],
                     note='D%d' % i)
        target = b.tids[-1]
        img_p = b.snapshot('imgP.fs', pack_time=pt)  # packed at T6/T7
        golden = b.snapshot('golden.fs')
        return b, base, backup, (img_a6, img_b8, img_p), target, golden

    def test_recovery_across_pack(self):
        b, base, backup, (img_a6, img_b8, img_p), target, golden = (
            self._build_packed_scenario())
        b.close()
        # sanity: the packed image really has packed-away history
        statuses = [t[1] for t in dump_txns(img_p)]
        self.assertIn('p', statuses)
        # the first 'A' transaction disappeared entirely: its records
        # were all superseded by the pack time
        self.assertNotIn(b.tids[1], [t[0] for t in dump_txns(img_p)])

        # images passed in arbitrary order
        report = recover(backup, base, [img_p, img_b8, img_a6], target)
        self.assertEqual(report.status, COMPLETE)
        self.assertEqual(report.progress, target)
        self.assertEqual(report.applied, 8)
        self.assert_recovered(backup, golden, base, target)

    def test_gap_and_resume(self):
        b, base, backup, (img_a6, img_b8, img_p), target, golden = (
            self._build_packed_scenario())
        tids = list(b.tids)
        b.close()

        # Only the packed image: the pre-pack transactions are gone or
        # rewritten, so not even the first link can be verified -- even
        # though the packed image contains the target transaction.
        self.assertEqual(last_tid(img_p), target)
        report = recover(backup, base, [img_p], target)
        self.assertEqual(report.status, GAP)
        self.assertEqual(report.progress, base)
        self.assertEqual(report.applied, 0)
        self.assertEqual(report.gap_after, base)
        self.assertFalse(report.reached_target)
        self.assertEqual(last_tid(backup), base)

        # An image bridging the first links: partial progress.
        report = recover(backup, base, [img_p, img_a6], target)
        self.assertEqual(report.status, GAP)
        self.assertEqual(report.progress, tids[6])
        self.assertEqual(report.applied, 2)
        self.assertEqual(report.gap_after, tids[6])

        # Re-running with the same images changes nothing.
        report = recover(backup, base, [img_a6, img_p], target)
        self.assertEqual(report.status, GAP)
        self.assertEqual(report.progress, tids[6])
        self.assertEqual(report.applied, 0)

        # Supplying the missing bridge completes the recovery.
        report = recover(backup, base, [img_p, img_b8, img_a6], target)
        self.assertEqual(report.status, COMPLETE)
        self.assertEqual(report.progress, target)
        self.assertEqual(report.applied, 6)
        self.assert_recovered(backup, golden, base, target)

    def test_gap_with_no_images(self):
        b = self.build()
        b.commit([('create', 'a', 1)])
        base = b.tids[-1]
        backup = b.snapshot('backup.fs')
        b.commit([('set', 'a', 2)])
        target = b.tids[-1]
        b.close()
        report = recover(backup, base, [], target)
        self.assertEqual(report.status, GAP)
        self.assertEqual(report.progress, base)
        self.assertEqual(report.applied, 0)

    # -- conflicts -------------------------------------------------------

    def test_successor_conflict(self):
        b = self.build()
        for i in range(4):
            b.commit([('create', 'k%d' % i, i)], note='c%d' % i)
        base = b.tids[-1]
        backup = b.snapshot('backup.fs')
        src = b.snapshot('src.fs')
        b.close()

        # Two forks of the same history diverge after the base.
        fork_a, tid_a = self._fork(src, 'forkA.fs', 'fork A')
        time.sleep(0.01)
        fork_b, tid_b = self._fork(src, 'forkB.fs', 'fork B')
        self.assertNotEqual(tid_a, tid_b)
        target = max(tid_a, tid_b)

        before = read_file(backup)
        report = recover(backup, base, [fork_a, fork_b], target)
        self.assertEqual(report.status, CONFLICT)
        self.assertEqual(report.applied, 0)
        self.assertEqual(report.progress, base)
        self.assertIsNotNone(report.conflict)
        self.assertEqual(report.conflict.kind, 'successor')
        self.assertEqual(report.conflict.tid, base)
        self.assertEqual(sorted(report.conflict.successors),
                         sorted([tid_a, tid_b]))
        # The backup was left untouched.
        self.assertEqual(read_file(backup), before)

    def _fork(self, src, name, note):
        dst = self.path(name)
        shutil.copyfile(src, dst)
        st = FileStorage(dst)
        db = ZODB.DB(st)
        conn = db.open()
        transaction.get().note(note)
        conn.root()['fork'] = P(note)
        transaction.commit()
        tid = st.lastTransaction()
        db.close()
        return dst, tid

    def test_content_conflict(self):
        b = self.build()
        for i in range(5):
            b.commit([('create', 'k%d' % i, i)], note='c%d' % i)
        base = b.tids[-1]
        backup = b.snapshot('backup.fs')
        for i in range(3):
            b.commit([('set', 'k%d' % i, 50 + i)], note='next %d' % i)
        target = b.tids[-1]
        img1 = b.snapshot('img1.fs')
        b.close()

        # A second image that disagrees about the content of the first
        # transaction after the base (same tid, different description).
        img2 = self.path('img2.fs')
        shutil.copyfile(img1, img2)
        tampered = b.tids[-3]
        self._patch_description(img2, tampered, b'next 0', b'NEXT 0')

        before = read_file(backup)
        report = recover(backup, base, [img1, img2], target)
        self.assertEqual(report.status, CONFLICT)
        self.assertEqual(report.conflict.kind, 'content')
        self.assertEqual(report.conflict.tid, tampered)
        self.assertEqual(report.applied, 0)
        self.assertEqual(read_file(backup), before)

    def _patch_description(self, path, tid, old, new):
        assert len(old) == len(new)
        with open(path, 'r+b') as f:
            f.read(4)
            pos = 4
            f.seek(0, 2)
            size = f.tell()
            while pos + 23 <= size:
                f.seek(pos)
                t, tlen, status, ul, dl, el = struct.unpack(
                    '>8sQcHHH', f.read(23))
                if t == tid:
                    f.seek(pos + 23 + ul)
                    self.assertEqual(f.read(dl), old)
                    f.seek(pos + 23 + ul)
                    f.write(new)
                    return
                pos += tlen + 8
        raise AssertionError('transaction not found')

    def test_content_conflict_at_tip(self):
        # An image that describes the backup's current tip transaction
        # with different content: conflict, nothing is applied.
        b = self.build()
        for i in range(3):
            b.commit([('create', 'k%d' % i, i)], note='c%d' % i)
        base = b.tids[-1]
        backup = b.snapshot('backup.fs')
        for i in range(2):
            b.commit([('set', 'k%d' % i, 7 + i)], note='next %d' % i)
        target = b.tids[-1]
        img = b.snapshot('img.fs')
        b.close()

        bad = self.path('bad.fs')
        shutil.copyfile(img, bad)
        self._patch_description(bad, base, b'c2', b'X2')

        before = read_file(backup)
        report = recover(backup, base, [img, bad], target)
        self.assertEqual(report.status, CONFLICT)
        self.assertEqual(report.conflict.kind, 'content')
        self.assertEqual(report.conflict.tid, base)
        self.assertEqual(report.applied, 0)
        self.assertEqual(read_file(backup), before)

    def test_two_packs(self):
        # A chain that crosses two packed regions, built from images of
        # three different eras.
        b = self.build()
        for i in range(3):
            b.commit([('create', 'k%d' % i, i)], note='A%d' % i)
        base = b.tids[-1]
        backup = b.snapshot('backup.fs')
        for i in range(2):
            b.commit([('set', 'k%d' % i, 10 + i)], note='B%d' % i)
        img_b = b.snapshot('imgB.fs')            # full, up to B1
        pt1 = b.packtime()
        for i in range(2):
            b.commit([('set', 'k%d' % i, 20 + i)], note='C%d' % i)
        # an image from before the first pack, spanning its boundary
        img_f = b.snapshot('imgF.fs')            # full, up to C1
        # the same point, but packed at pt1
        img_c = b.snapshot('imgC.fs', pack_time=pt1)
        pt2 = b.packtime()
        for i in range(2):
            b.commit([('set', 'k%d' % i, 30 + i)], note='D%d' % i)
        # an image spanning the second pack boundary
        img_g = b.snapshot('imgG.fs')            # full, up to D0
        target = b.tids[-1]
        img_d = b.snapshot('imgD.fs', pack_time=pt2)   # packed at pt2
        golden = b.snapshot('golden.fs')
        b.close()

        # The packed images alone cannot bridge either boundary.
        report = recover(backup, base, [img_c, img_d], target)
        self.assertEqual(report.status, GAP)
        self.assertEqual(report.progress, base)

        report = recover(backup, base,
                         [img_d, img_c, img_b, img_f, img_g], target)
        self.assertEqual(report.status, COMPLETE)
        self.assertEqual(report.progress, target)
        self.assert_recovered(backup, golden, base, target)

    def test_target_equals_base(self):
        b = self.build()
        b.commit([('create', 'a', 1)])
        base = b.tids[-1]
        backup = b.snapshot('backup.fs')
        b.commit([('set', 'a', 2)])
        img = b.snapshot('img.fs')
        b.close()
        report = recover(backup, base, [img], base)
        self.assertEqual(report.status, COMPLETE)
        self.assertEqual(report.applied, 0)
        self.assertEqual(report.progress, base)

    def test_packed_records_are_not_conflicts(self):
        # A packed image contains rewritten (status 'p') versions of
        # transactions that a full image preserves completely.  That is
        # not a conflict: packed records are simply not evidence.
        b, base, backup, (img_a6, img_b8, img_p), target, golden = (
            self._build_packed_scenario())
        b.close()
        report = recover(backup, base, [img_p, img_a6, img_b8], target)
        self.assertEqual(report.status, COMPLETE)
        self.assert_recovered(backup, golden, base, target)

    # -- idempotency -----------------------------------------------------

    def test_idempotent_and_no_regression(self):
        b = self.build()
        for i in range(3):
            b.commit([('create', 'k%d' % i, i)])
        base = b.tids[-1]
        backup = b.snapshot('backup.fs')
        for i in range(5):
            b.commit([('set', 'k%d' % (i % 3), i)], note='c%d' % i)
        target = b.tids[-1]
        img = b.snapshot('img.fs')
        golden = b.snapshot('golden.fs')
        earlier = b.tids[-3]
        b.close()

        report = recover(backup, base, [img], target)
        self.assertEqual(report.status, COMPLETE)
        data = read_file(backup)

        # Same images again: nothing to do, file unchanged.
        report = recover(backup, base, [img], target)
        self.assertEqual(report.status, COMPLETE)
        self.assertEqual(report.applied, 0)
        # A target that is already behind us: fine, no regression.
        report = recover(backup, base, [img], earlier)
        self.assertEqual(report.status, COMPLETE)
        self.assertEqual(report.applied, 0)
        report = recover(backup, base, [], target)
        self.assertEqual(report.status, COMPLETE)
        self.assertEqual(report.applied, 0)
        self.assertEqual(read_file(backup), data)
        self.assert_recovered(backup, golden, base, target)

    # -- crash safety ----------------------------------------------------

    def test_partial_tail_discarded_on_reopen(self):
        b = self.build()
        for i in range(3):
            b.commit([('create', 'k%d' % i, i)])
        base = b.tids[-1]
        backup = b.snapshot('backup.fs')
        for i in range(4):
            b.commit([('set', 'k%d' % (i % 3), 10 + i)], note='c%d' % i)
        target = b.tids[-1]
        img = b.snapshot('img.fs')
        golden = b.snapshot('golden.fs')
        # The first bytes of the next real transaction, as a crashed
        # recovery attempt could have left them behind.
        with open(b.path, 'rb') as f:
            f.seek(os.path.getsize(backup))
            piece = f.read(10)
        self.assertTrue(piece)
        b.close()
        oids = all_oids(dump_txns(golden))

        with open(backup, 'ab') as f:
            f.write(piece)
        # A read-only open still works, sees the confirmed tip, and
        # object reads see the confirmed state as of the base.
        self.assertEqual(last_tid(backup), base)
        self.assertEqual(read_states(backup, base, oids),
                         read_states(golden, base, oids))

        report = recover(backup, base, [img], target)
        self.assertEqual(report.status, COMPLETE)
        self.assertEqual(report.progress, target)
        self.assert_recovered(backup, golden, base, target)

    def test_garbage_tail_discarded(self):
        # Arbitrary junk at the end of the backup is discarded too.
        b = self.build()
        for i in range(3):
            b.commit([('create', 'k%d' % i, i)])
        base = b.tids[-1]
        backup = b.snapshot('backup.fs')
        for i in range(4):
            b.commit([('set', 'k%d' % (i % 3), 10 + i)], note='c%d' % i)
        target = b.tids[-1]
        img = b.snapshot('img.fs')
        golden = b.snapshot('golden.fs')
        b.close()

        with open(backup, 'ab') as f:
            f.write(os.urandom(53))
        report = recover(backup, base, [img], target)
        self.assertEqual(report.status, COMPLETE)
        self.assertEqual(report.progress, target)
        self.assert_recovered(backup, golden, base, target)

    def test_crash_mid_append(self):
        b = self.build()
        for i in range(3):
            b.commit([('create', 'k%d' % i, i)])
        base = b.tids[-1]
        backup = b.snapshot('backup.fs')
        for i in range(10):
            b.commit([('set', 'k%d' % (i % 3), 10 + i)], note='c%d' % i)
        target = b.tids[-1]
        img = b.snapshot('img.fs')
        golden = b.snapshot('golden.fs')
        b.close()
        g_tids = [t[0] for t in dump_txns(golden)]
        base_idx = g_tids.index(base)

        # Simulate a crash after three appended transactions: the fourth
        # write leaves only partial bytes and the process dies.
        orig_append = recovery._append_txn
        calls = []

        def flaky_append(file, pos, index, tid, *args):
            if len(calls) >= 3:
                file.seek(pos)
                file.write(b'\xde\xad\xbe\xef')
                file.flush()
                raise OSError('simulated crash')
            calls.append(1)
            return orig_append(file, pos, index, tid, *args)

        recovery._append_txn = flaky_append
        try:
            self.assertRaises(OSError, recover, backup, base, [img], target)
        finally:
            recovery._append_txn = orig_append

        # The confirmed progress is kept: base plus the three complete
        # transactions; the partial bytes do not advance the tip.
        self.assertEqual(last_tid(backup), g_tids[base_idx + 3])

        # Retrying with the same images finishes the job.
        report = recover(backup, base, [img], target)
        self.assertEqual(report.status, COMPLETE)
        self.assertEqual(report.progress, target)
        self.assertEqual(report.applied, 7)
        self.assert_recovered(backup, golden, base, target)

    # -- concurrency -----------------------------------------------------

    def test_concurrent_readers(self):
        b = self.build()
        b.commit([('create', 'counter', 0), ('create', 'other', 'x')])
        counter_oid = b.oid_of('counter')
        other_oid = b.oid_of('other')
        base = b.tids[-1]
        backup = b.snapshot('backup.fs')
        for i in range(1, 201):
            b.commit([('set', 'counter', i)], note='c%d' % i)
        target = b.tids[-1]
        img = b.snapshot('img.fs')
        golden = b.snapshot('golden.fs')
        b.close()

        # A reader that opened before recovery keeps its snapshot.
        pre = FileStorage(backup, read_only=True)
        self.assertEqual(pre.lastTransaction(), base)

        errors = []
        tips = []
        stopped = threading.Event()

        def reader():
            mine = []
            while not stopped.is_set():
                try:
                    st = FileStorage(backup, read_only=True)
                    lt = st.lastTransaction()
                    st.loadBefore(counter_oid, p64(u64(lt) + 1))
                    st.load(other_oid)
                    st.close()
                    mine.append(lt)
                except Exception as exc:  # pragma: no cover
                    errors.append(exc)
                    return
            tips.append(mine)

        threads = [threading.Thread(target=reader) for _ in range(3)]
        for t in threads:
            t.start()

        # Slow recovery down so readers interleave with it.
        orig_append = recovery._append_txn

        def slow_append(*args):
            try:
                return orig_append(*args)
            finally:
                time.sleep(0.002)

        recovery._append_txn = slow_append
        try:
            report = recover(backup, base, [img], target)
        finally:
            recovery._append_txn = orig_append
            stopped.set()
        for t in threads:
            t.join()
        self.assertEqual(report.status, COMPLETE)
        self.assertEqual(errors, [])
        for mine in tips:
            self.assertTrue(mine)
            self.assertEqual(mine, sorted(mine))  # never goes backwards

        # The pre-existing reader still sees the old tip and can read
        # objects it had not read before, as of its own snapshot.
        self.assertEqual(pre.lastTransaction(), base)
        data, _ = pre.loadBefore(counter_oid, p64(u64(base) + 1))[:2]
        self.assertEqual(data, read_states(golden, base, [counter_oid])
                         [counter_oid])
        pre.load(other_oid)
        pre.close()

        # New readers see the reported progress.
        self.assertEqual(last_tid(backup), target)
        self.assert_recovered(backup, golden, base, target)

    # -- undo ------------------------------------------------------------

    def test_undo_and_george_bailey(self):
        b = self.build()
        b.commit([('create', 'a', 1)], note='create a')
        b.commit([('set', 'a', 2)], note='set a=2')
        base = b.tids[-1]
        backup = b.snapshot('backup.fs')
        b.undo('set a=2', note='undo set')          # backpointer record
        b.commit([('create', 'b', 10)], note='create b')
        b_oid = b.oid_of('b')   # captured before the undo
        b.undo('create b', note='undo create b')    # George Bailey record
        b.commit([('set', 'a', 3)], note='set a=3')
        target = b.tids[-1]
        img = b.snapshot('img.fs')
        golden = b.snapshot('golden.fs')
        a_oid = b.oid_of('a')
        tids = list(b.tids)
        b.close()

        report = recover(backup, base, [img], target)
        self.assertEqual(report.status, COMPLETE)
        self.assert_recovered(backup, golden, base, target)

        # The object whose creation was undone is missing as of that
        # transaction, on the backup as on the primary.
        undo_create = tids[-2]
        st = FileStorage(backup, read_only=True)
        try:
            self.assertRaises(
                POSKeyError, st.loadBefore, b_oid, p64(u64(undo_create) + 1))
        finally:
            st.close()
        states = read_states(backup, undo_create, [a_oid, b_oid])
        self.assertIs(states[b_oid], MISSING)
        self.assertIsNot(states[a_oid], MISSING)

    # -- target handling -------------------------------------------------

    def test_target_mid_chain(self):
        b = self.build()
        for i in range(2):
            b.commit([('create', 'k%d' % i, i)])
        base = b.tids[-1]
        backup = b.snapshot('backup.fs')
        for i in range(10):
            b.commit([('set', 'k%d' % (i % 2), i)], note='c%d' % i)
        tids = list(b.tids)
        target = tids[-1]
        mid = tids[-4]
        img = b.snapshot('img.fs')
        golden = b.snapshot('golden.fs')
        b.close()

        report = recover(backup, base, [img], mid)
        self.assertEqual(report.status, COMPLETE)
        self.assertEqual(report.progress, mid)
        self.assertEqual(report.applied, 7)
        self.assertEqual(last_tid(backup), mid)
        self.assert_recovered(backup, golden, base, mid)

        # Continue to the final target.
        report = recover(backup, base, [img], target)
        self.assertEqual(report.status, COMPLETE)
        self.assertEqual(report.progress, target)
        self.assertEqual(report.applied, 3)
        self.assert_recovered(backup, golden, base, target)

    def test_target_not_a_transaction(self):
        b = self.build()
        for i in range(2):
            b.commit([('create', 'k%d' % i, i)])
        base = b.tids[-1]
        backup = b.snapshot('backup.fs')
        for i in range(5):
            b.commit([('set', 'k%d' % (i % 2), i)], note='c%d' % i)
        tids = list(b.tids)
        img = b.snapshot('img.fs')
        b.close()

        # A target between two transactions: stop at the previous one.
        fab = p64((u64(tids[-3]) + u64(tids[-2])) // 2)
        self.assertNotIn(fab, tids)
        report = recover(backup, base, [img], fab)
        self.assertEqual(report.status, GAP)
        self.assertEqual(report.progress, tids[-3])

        # A target beyond everything: stop at the last transaction.
        fab = p64(u64(tids[-1]) + 100000)
        report = recover(backup, base, [img], fab)
        self.assertEqual(report.status, GAP)
        self.assertEqual(report.progress, tids[-1])

    # -- images ------------------------------------------------------------

    def test_image_with_partial_tail(self):
        b = self.build()
        for i in range(3):
            b.commit([('create', 'k%d' % i, i)])
        base = b.tids[-1]
        backup = b.snapshot('backup.fs')
        for i in range(4):
            b.commit([('set', 'k%d' % (i % 3), 10 + i)], note='c%d' % i)
        target = b.tids[-1]
        img = b.snapshot('img.fs')
        golden = b.snapshot('golden.fs')
        # more commits on the primary, so we can steal the next
        # transaction's first bytes
        b.commit([('set', 'k0', 99)], note='extra')
        img_size = os.path.getsize(img)
        b.close()

        # An image copied while the primary was committing: its tail is
        # a half-written transaction and must be ignored.
        with open(b.path, 'rb') as f:
            f.seek(img_size)
            piece = f.read(30)
        self.assertTrue(len(piece) > 0)
        img_tail = self.path('img_tail.fs')
        shutil.copyfile(img, img_tail)
        with open(img_tail, 'ab') as f:
            f.write(piece)
            f.write(os.urandom(17))

        report = recover(backup, base, [img_tail], target)
        self.assertEqual(report.status, COMPLETE)
        self.assert_recovered(backup, golden, base, target)

    def test_images_must_be_filestorage(self):
        b = self.build()
        b.commit([('create', 'a', 1)])
        base = b.tids[-1]
        backup = b.snapshot('backup.fs')
        b.commit([('set', 'a', 2)])
        target = b.tids[-1]
        b.close()
        bad = self.path('bad.fs')
        with open(bad, 'w') as f:
            f.write('this is not a Data.fs')
        self.assertRaises(RecoveryError, recover, backup, base, [bad],
                          target)
        self.assertRaises(RecoveryError, recover, backup, base,
                          [self.path('missing.fs')], target)

    # -- validation --------------------------------------------------------

    def test_validation(self):
        b = self.build()
        for i in range(3):
            b.commit([('create', 'k%d' % i, i)])
        base = b.tids[-1]
        backup = b.snapshot('backup.fs')
        b.commit([('set', 'k0', 9)])
        target = b.tids[-1]
        img = b.snapshot('img.fs')
        tids = list(b.tids)
        b.close()

        # target before base
        self.assertRaises(RecoveryError, recover, backup, base, [img],
                          tids[-3])
        # base not in the backup
        self.assertRaises(RecoveryError, recover, backup, b'\xff' * 8,
                          [img], target)
        # backup missing / not a FileStorage
        self.assertRaises(RecoveryError, recover, self.path('missing.fs'),
                          base, [img], target)
        bad = self.path('bad.fs')
        with open(bad, 'wb') as f:
            f.write(b'????')
        self.assertRaises(RecoveryError, recover, bad, base, [img], target)
        # transaction id forms
        self.assertRaises(ValueError, recover, backup, b'short', [img],
                          target)
        # ints and hex strings are accepted
        report = recover(backup, u64(base), [img], base.hex())
        self.assertEqual(report.status, COMPLETE)
        self.assertEqual(report.applied, 0)

    def test_backup_is_locked(self):
        b = self.build()
        b.commit([('create', 'a', 1)])
        base = b.tids[-1]
        backup = b.snapshot('backup.fs')
        b.commit([('set', 'a', 2)])
        target = b.tids[-1]
        img = b.snapshot('img.fs')
        b.close()

        with open(backup, 'r+b') as f:
            fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            try:
                self.assertRaises(RecoveryError, recover, backup, base,
                                  [img], target)
            finally:
                fcntl.flock(f.fileno(), fcntl.LOCK_UN)

    # -- recovered backup remains a fully valid FileStorage ----------------

    def test_readwrite_open_after_recovery(self):
        b = self.build()
        for i in range(3):
            b.commit([('create', 'k%d' % i, i)])
        base = b.tids[-1]
        backup = b.snapshot('backup.fs')
        for i in range(4):
            b.commit([('set', 'k%d' % (i % 3), 10 + i)], note='c%d' % i)
        target = b.tids[-1]
        img = b.snapshot('img.fs')
        golden = b.snapshot('golden.fs')
        b.close()

        report = recover(backup, base, [img], target)
        self.assertEqual(report.status, COMPLETE)

        # A read-write open applies the strictest checks.
        st = FileStorage(backup)
        try:
            self.assertEqual(st.lastTransaction(), target)
            self.assertEqual(len(list(st.iterator())),
                             len(dump_txns(golden)))
        finally:
            st.close()
        self.assert_recovered(backup, golden, base, target)

    def test_db_level_reads(self):
        b = self.build()
        b.commit([('create', 'a', 1), ('create', 'b', 2)])
        b.commit([('link', 'a', 'b')], note='link a->b')
        base = b.tids[-1]
        backup = b.snapshot('backup.fs')
        b.commit([('set', 'a', 10)], note='set a=10')
        b.commit([('set', 'b', 20)], note='set b=20')
        target = b.tids[-1]
        img = b.snapshot('img.fs')
        b.close()

        report = recover(backup, base, [img], target)
        self.assertEqual(report.status, COMPLETE)

        st = FileStorage(backup, read_only=True)
        db = ZODB.DB(st)
        try:
            conn = db.open()
            self.assertEqual(conn.root()['a'].value, 10)
            self.assertEqual(conn.root()['a'].friend.value, 20)
            conn.close()
            # A historical connection sees the state as of its tid.
            conn = db.open(before=p64(u64(base) + 1))
            self.assertEqual(conn.root()['a'].value, 1)
            self.assertEqual(conn.root()['a'].friend.value, 2)
            conn.close()
        finally:
            db.close()

    # -- packed backup -----------------------------------------------------

    def test_backup_with_packed_history(self):
        # The backup itself may be a copy of an already packed primary;
        # its tip may be a packed (status 'p') transaction.  Recovery
        # still works: the tip is the trusted anchor.
        b = self.build()
        for i in range(4):
            b.commit([('create', 'k%d' % i, i)], note='c%d' % i)
        b.commit([('set', 'k0', 100)], note='last before copy')
        base = b.tids[-1]
        pt = b.packtime()   # after the base transaction
        # The backup is a packed copy: its tip is a shrunken 'p' record.
        backup = b.snapshot('backup.fs', pack_time=pt)
        self.assertEqual(dump_txns(backup)[-1][1], 'p')
        for i in range(3):
            b.commit([('set', 'k%d' % (i % 4), 20 + i)], note='d%d' % i)
        target = b.tids[-1]
        img = b.snapshot('img.fs')
        golden = b.snapshot('golden.fs')
        b.close()

        report = recover(backup, base, [img], target)
        self.assertEqual(report.status, COMPLETE)
        self.assertEqual(report.progress, target)
        self.assert_recovered(backup, golden, base, target)

    # -- convenience API ---------------------------------------------------

    def test_recoverer_class(self):
        b = self.build()
        b.commit([('create', 'a', 1)])
        base = b.tids[-1]
        backup = b.snapshot('backup.fs')
        b.commit([('set', 'a', 2)])
        target = b.tids[-1]
        img = b.snapshot('img.fs')
        b.close()

        r = Recoverer(backup, base)
        report = r.recover([img], target)
        self.assertEqual(report.status, COMPLETE)
        self.assertEqual(report.progress, target)

    def test_cli(self):
        b = self.build()
        b.commit([('create', 'a', 1)])
        base = b.tids[-1]
        backup = b.snapshot('backup.fs')
        b.commit([('set', 'a', 2)])
        target = b.tids[-1]
        img = b.snapshot('img.fs')
        b.close()

        rc = recovery.main([backup, base.hex(), target.hex(), img])
        self.assertEqual(rc, 0)
        self.assertEqual(last_tid(backup), target)

    # -- randomized scenarios ----------------------------------------------

    def test_fuzz_packs_and_image_subsets(self):
        import random

        for seed in (20261209, 20261210, 20261211):
            rng = random.Random(seed)
            n_commits = 30
            base_idx = rng.randrange(2, 8)
            # commit indices (1-based into the commit sequence) at which
            # full images are taken
            img_points = sorted(rng.sample(range(base_idx + 1, n_commits),
                                           6))
            b = self.build('primary%d.fs' % seed)
            keys = []
            full_images = {}
            backup = None
            for i in range(1, n_commits + 1):
                ops = []
                for _ in range(rng.randrange(1, 4)):
                    if keys and rng.random() < 0.7:
                        ops.append(('set', rng.choice(keys),
                                    rng.randrange(1000)))
                    else:
                        k = 'k%d' % len(keys)
                        keys.append(k)
                        ops.append(('create', k, rng.randrange(1000)))
                b.commit(ops, note='c%d' % i)
                if i == base_idx:
                    backup = b.snapshot('backup%d.fs' % seed)
                if i in img_points:
                    full_images[i] = b.snapshot('img%d_%d.fs' % (seed, i))
            tids = list(b.tids)
            base = tids[base_idx]
            target = tids[-1]
            golden = b.snapshot('golden%d.fs' % seed)

            # Some images are packed at random boundaries.
            images = []
            for idx, path in full_images.items():
                if rng.random() < 0.5 and idx > 2:
                    cut = rng.randrange(1, idx)
                    pt = b.pack_between(tids[cut], tids[cut + 1])
                    packed = self.path('imgp%d_%d.fs' % (seed, idx))
                    shutil.copyfile(path, packed)
                    st = FileStorage(packed)
                    try:
                        st.pack(pt, referencesf)
                    finally:
                        st.close()
                    for suffix in ('.old', '.index', '.lock', '.tmp',
                                   '.pack'):
                        if os.path.exists(packed + suffix):
                            os.remove(packed + suffix)
                    images.append(packed)
                else:
                    images.append(path)
            rng.shuffle(images)
            b.close()

            # Recover with the image set: whatever the outcome, the
            # delivered prefix must be correct and there must be no
            # conflict (all images come from the same primary).
            report = recover(backup, base, images, target)
            self.assertIn(report.status, (COMPLETE, GAP))
            self.assert_recovered(backup, golden, base, report.progress)

            # Re-running is a no-op.
            again = recover(backup, base, images, target)
            self.assertEqual(again.status, report.status)
            self.assertEqual(again.progress, report.progress)
            self.assertEqual(again.applied, 0)

            # With the complete final image added, the target is always
            # reachable.
            final = recover(backup, base, images + [golden], target)
            self.assertEqual(final.status, COMPLETE)
            self.assertEqual(final.progress, target)
            self.assert_recovered(backup, golden, base, target)


if __name__ == '__main__':
    unittest.main()
