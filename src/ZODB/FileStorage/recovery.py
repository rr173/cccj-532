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
"""Advance a lagging FileStorage backup using images of its primary.

This module implements a careful, evidence-based form of FileStorage
replication catch-up for the following situation:

* A standby FileStorage (the *backup*) was copied from a primary
  FileStorage when the primary's last transaction was the *base*
  transaction, and has received no updates since.

* A number of *images* (file copies of the primary's ``Data.fs``) were
  taken at different, later times.  The primary was packed between some
  of them, so in the newer images transactions may have disappeared and
  the surviving pre-pack transactions have been rewritten (status
  ``'p'``, non-current data records removed).  An image may also end
  with a half-written transaction, because it was copied while the
  primary was committing.

Given the backup, the base transaction id, the images (in any order)
and a target transaction id, :func:`recover` appends transactions to
the backup, bringing it to the farthest *verifiable* contiguous commit,
at most up to and including the target transaction.

What counts as evidence
-----------------------
Only a transaction record that *fully preserves the original commit*
may be used: the record must be complete (not part of a truncated tail)
and must carry the normal status ``' '``.  Transactions rewritten by a
pack (status ``'p'``) or half-written log tails are never used as
evidence.

* Two transactions that are adjacent in the same image, both fully
  preserved, prove that the primary committed them consecutively.

* Two images can be chained together through a transaction that
  appears in both with identical content (transaction id, user,
  description, extension and object revisions).

Starting from the backup's confirmed tip, the chain is extended link by
link.  If the evidence connected to the verified prefix offers two
different contents for the same transaction id, or two different
successors for the same transaction, a conflict is reported and the
backup is left untouched.  If the chain cannot be extended but the
target has not been reached, the verified prefix is still delivered and
the remaining gap is reported -- even if some image already contains
the target transaction.  Calling :func:`recover` again with additional
images resumes the work; re-running it with the same or overlapping
images never moves the backup backwards and never duplicates a
transaction.

Properties of the recovered backup
----------------------------------
* Recovered transactions keep their original transaction id, user,
  description, extension and object revisions, so reading object
  values, references, or the missing state of an object whose creation
  was undone, as of any recovered transaction, matches the primary at
  that time.  (Undo back-pointers are materialised as the data they
  point to, which is read-equivalent.)

* While recovery runs, the backup can be opened for read-only
  transactions; transactions already open, and ones opened during the
  run, can finish their reads.  Each read transaction sees the complete
  committed state as of the moment it opened; a transaction opened
  after a successful recovery sees the reported progress.

* If the recovery process dies and leaves a partially written record at
  the end of the backup, the confirmed progress is kept on the next
  run, possibly plus some complete and contiguous source transactions;
  a half-written transaction never advances the readable position.
  Re-running :func:`recover` with the same images then continues
  filling the gap.

Only FileStorage files without blobs are supported.  Images are never
modified.  The backup must not be written to by anything else.
"""

import binascii
import fcntl
import hashlib
import logging
import os
import struct

from ZODB._compat import FILESTORAGE_MAGIC
from ZODB.FileStorage.format import DATA_HDR
from ZODB.FileStorage.format import DATA_HDR_LEN
from ZODB.FileStorage.format import TRANS_HDR
from ZODB.FileStorage.format import TRANS_HDR_LEN
from ZODB.utils import p64
from ZODB.utils import u64
from ZODB.utils import z64

__all__ = [
    'recover', 'Recoverer', 'RecoveryReport', 'ConflictInfo',
    'RecoveryError', 'COMPLETE', 'GAP', 'CONFLICT',
]

logger = logging.getLogger(__name__)

#: Possible values of ``RecoveryReport.status``.
COMPLETE = 'complete'   # the target transaction was reached
GAP = 'gap'             # verified prefix delivered, evidence ran out
CONFLICT = 'conflict'   # contradictory evidence; backup left untouched

# Transaction status bytes accepted while scanning a file.  'c'
# (checkpoint of an in-progress commit) and anything else terminate the
# usable prefix of a file.
_VALID_STATUS = (b' ', b'p', b'u')

#: Status of a transaction that fully preserves the original commit.
_INTACT = b' '

#: Safety limit when chasing backpointer chains.
_MAX_BACK_CHAIN = 1 << 20


class RecoveryError(Exception):
    """The recovery cannot be performed with the given inputs.

    Raised for missing or invalid files, a base transaction that is not
    in the backup, a target before the base, or a backup that is being
    recovered by another process.  Conflicts and gaps are *not* errors;
    they are reported through :class:`RecoveryReport`.
    """


class ConflictInfo:
    """Details of a conflict reported by :func:`recover`.

    ``kind`` is ``'content'`` when complete evidence connected to the
    verified prefix offers different contents for the same transaction
    id, and ``'successor'`` when it offers different next transactions
    for the same transaction.  ``tid`` is the transaction id at the
    frontier where the conflict was detected.  ``successors`` lists the
    competing successor transaction ids (for ``kind == 'successor'``)
    and ``images`` the paths of the images that provided the
    contradictory evidence.
    """

    def __init__(self, kind, tid, successors=(), images=()):
        self.kind = kind
        self.tid = tid
        self.successors = tuple(successors)
        self.images = tuple(images)

    def __repr__(self):
        return ('ConflictInfo(kind=%r, tid=%s, successors=%s, images=%r)'
                % (self.kind, _tid_repr(self.tid),
                   [_tid_repr(s) for s in self.successors],
                   list(self.images)))


class RecoveryReport:
    """Outcome of a :func:`recover` call.

    ``status`` is one of ``'complete'``, ``'gap'`` or ``'conflict'``.
    ``progress`` is the id of the last transaction confirmed to be in
    the backup after the call.  ``applied`` is the number of
    transactions appended during this call.  For a ``'gap'`` report,
    ``gap_after`` is the id of the last verified transaction, i.e. the
    gap is the missing link right after it.  For a ``'conflict'``
    report, ``conflict`` holds a :class:`ConflictInfo`.
    """

    def __init__(self, status, progress, target, applied,
                 gap_after=None, conflict=None):
        self.status = status
        self.progress = progress
        self.target = target
        self.applied = applied
        self.gap_after = gap_after
        self.conflict = conflict

    @property
    def reached_target(self):
        """Whether the backup now contains the target transaction."""
        return self.status == COMPLETE

    def __repr__(self):
        parts = [
            'status=%r' % (self.status,),
            'progress=%s' % _tid_repr(self.progress),
            'target=%s' % _tid_repr(self.target),
            'applied=%d' % (self.applied,),
        ]
        if self.gap_after is not None:
            parts.append('gap_after=%s' % _tid_repr(self.gap_after))
        if self.conflict is not None:
            parts.append('conflict=%r' % (self.conflict,))
        return 'RecoveryReport(%s)' % ', '.join(parts)


def _tid_repr(tid):
    return binascii.hexlify(tid).decode('ascii')


def _astid(value, name):
    """Normalize a transaction id to 8 bytes.

    Accepts 8-byte bytes-likes, non-negative ints (< 2**64) and hex
    strings.
    """
    if isinstance(value, int):
        if not 0 <= value < (1 << 64):
            raise ValueError('%s out of range: %r' % (name, value))
        return p64(value)
    if isinstance(value, str):
        try:
            value = binascii.unhexlify(value)
        except (binascii.Error, ValueError):
            raise ValueError('%s is not a hex transaction id: %r'
                             % (name, value))
    try:
        value = bytes(value)
    except TypeError:
        raise ValueError('%s is not a transaction id: %r' % (name, value))
    if len(value) != 8:
        raise ValueError('%s must be 8 bytes, got %d' % (name, len(value)))
    return value


class _Rec(object):
    """A data record inside a transaction: where it is and how its data
    is stored (inline when ``plen`` > 0, else via the ``back``
    backpointer, with ``back == 0`` meaning "object does not exist")."""

    __slots__ = ('oid', 'pos', 'plen', 'back')

    def __init__(self, oid, pos, plen, back):
        self.oid = oid
        self.pos = pos
        self.plen = plen
        self.back = back


class _Txn(object):
    """A structurally complete transaction record."""

    __slots__ = ('tid', 'status', 'user', 'descr', 'ext', 'pos', 'end',
                 'recs')

    def __init__(self, tid, status, user, descr, ext, pos, end, recs):
        self.tid = tid
        self.status = status
        self.user = user
        self.descr = descr
        self.ext = ext
        self.pos = pos          # offset of the transaction header
        self.end = end          # offset just past the redundant length
        self.recs = recs        # tuple of _Rec


def _scan(file, size):
    """Scan a FileStorage file for complete transaction records.

    Returns ``(txns, end)``: the list of complete, structurally valid
    transactions and the file position just past the last one.  The
    scan stops silently at the first incomplete or invalid record, so a
    half-written tail (from a crash or a copy of a committing storage)
    is simply ignored.
    """
    txns = []
    pos = 4  # skip the 4-byte file identifier
    ltid = None
    read = file.read
    seek = file.seek
    while pos + TRANS_HDR_LEN <= size:
        seek(pos)
        h = read(TRANS_HDR_LEN)
        if len(h) != TRANS_HDR_LEN:
            break
        tid, tlen, status, ulen, dlen, elen = struct.unpack(TRANS_HDR, h)
        if status not in _VALID_STATUS:
            break
        if ltid is not None and tid <= ltid:
            break
        if tlen < TRANS_HDR_LEN + ulen + dlen + elen:
            break
        if pos + tlen + 8 > size:
            break
        user = read(ulen)
        descr = read(dlen)
        ext = read(elen)
        if len(user) != ulen or len(descr) != dlen or len(ext) != elen:
            break
        tpos = pos
        tend = tpos + tlen
        rpos = tpos + TRANS_HDR_LEN + ulen + dlen + elen
        recs = []
        ok = True
        while rpos < tend:
            if rpos + DATA_HDR_LEN > tend:
                ok = False
                break
            seek(rpos)
            dh = read(DATA_HDR_LEN)
            if len(dh) != DATA_HDR_LEN:
                ok = False
                break
            oid, _dtid, prev, tloc, vlen, plen = struct.unpack(
                DATA_HDR, dh)
            if vlen or tloc != tpos or prev >= rpos:
                ok = False
                break
            if plen:
                if rpos + DATA_HDR_LEN + plen > tend:
                    ok = False
                    break
                recs.append(_Rec(oid, rpos, plen, 0))
                rpos += DATA_HDR_LEN + plen
            else:
                if rpos + DATA_HDR_LEN + 8 > tend:
                    ok = False
                    break
                seek(rpos + DATA_HDR_LEN)
                back = u64(read(8))
                if back >= rpos:
                    ok = False
                    break
                recs.append(_Rec(oid, rpos, 0, back))
                rpos += DATA_HDR_LEN + 8
        if not ok or rpos != tend:
            break
        seek(tend)
        rtl = read(8)
        if len(rtl) != 8 or u64(rtl) != tlen:
            break
        pos = tend + 8
        txns.append(_Txn(tid, status, user, descr, ext, tpos, pos,
                         tuple(recs)))
        ltid = tid
    return txns, pos


class _Unresolvable(Exception):
    """A data record's data cannot be resolved in this file."""


class _Storage(object):
    """A FileStorage file scanned for structure; data is read lazily.

    ``txns`` holds the complete transactions, ``end`` the position just
    past the last one, ``index`` maps each oid to the position of its
    last data record (as FileStorage's in-memory index does) and
    ``rec_by_pos`` maps every data record position to its record.
    """

    def __init__(self, path, file, size):
        self.path = path
        self.file = file
        self.size = size
        self.txns, self.end = _scan(file, size)
        self.by_tid = {}
        self.rec_by_pos = {}
        self.index = {}
        for txn in self.txns:
            self.by_tid[txn.tid] = txn
            for rec in txn.recs:
                self.rec_by_pos[rec.pos] = rec
                if txn.status != b'u':
                    self.index[rec.oid] = rec.pos
        self._resolved = {}

    def resolve(self, rec):
        """Return the data of a record, following backpointers.

        Returns ``None`` for a record that undoes the object's
        creation.  Raises :class:`_Unresolvable` if the data cannot be
        found in this file.
        """
        depth = 0
        while True:
            if rec.plen:
                self.file.seek(rec.pos + DATA_HDR_LEN)
                data = self.file.read(rec.plen)
                if len(data) != rec.plen:
                    raise _Unresolvable(rec.pos)
                return data
            if not rec.back:
                return None
            nxt = self.rec_by_pos.get(rec.back)
            if nxt is None or nxt.oid != rec.oid:
                raise _Unresolvable(rec.pos)
            rec = nxt
            depth += 1
            if depth > _MAX_BACK_CHAIN:
                raise _Unresolvable(rec.pos)

    def resolved(self, txn):
        """Return ``((oid, data-or-None), ...)`` for a transaction, or
        ``None`` if some record's data cannot be resolved."""
        try:
            return self._resolved[txn.pos]
        except KeyError:
            pass
        try:
            res = tuple((rec.oid, self.resolve(rec)) for rec in txn.recs)
        except _Unresolvable:
            res = None
        self._resolved[txn.pos] = res
        return res


def _content_key(txn, resolved):
    """Hash the logical content of a transaction.

    The key covers the transaction id, user, description, extension and
    the sequence of (oid, object revision) pairs, where an object
    revision is the stored data or a deletion marker.  File positions
    and backpointers are deliberately not part of the key: a packed
    copy and the original commit have the same key, and so has a
    recovered copy with materialised backpointers.
    """
    h = hashlib.sha1()
    h.update(txn.tid)
    for part in (txn.user, txn.descr, txn.ext):
        h.update(struct.pack('>I', len(part)))
        h.update(part)
    for oid, data in resolved:
        h.update(oid)
        if data is None:
            h.update(b'\x00')
        else:
            h.update(b'\x01')
            h.update(struct.pack('>Q', len(data)))
            h.update(data)
    return h.digest()


def _open_storage(path, mode):
    """Open a FileStorage data file and validate its identifier."""
    try:
        file = open(path, mode)
    except OSError as exc:
        raise RecoveryError('cannot open %s: %s' % (path, exc))
    try:
        magic = file.read(4)
        if len(magic) != 4 or magic != FILESTORAGE_MAGIC:
            raise RecoveryError('%s is not a FileStorage data file' % path)
        file.seek(0, 2)
        return file, file.tell()
    except Exception:
        file.close()
        raise


def _append_txn(file, pos, index, tid, user, descr, ext, records):
    """Append one transaction to the backup at ``pos``.

    ``records`` is a sequence of ``(oid, data-or-None)``.  The
    transaction keeps the source's id and metadata; ``prev`` pointers
    are recomputed against the backup's own index so that historical
    reads walk the backup's chain correctly.  Returns the position just
    past the transaction.
    """
    body = []
    rpos = pos + TRANS_HDR_LEN + len(user) + len(descr) + len(ext)
    for oid, data in records:
        prev = index.get(oid, 0)
        if data is None:
            # The transaction undoes the object's creation.
            rec = struct.pack(DATA_HDR, oid, tid, prev, pos, 0, 0) + z64
        else:
            rec = (struct.pack(DATA_HDR, oid, tid, prev, pos, 0, len(data))
                   + data)
        index[oid] = rpos
        rpos += len(rec)
        body.append(rec)
    tlen = (TRANS_HDR_LEN + len(user) + len(descr) + len(ext)
            + sum(len(rec) for rec in body))
    txn_bytes = b''.join([
        struct.pack(TRANS_HDR, tid, tlen, b' ',
                    len(user), len(descr), len(ext)),
        user, descr, ext,
    ] + body + [struct.pack('>Q', tlen)])
    file.seek(pos)
    file.write(txn_bytes)
    file.flush()
    return pos + len(txn_bytes)


def _remove_index_file(path):
    # The .index cache is stale once we modify the file; ZODB rebuilds
    # it on demand.
    try:
        os.remove(path + '.index')
    except OSError:
        pass


def recover(backup, base_tid, images, target_tid):
    """Advance a backup FileStorage toward a target transaction.

    :param backup: path of the backup FileStorage.  It is updated in
        place; a partially written tail, if present, is discarded
        first.
    :param base_tid: id of the transaction up to which the backup was
        fully copied from the primary.  It must be present in the
        backup.
    :param images: iterable of paths of primary ``Data.fs`` images, in
        any order.  Images are opened read-only and never modified.
    :param target_tid: id of the transaction to recover up to
        (inclusive); must not be earlier than ``base_tid``.
    :returns: a :class:`RecoveryReport`.
    :raises RecoveryError: for invalid inputs (see the class docstring).

    Transaction ids may be given as 8-byte bytes, ints, or hex strings.
    """
    base_tid = _astid(base_tid, 'base_tid')
    target_tid = _astid(target_tid, 'target_tid')
    if target_tid < base_tid:
        raise RecoveryError('target transaction %s is before the base '
                            'transaction %s'
                            % (_tid_repr(target_tid), _tid_repr(base_tid)))
    backup = os.fspath(backup)
    image_paths = []
    seen = set()
    for path in images:
        path = os.fspath(path)
        apath = os.path.abspath(path)
        if apath not in seen:
            seen.add(apath)
            image_paths.append(path)

    bfile, bsize = _open_storage(backup, 'r+b')
    try:
        # Only one recovery may modify the backup at a time.  Read-only
        # opens by other processes do not take this lock and are not
        # affected by our appends.
        try:
            fcntl.flock(bfile.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            raise RecoveryError(
                '%s is being recovered by another process' % backup)
        bstore = _Storage(backup, bfile, bsize)
        if not bstore.txns:
            raise RecoveryError('%s contains no transactions' % backup)
        if base_tid not in bstore.by_tid:
            raise RecoveryError(
                'base transaction %s is not in %s'
                % (_tid_repr(base_tid), backup))
        tip = bstore.txns[-1]
        if tip.tid < base_tid:
            raise RecoveryError(
                'the backup tip %s is before the base transaction %s'
                % (_tid_repr(tip.tid), _tid_repr(base_tid)))

        if tip.tid >= target_tid:
            # The target is already part of the confirmed history.
            return RecoveryReport(COMPLETE, tip.tid, target_tid, 0)

        # Discard a partially written tail before doing anything else.
        # Complete transactions in the file are confirmed progress and
        # are always kept.
        if bstore.end < bsize:
            logger.warning('%s: discarding %d bytes of incomplete '
                           'transaction data at %d',
                           backup, bsize - bstore.end, bstore.end)
            bfile.truncate(bstore.end)
            bfile.flush()
            os.fsync(bfile.fileno())
            _remove_index_file(backup)

        # Scan the images and collect evidence.
        images_parsed = []
        try:
            for path in image_paths:
                file, size = _open_storage(path, 'rb')
                images_parsed.append(_Storage(path, file, size))

            # successors: tid -> {successor tid: [image paths]} from
            # adjacent pairs of fully preserved transactions.
            successors = {}
            # occurrences: tid -> [(image, txn)] of fully preserved
            # transactions.
            occurrences = {}
            for image in images_parsed:
                prev = None
                for txn in image.txns:
                    if txn.status != _INTACT:
                        prev = None
                        continue
                    occurrences.setdefault(txn.tid, []).append((image, txn))
                    if prev is not None:
                        (successors.setdefault(prev.tid, {})
                         .setdefault(txn.tid, []).append(image.path))
                    prev = txn

            chain = []      # [(image, txn)] to append, in order
            conflict = None
            gap = False
            cur_tid = tip.tid
            if tip.status == _INTACT:
                resolved = bstore.resolved(tip)
                if resolved is None:
                    raise RecoveryError(
                        'the last transaction of %s is damaged' % backup)
                tip_key = _content_key(tip, resolved)
            else:
                # A packed record: trusted as the anchor by id, but its
                # content is not usable for comparisons.
                tip_key = None

            while True:
                # All complete evidence about the current frontier
                # transaction must agree on its content.
                keys = {}
                if cur_tid == tip.tid and tip_key is not None:
                    keys.setdefault(tip_key, []).append(backup)
                for image, txn in occurrences.get(cur_tid, ()):
                    resolved = image.resolved(txn)
                    if resolved is None:
                        continue
                    keys.setdefault(_content_key(txn, resolved),
                                    []).append(image.path)
                if len(keys) > 1:
                    conflict = ConflictInfo(
                        'content', cur_tid,
                        images=sorted({p for ps in keys.values()
                                       for p in ps}))
                    break
                if cur_tid == target_tid:
                    break
                # All complete evidence about the next transaction must
                # agree on a single successor within range.
                succs = {tid: srcs for tid, srcs
                         in successors.get(cur_tid, {}).items()
                         if cur_tid < tid <= target_tid}
                if len(succs) > 1:
                    conflict = ConflictInfo(
                        'successor', cur_tid, successors=sorted(succs),
                        images=sorted({p for ps in succs.values()
                                       for p in ps}))
                    break
                if not succs:
                    gap = True
                    break
                nxt_tid = next(iter(succs))
                chosen = None
                for image, txn in occurrences.get(nxt_tid, ()):
                    if image.resolved(txn) is not None:
                        chosen = (image, txn)
                        break
                if chosen is None:
                    # The successor is evidenced but its content cannot
                    # be read back from any image.
                    gap = True
                    break
                chain.append(chosen)
                cur_tid = nxt_tid

            if conflict is not None:
                logger.warning('%s: conflicting evidence at %s; the '
                               'backup was left unchanged',
                               backup, _tid_repr(conflict.tid))
                return RecoveryReport(CONFLICT, tip.tid, target_tid, 0,
                                      conflict=conflict)

            # Deliver the verified prefix.
            pos = bstore.end
            for image, txn in chain:
                pos = _append_txn(bfile, pos, bstore.index, txn.tid,
                                  txn.user, txn.descr, txn.ext,
                                  image.resolved(txn))
            if chain:
                os.fsync(bfile.fileno())
                _remove_index_file(backup)
                logger.info('%s: appended %d transaction(s) up to %s',
                            backup, len(chain), _tid_repr(chain[-1][1].tid))
            progress = chain[-1][1].tid if chain else tip.tid
            if gap:
                logger.info('%s: cannot verify the transaction following '
                            '%s; history up to %s is still incomplete',
                            backup, _tid_repr(progress),
                            _tid_repr(target_tid))
                return RecoveryReport(GAP, progress, target_tid,
                                      len(chain), gap_after=progress)
            return RecoveryReport(COMPLETE, progress, target_tid,
                                  len(chain))
        finally:
            for image in images_parsed:
                image.file.close()
    finally:
        bfile.close()


class Recoverer(object):
    """Convenience wrapper to recover the same backup incrementally.

    Use it like this::

        r = Recoverer('backup.fs', base_tid)
        r.recover(['img1.fs'], target_tid)            # may report a gap
        r.recover(['img1.fs', 'img2.fs'], target_tid)  # resumes
    """

    def __init__(self, backup, base_tid):
        self.backup = backup
        self.base_tid = _astid(base_tid, 'base_tid')

    def recover(self, images, target_tid):
        """Call :func:`recover` with the bound backup and base."""
        return recover(self.backup, self.base_tid, images, target_tid)


def main(argv=None):
    """Command line interface: recover a backup from images.

    Usage: python -m ZODB.FileStorage.recovery BACKUP BASE TARGET IMAGE...
    Transaction ids are given as hex strings.  Exits with status 0 if
    the target was reached, 1 on a gap, 2 on a conflict.
    """
    import argparse

    parser = argparse.ArgumentParser(
        prog='python -m ZODB.FileStorage.recovery',
        description='Advance a FileStorage backup toward a target '
                    'transaction using primary-storage images.')
    parser.add_argument('backup', help='backup Data.fs (modified)')
    parser.add_argument('base', help='base transaction id (hex)')
    parser.add_argument('target', help='target transaction id (hex)')
    parser.add_argument('images', nargs='+',
                        help='primary Data.fs images (read-only)')
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO)
    report = recover(args.backup, _astid(args.base, 'base'),
                     args.images, _astid(args.target, 'target'))
    print(report)
    if report.status == COMPLETE:
        return 0
    return 1 if report.status == GAP else 2


if __name__ == '__main__':
    raise SystemExit(main())
