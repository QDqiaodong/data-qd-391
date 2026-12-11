"""Bounded event-time holdback over persistent TCP sessions.

In memory mode the service keeps everything in a heap and loses its state when
the process exits.  Persistent mode (both ``state_dir`` and ``replay_capacity``
supplied) additionally journals every committed mutation to a dedicated state
directory so that a restarted service with the same configuration restores the
pending queue, frontier, membership generation, publish position, ack progress
and open investigation reports.  Published events stay addressable by a
monotonic per-event sequence number for online replay until the replay window
evicts them.

Persistent mode also supports live handoff: a second process started with
``standby=True`` keeps its own state directory as a replica of the active
instance and answers data traffic with ``standby inactive`` until promoted.
The active instance registers the standby with ``prepare_handoff`` and then
forwards its durably committed journal prefix; once the standby has
persistently received the complete prefix (``handoff_status`` reports ready),
``promote`` on the active instance flips the standby into the active role.
From then on the original instance proxies its own connections to the
promoted standby, so existing client connections and direct connections to
the standby observe the same active queue and publish sequence, and the
original state directory can be retired once the handoff is complete.

Producers may attach a monotonically increasing ``serial`` to ``offer``
requests.  The last successful serial per producer is journaled, so retrying
the same serial with the same ``time``/``value`` returns the original
acknowledgement without re-enqueueing, a conflicting reuse is rejected, and a
smaller serial is reported stale -- all before watermark or capacity checks.

Persistent directories may opt into retention erasure with
``retention_erase=True`` (an already existing directory is enabled on open).
The ``redact`` operation advances one never-regressing, per-producer
event-time boundary and irreversibly replaces every matching payload in the
pending queue, the online replay window and every report (open or closed)
with a ``redacted: true`` placeholder while keeping ``seq``/``time``/
``producer`` and every interval and ordering rule intact.  The commit is an
atomic whole-file snapshot rewrite, so when the redact reply is sent no file
in the state directory still contains an erased body (old journal records and
temp files included).  Offers whose event time is inside a producer's
boundary are rejected with ``{"error": "retention erased"}`` before serial,
watermark or capacity checks.  Erase mode is single-instance only: standby
instances and live handoff are refused.  The durable erase marker and
boundaries survive restart and stay in effect even if the constructor switch
is later omitted.

Persistent directories may opt into chunked telemetry attachments with
``attachments=True`` (the CLI flag is ``--attachments``); a durable marker
keeps the mode on across reopens even when the switch is omitted, and a
directory that never enabled it keeps the original operation surface.  A
producer reserves an attachment with ``begin_attachment`` (one pending slot
at its event time, declared length drawn from an instance-wide 8 MiB quota),
uploads 256 KiB chunks out of order with ``put_attachment``, finalises with
``commit_attachment`` and may abandon an uncommitted reservation with
``cancel_attachment``.  A same-time group containing an uncommitted
attachment is held back wholesale by ``drain`` -- nothing is published, no
replay event is evicted for it and the frontier stops just before the
group -- while a committed group publishes in the original order as
``attachment``/``bytes`` metadata.  Auditors read byte ranges with
``read_attachment`` from the online window or an open report; chunk bytes
live in per-attachment data files inside the state directory and are
released, together with the quota, when the last reference (pending slot,
replay position or open report) disappears.  Attachment mode is
single-instance only and cannot be combined with retention erasure, standby
operation or live handoff.

Chunks first confirmed by the credential-aware code carry a durable
SHA-256 original-content credential in the journal and in compacted
snapshots; credential-less chunks confirmed before the upgrade keep the
old disk-trusting read/ack behaviour and can never be retroactively
credentialed or repaired.  A credentialed block with a same-length
mutation, short read or missing file is corrupt: reads touching it (from
the online window or a report) and an ``ack`` advancing across its
publish position answer ``attachment corrupt`` without delivering data or
moving progress.  The TCP ``repair_chunk`` op restores one eligible
(protected, confirmed and still referenced) block from the operator's
original bytes after credential verification, answering
``{"repaired": index}``; mismatched bytes are ``attachment chunk
conflict`` and ineligible targets are ``attachment repair unavailable``.
"""

import argparse
import base64
import hashlib
import heapq
import inspect
import itertools
import json
import os
import socket
import socketserver
import threading
import time


_LOG_NAME = 'holdback.log'
_TMP_NAME = 'holdback.log.tmp'
# Upper bound for one replication frame: a journal line plus framing overhead.
_FRAME_LIMIT = 1 << 20
# Replication stays well inside the two second per-request budget even when
# the standby is unreachable or slow.
_SYNC_CONNECT_TIMEOUT = 0.4
_SYNC_IO_TIMEOUT = 0.5
_SYNC_DEADLINE = 1.0

# Group-commit batching window for plain persistent instances.  A batch leader
# keeps collecting concurrently arriving writers while newcomers keep joining
# (the quiet period resets on every join), bounded by the overall grace cap so
# a lone writer never waits long.  One fsync then durably commits the whole
# batch atomically.
_GROUP_QUIET = 0.001
_GROUP_GRACE = 0.01

# Operations supported by the plain single-instance group-commit path.  The
# retention-erasure, attachment and handoff features keep their legacy
# lock-and-journal flow.
_PLAIN_WRITE_OPS = frozenset((
    'offer', 'watermark', 'suspend', 'resume', 'drain', 'ack',
    'open_report', 'close_report'))
_PLAIN_READ_OPS = frozenset(('replay', 'read_report'))

# Attachments upload in 256 KiB chunks and the whole instance reserves at
# most 8 MiB of declared attachment data at any time.  Chunk bytes live in
# per-attachment data files named ``holdback.att-<arrival order>`` inside
# the state directory, so the directory budget grows by exactly the quota.
_ATTACHMENT_CHUNK = 256 * 1024
_ATTACHMENT_QUOTA = 8 * 1024 * 1024
_ATTACHMENT_FILE_PREFIX = 'holdback.att-'
# Exact request-level error document raised when a credentialed
# (post-upgrade) attachment block fails its on-disk verification:
# same-length content mutation, a short read or a missing data file.
_ATTACHMENT_CORRUPT = 'attachment corrupt'
_ATTACHMENT_REPAIR_UNAVAILABLE = 'attachment repair unavailable'
_ATTACHMENT_CHUNK_CONFLICT = 'attachment chunk conflict'

# Internal queue/replay payload marker for an event body that has been
# erased by ``redact``.  It is never written to a journal as a user value:
# persisted and presented events carry ``"redacted": true`` with no
# ``value`` field instead.  The marker is a unique object so it can never
# collide with a legal (string) event value.
REDACTED = object()


class StorageUnavailable(Exception):
    """Raised when a durable write cannot be persisted because the state
    directory is temporarily unable to take more bytes (e.g. ENOSPC) or its
    fsync stalls into a failure.  The failed write has no business side
    effect and the caller's connection stays open."""


def next_arrival(queue):
    """Next arrival counter value implied by a queue's recorded orders."""
    value = 0
    for _time, order, _producer, _value in queue:
        value = max(value, order + 1)
    return value


class _Shadow:
    """Private working copy of the plain mutable state for one commit batch.

    Every writer in the batch stages against the same shadow under the commit
    lock; readers only ever see the committed state behind the short state
    lock.  The shadow is either published wholesale after a successful fsync
    or discarded on a storage failure.
    """

    __slots__ = ('producers', 'capacity', 'replay_capacity', 'watermarks',
                 'suspended', 'frontier', 'generation', 'arrival', 'queue',
                 'replay', 'next_seq', 'acked_through', 'reports',
                 'next_report_id', 'serials')

    def __init__(self, **state):
        for name, value in state.items():
            setattr(self, name, value)


class _AttachmentRef:
    """Queue placeholder for a reserved attachment slot.

    The reservation metadata and confirmed chunks live in
    ``Holdback.attachments`` keyed by ``(producer, id)``; the queue entry
    only marks the pending slot so capacity, watermark grouping and
    arrival tie-breaking treat the reservation exactly like a short event.
    The arrival order is unique per queue entry, so heap comparisons never
    reach this object.
    """

    __slots__ = ('id',)

    def __init__(self, attachment_id):
        self.id = attachment_id


def _attachment_chunks(size):
    """Number of 256 KiB chunks needed for ``size`` declared bytes."""
    return (size + _ATTACHMENT_CHUNK - 1) // _ATTACHMENT_CHUNK


def _attachment_chunk_length(size, index):
    """Exact decoded length of chunk ``index`` (the last one may be short)."""
    return min(_ATTACHMENT_CHUNK, size - index * _ATTACHMENT_CHUNK)


def _event_dict(seq, time, producer, value):
    """Public/persisted shape of one published event.

    Erased payloads keep their identity fields and lose ``value`` in favour
    of the ``redacted`` flag; every other event keeps its original body.
    """
    if value is REDACTED:
        return {'seq': seq, 'time': time, 'producer': producer,
                'redacted': True}
    return {'seq': seq, 'time': time, 'producer': producer, 'value': value}


class Holdback:
    def __init__(self, producers, capacity=128, state_dir=None,
                 replay_capacity=None, standby=False, retention_erase=False,
                 attachments=False):
        if state_dir is not None or replay_capacity is not None:
            if state_dir is None or replay_capacity is None:
                raise ValueError(
                    'state_dir and replay_capacity must be given together')
            if not (1 <= capacity <= replay_capacity <= 128):
                raise ValueError(
                    'require 1 <= capacity <= replay_capacity <= 128')
            names = list(producers)
            if not (1 <= len(names) <= 128) or len(set(names)) != len(names):
                raise ValueError(
                    'need between 1 and 128 distinct producer names')
            if any(not isinstance(name, str)
                   or len(name.encode('utf-8')) == 0
                   or len(name.encode('utf-8')) > 64 for name in names):
                raise ValueError(
                    'producer names must be non-empty UTF-8 of at most '
                    '64 bytes')
            persistent = True
        else:
            names = list(producers)
            if not names or capacity < 1:
                raise ValueError(
                    'need registered producers and positive capacity')
            persistent = False
        if retention_erase and not persistent:
            raise ValueError(
                'retention_erase requires persistent mode '
                '(state_dir and replay_capacity)')
        if retention_erase and standby:
            raise ValueError(
                'retention erase mode is single-instance and cannot be '
                'combined with --standby')
        if attachments and not persistent:
            raise ValueError(
                'attachments require persistent mode '
                '(state_dir and replay_capacity)')
        if attachments and retention_erase:
            raise ValueError(
                'attachment mode cannot be combined with retention erase')
        if attachments and standby:
            raise ValueError(
                'attachment mode is single-instance and cannot be '
                'combined with --standby')
        self.producers = tuple(names)
        self.watermarks = dict.fromkeys(self.producers, -1)
        self.suspended = set()
        self.frontier = -1
        self.generation = 0
        self.capacity = capacity
        self.queue = []
        self.arrival = itertools.count()
        self.lock = threading.Lock()
        # The commit lock serialises durable write batches but is never held
        # while the disk is being waited on: a batch leader stages every
        # request on a private shadow state, releases this lock for the
        # fsync, then reacquires it to publish.  The plain state lock above
        # only guards in-memory state and is taken for the briefest moment,
        # so audit-side reads keep answering while storage is stalled.
        self.commit_lock = threading.Lock()
        self.commit_cv = threading.Condition(self.commit_lock)
        self.commit_group = None
        self.persistent = persistent
        # Retention erasure.  ``retention_erase`` is the constructor switch
        # but a directory that was once enabled carries the mode (and every
        # boundary) in its snapshot/journal, so reopening it without the
        # switch still enforces erasure and can never resurrect bodies.
        self.retention_erase = bool(retention_erase)
        # producer -> the one never-regressing inclusive event-time boundary.
        self.redactions = {}
        self._erase_marker_durable = False
        # Handoff state.  A standby instance starts inactive and only begins
        # accepting traffic once it is promoted; the active side of a handoff
        # mirrors its committed journal prefix to the registered standby and,
        # once promotion completes, proxies its own client traffic to it.
        self.standby = standby
        self.role = 'standby' if standby else 'active'
        self.promoted = False
        self.handoff_target = None
        self._synced_offset = 0
        self._replica_offset = 0
        self._replica_tip = 0
        self._replica_map = {}
        self._replica_contacted = False
        self._replica_error = None
        # Last successful serial-numbered offer per producer:
        # producer -> (serial, time, value, reply).  A scrubbed value is
        # the REDACTED marker; the serial floor itself is always retained.
        self.serials = {}
        # Chunked telemetry attachments.  ``attachments_mode`` follows the
        # constructor switch, but a once-enabled directory carries the mode
        # in its journal/snapshot (exactly like the erase marker), so
        # reopening without the switch keeps enforcing it.
        self.attachments_mode = bool(attachments)
        self._attachment_marker_durable = False
        # (producer, id) -> reservation record: declared ``bytes``, arrival
        # ``order``, ``committed`` flag, publish ``seq`` and confirmed
        # chunks (index -> bytes, or None when not yet read back from the
        # data file after a restart).
        self.attachments = {}
        # producer -> highest attachment id ever accepted; released ids
        # stay consumed so they can never be reused.
        self.attachment_last = {}
        # Sum of the declared lengths of all retained reservations.
        self._attachment_bytes = 0
        if not persistent:
            self.storage = None
            return
        self.replay_capacity = replay_capacity
        # Published events still addressable for online replay, keyed by seq.
        self.replay = {}
        self.next_seq = 1
        self.acked_through = 0
        self.reports = {}
        self.next_report_id = 1
        self.storage = _Storage(state_dir, self._budget(), self._snapshot)
        try:
            self._restore()
            self._synced_offset = self.storage.offset
            self._replica_offset = self.storage.offset
            if self.standby:
                self._scan_replica_map()
            if self.standby and self.retention_erase:
                raise ValueError(
                    'retention erase mode does not support standby instances')
            if self.retention_erase and not self._erase_marker_durable:
                # Durably mark an already existing directory as erase-enabled
                # so omitting the switch on a later open cannot turn the
                # capability off.
                self.storage.append({'kind': 'erase_mode', 'enabled': True})
                self._erase_marker_durable = True
            if self.standby and self.attachments_mode:
                raise ValueError(
                    'attachment mode does not support standby instances')
            if self.retention_erase and self.attachments_mode:
                raise ValueError(
                    'attachment mode cannot be combined with retention '
                    'erase')
            if self.attachments_mode and not self._attachment_marker_durable:
                # Durably mark the directory as attachment-enabled so
                # omitting the switch on a later open cannot turn the
                # capability off.
                self.storage.append({'kind': 'attachment_mode',
                                     'enabled': True})
                self._attachment_marker_durable = True
            self._reconcile_attachments()
        except BaseException:
            self.storage.close()
            raise

    def close(self):
        if self.storage is not None:
            self.storage.close()

    # ------------------------------------------------------------------ basics
    @staticmethod
    def time(message):
        time = message.get('time')
        if type(time) is not int or not 0 <= time < 2**63:
            raise ValueError('invalid event time')
        return time

    @property
    def state_dir(self):
        return None if self.storage is None else self.storage.state_dir

    def _budget(self):
        return 256 * 1024 + 4096 * (self.capacity + 2 * self.replay_capacity)

    def apply(self, message):
        if not isinstance(message, dict):
            raise ValueError('expected request object')
        op = message.get('op')
        if self.persistent and self._plain_mode():
            if op in _PLAIN_WRITE_OPS:
                return self._plain_write(op, message)
            if op in _PLAIN_READ_OPS:
                self._require_active()
                return self._plain_read(op, message)
        with self.commit_lock:
            return self._apply_legacy(message)

    def _plain_mode(self):
        """Whether this persistent instance uses the plain single-instance
        group-commit path (attachments, retention erasure and handoff traffic
        keep the legacy serialised flow)."""
        return not self.retention_erase and not self.attachments_mode \
            and not self.standby and not self.promoted \
            and self.handoff_target is None

    def _apply_legacy(self, message):
        op = message.get('op')
        if self.persistent and op in ('prepare_handoff', 'handoff_status',
                                      'promote'):
            if self.retention_erase:
                raise ValueError(
                    'retention erase mode is single-instance only')
            if self.attachments_mode:
                raise ValueError(
                    'attachment mode is single-instance only')
            return self.handoff(op, message)
        if self.promoted:
            # The handoff completed: this instance now forwards its own
            # connections to the promoted standby, so both paths observe the
            # same active queue and publish sequence.
            return self._proxy(message)
        with self.lock:
            if op == 'drain':
                self._require_active()
                return self.drain()
            if self.persistent and op == 'redact':
                if not self.retention_erase:
                    # Directories that were never enabled keep the original
                    # operation surface.
                    raise ValueError('unknown operation')
                self._require_active()
                return self.redact(message)
            if self.persistent and op == 'replay':
                self._require_active()
                return self.replay_events(message)
            if self.persistent and op == 'ack':
                self._require_active()
                return self.ack(message)
            if self.persistent and op in ('open_report', 'read_report',
                                          'close_report'):
                self._require_active()
                return self.report(op, message)
            if self.persistent and op in (
                    'begin_attachment', 'put_attachment',
                    'commit_attachment', 'cancel_attachment',
                    'read_attachment', 'repair_chunk'):
                if not self.attachments_mode:
                    # Directories that never enabled the mode keep the
                    # original operation surface.
                    raise ValueError('unknown operation')
                self._require_active()
                return self.attachment(op, message)
            producer = message.get('producer')
            if not isinstance(producer, str) \
                    or producer not in self.watermarks:
                raise ValueError('unknown producer')
            if op in ('suspend', 'resume'):
                self._require_active()
                return self.change(op, producer, message)
            if producer in self.suspended:
                raise ValueError('producer suspended')
            time = self.time(message)
            if op == 'watermark':
                self._require_active()
                if time < self.watermarks[producer]:
                    raise ValueError('watermark regressed')
                self.watermarks[producer] = time
                if self.persistent:
                    self.storage.append({'kind': 'watermark',
                                         'producer': producer, 'time': time})
                    self._after_commit()
            elif op == 'offer':
                self._require_active()
                return self.offer(producer, time, message)
            else:
                raise ValueError('unknown operation')
            return {'watermark': time}

    def _require_active(self):
        if self.role != 'active':
            raise ValueError('standby inactive')

    # ------------------------------------------------- plain group-commit core
    def _committed_tail(self):
        """Highest sequence durably committed (0 before any publish).

        Reads and the out-of-range ``ack`` rejection judge against this
        committed tip, never against a batch that is still in flight, so they
        keep answering from the last committed state while storage is stalled.
        """
        with self.lock:
            return self.next_seq - 1

    def _plain_read(self, op, message):
        with self.lock:
            if op == 'replay':
                return self.replay_events(message)
            # read_report only: open/close are writes handled by the batch.
            return self.report(op, message)

    def _plain_write(self, op, message):
        """Run one plain-instance write through the group-commit pipeline.

        Validation failures are answered immediately with no side effect.
        Successful staging joins a shared batch; one fsync durably commits
        every staged record atomically, and the batch's shadow state is
        published only after that.  A storage failure rolls the journal back
        to its last committed prefix, discards the shadow and answers every
        member ``storage unavailable`` on its original connection.
        """
        self._require_active()
        if op == 'ack':
            # An ``ack`` beyond the committed tip is refused from the
            # committed state alone -- even while another connection's
            # publishing batch already contains that sequence -- and must
            # never wait on the stalled writer.
            through = message.get('through')
            if type(through) is not int or isinstance(through, bool) \
                    or through < 0 or through > self._committed_tail():
                if type(through) is int and not isinstance(through, bool) \
                        and through > self._committed_tail():
                    raise ValueError('ack beyond committed sequence')
                raise ValueError('through must be between 0 and the last '
                                 'published sequence')
        with self.commit_cv:
            while True:
                current = self.commit_group
                if current is None or current.sealed:
                    # At most one batch is in flight at a time.  Wait on the
                    # exact batch object's completion rather than polling the
                    # shared reference, so a spurious wakeup between the
                    # publish and the reference swap cannot snapshot a stale
                    # frontier and build a shadow on out-of-date committed
                    # state.
                    if current is not None:
                        while not current.done:
                            self.commit_cv.wait()
                        # Another writer may already have opened the next
                        # batch during the notify burst; re-evaluate rather
                        # than acting on the now-completed object.
                        continue
                    # Stage the leader's own request before opening the
                    # batch, so an invalid leader request never creates an
                    # empty group that other writers could join.
                    shadow = self._snapshot_shadow()
                    try:
                        record, reply = self._stage_plain(op, message,
                                                          shadow)
                    except ValueError:
                        self.commit_cv.notify_all()
                        raise
                    group = self._CommitGroup(shadow)
                    self.commit_group = group
                    leader = True
                    slot = {'record': record, 'reply': reply,
                            'error': None}
                    group.members.append(slot)
                    self.commit_cv.notify_all()
                    break
                # An open, unsealed batch: join its shadow directly.
                group = current
                leader = False
                slot = {'record': None, 'reply': None, 'error': None}
                group.members.append(slot)
                try:
                    record, reply = self._stage_plain(
                        op, message, group.shadow)
                except ValueError:
                    group.members.pop()
                    # An invalid request adds no member; if it was the only
                    # reason the leader's quiet window was open, sealing now
                    # lets the valid batch proceed without waiting out the
                    # full grace period.
                    if not group.members:
                        group.sealed = True
                    self.commit_cv.notify_all()
                    raise
                slot['record'] = record
                slot['reply'] = reply
                self.commit_cv.notify_all()
                break
            if not leader:
                # Wait until the whole durability cycle (including the
                # fsync) finishes, never merely until the batch is sealed.
                while not group.done:
                    self.commit_cv.wait()
                if slot['error'] is not None:
                    raise slot['error']
                return slot['reply']
        # Leader path: the condition variable is released while the disk is
        # being waited on, so reads and newcomers never block on the fsync.
        self._collect_group(group)
        self._commit_group(group)
        if slot['error'] is not None:
            raise slot['error']
        return slot['reply']

    def _collect_group(self, group):
        """Gather concurrently arriving writers into the leader's batch.

        The quiet period resets whenever a new member joins, bounded by an
        overall grace cap so a lone writer is never delayed significantly.
        """
        deadline = time.monotonic() + _GROUP_GRACE
        with self.commit_cv:
            quiet = None
            while True:
                now = time.monotonic()
                if now >= deadline:
                    break
                timeout = deadline - now
                if quiet is not None:
                    timeout = min(timeout, max(0.0, quiet - now))
                joined = len(group.members)
                self.commit_cv.wait(timeout=timeout)
                now = time.monotonic()
                if len(group.members) != joined:
                    quiet = now + _GROUP_QUIET
                elif quiet is not None and now >= quiet:
                    break
            group.sealed = True
            self.commit_cv.notify_all()

    def _commit_group(self, group):
        """Durably commit one sealed batch and publish or roll it back."""
        records = [member['record'] for member in group.members
                   if member['record'] is not None]
        with self.commit_cv:
            group.in_flight = True
        try:
            if records:
                self.storage.commit_group(
                    records, lambda shadow=group.shadow: self._snapshot(shadow))
        except OSError as error:
            # Temporary storage failure: the journal is back at its last
            # committed prefix and no shadow state is published, so the
            # failed batch leaves no business side effect and survives a
            # hard exit as never having happened.
            unavailable = StorageUnavailable(error)
            with self.commit_cv:
                group.in_flight = False
                group.done = True
                for member in group.members:
                    member['error'] = unavailable
                self.commit_group = None
                self.commit_cv.notify_all()
            return
        with self.lock:
            self._publish_shadow(group.shadow)
        with self.commit_cv:
            group.in_flight = False
            group.done = True
            self.commit_group = None
            self.commit_cv.notify_all()

    class _CommitGroup:
        """One in-flight durability batch and its private working state."""

        __slots__ = ('shadow', 'members', 'sealed', 'in_flight', 'done')

        def __init__(self, shadow):
            self.shadow = shadow
            self.members = []
            self.sealed = False
            self.in_flight = False
            self.done = False

    # ------------------------------------------------------------- shadow state
    def _snapshot_shadow(self):
        """Copy every mutable piece of the committed plain state.

        The copy is deep enough for the supported plain operations: they
        replace containers wholesale on publish rather than mutating nested
        event dictionaries in place, so shallow-copying those dicts is safe.
        """
        with self.lock:
            return _Shadow(
                producers=self.producers,
                capacity=self.capacity,
                replay_capacity=self.replay_capacity,
                watermarks=dict(self.watermarks),
                suspended=set(self.suspended),
                frontier=self.frontier,
                generation=self.generation,
                arrival=next_arrival(self.queue),
                queue=[entry for entry in self.queue],
                replay=dict(self.replay),
                next_seq=self.next_seq,
                acked_through=self.acked_through,
                reports={report_id: {
                    'first': report['first'], 'last': report['last'],
                    'closed': report['closed'],
                    'events': dict(report['events'])}
                    for report_id, report in self.reports.items()},
                next_report_id=self.next_report_id,
                serials=dict(self.serials))

    def _publish_shadow(self, shadow):
        """Atomically install a successfully committed batch's state."""
        self.watermarks = dict(shadow.watermarks)
        self.suspended = set(shadow.suspended)
        self.frontier = shadow.frontier
        self.generation = shadow.generation
        self.arrival = itertools.count(shadow.arrival)
        self.queue = [entry for entry in shadow.queue]
        heapq.heapify(self.queue)
        self.replay = dict(shadow.replay)
        self.next_seq = shadow.next_seq
        self.acked_through = shadow.acked_through
        self.reports = {report_id: {
            'first': report['first'], 'last': report['last'],
            'closed': report['closed'],
            'events': dict(report['events'])}
            for report_id, report in shadow.reports.items()}
        self.next_report_id = shadow.next_report_id
        self.serials = dict(shadow.serials)

    def _stage_plain(self, op, message, shadow):
        """Validate and stage one write on a batch shadow.

        Returns ``(record, reply)`` where ``record`` is the journal record to
        persist (``None`` for a no-op write that needs no durability) and
        ``reply`` is the acknowledgement to return after the batch commits.
        Raises ``ValueError`` for an illegal request, in which case nothing
        is staged.
        """
        if op == 'drain':
            return self._stage_drain(message, shadow)
        if op == 'ack':
            return self._stage_ack(message, shadow)
        if op == 'open_report':
            return self._stage_open_report(shadow)
        if op == 'close_report':
            return self._stage_close_report(message, shadow)
        producer = message.get('producer')
        if not isinstance(producer, str) \
                or producer not in shadow.watermarks:
            raise ValueError('unknown producer')
        if op in ('suspend', 'resume'):
            return self._stage_change(op, producer, message, shadow)
        if producer in shadow.suspended:
            raise ValueError('producer suspended')
        event_time = self.time(message)
        if op == 'watermark':
            if event_time < shadow.watermarks[producer]:
                raise ValueError('watermark regressed')
            shadow.watermarks[producer] = event_time
            return ({'kind': 'watermark', 'producer': producer,
                     'time': event_time}, {'watermark': event_time})
        if op == 'offer':
            return self._stage_offer(producer, event_time, message, shadow)
        raise ValueError('unknown operation')

    def _stage_offer(self, producer, event_time, message, shadow):
        value = message.get('value')
        serial = message.get('serial')
        if serial is not None:
            if type(serial) is not int or isinstance(serial, bool) \
                    or not 1 <= serial < 2**63:
                raise ValueError('invalid offer serial')
            last = shadow.serials.get(producer)
            if last is not None:
                last_serial, last_time, last_value, last_reply = last
                if serial == last_serial:
                    # Serial checks outrank watermark and capacity checks:
                    # a faithful retry always returns the original receipt
                    # without enqueueing again, a conflicting reuse errors.
                    if event_time == last_time and value == last_value:
                        return None, dict(last_reply)
                    raise ValueError('offer serial conflict')
                if serial < last_serial:
                    raise ValueError('stale offer serial')
        if event_time <= max(shadow.frontier,
                             shadow.watermarks[producer]):
            raise ValueError('event arrived after its watermark')
        if not isinstance(value, str) or len(value) > 128:
            raise ValueError('expected a short event value')
        if len(shadow.queue) >= shadow.capacity:
            raise ValueError('holdback queue full')
        order = shadow.arrival
        shadow.arrival += 1
        heapq.heappush(shadow.queue,
                       (event_time, order, producer, value))
        reply = {'queued': len(shadow.queue)}
        record = {'kind': 'offer', 'producer': producer,
                  'time': event_time, 'value': value, 'order': order}
        if serial is not None:
            record['serial'] = serial
            shadow.serials[producer] = (serial, event_time, value, reply)
        return record, reply

    def _stage_change(self, op, producer, message, shadow):
        generation = message.get('generation')
        if type(generation) is not int or generation != shadow.generation:
            raise ValueError('stale membership generation')
        if op == 'suspend':
            if producer in shadow.suspended:
                raise ValueError('producer already suspended')
            shadow.suspended.add(producer)
            record = {'kind': 'suspend', 'producer': producer}
        else:
            event_time = self.time(message)
            if producer not in shadow.suspended or \
                    event_time < max(shadow.frontier,
                                     shadow.watermarks[producer]):
                raise ValueError(
                    'resume requires a suspended producer at or beyond '
                    'frontier')
            shadow.suspended.remove(producer)
            shadow.watermarks[producer] = event_time
            record = {'kind': 'resume', 'producer': producer,
                      'time': event_time}
        shadow.generation += 1
        record['generation'] = shadow.generation
        return record, {'generation': shadow.generation}

    def _active_limit_shadow(self, shadow):
        active = [time for producer, time in shadow.watermarks.items()
                  if producer not in shadow.suspended]
        if not active:
            return None
        return max(shadow.frontier, min(active))

    def _stage_drain(self, message, shadow):
        limit = self._active_limit_shadow(shadow)
        published = []
        blocked_time = None
        index = 0
        while index < len(shadow.queue):
            group_time = shadow.queue[index][0]
            group = []
            while index < len(shadow.queue) \
                    and shadow.queue[index][0] == group_time:
                group.append(shadow.queue[index])
                index += 1
            if limit is None or group_time > limit:
                blocked_time = group_time
                break
            if len(shadow.replay) + len(group) > shadow.replay_capacity:
                if not self._evict_shadow_for(len(group), shadow):
                    blocked_time = group_time
                    break
            for event_time, order, producer, value in group:
                seq = shadow.next_seq
                shadow.next_seq += 1
                event = {'seq': seq, 'time': event_time,
                         'producer': producer, 'value': value}
                shadow.replay[seq] = event
                published.append((seq, event_time, order, producer, value))
        if published:
            order_keys = [item[2] for item in published]
            shadow.queue = [entry for entry in shadow.queue
                            if entry[1] not in order_keys]
            heapq.heapify(shadow.queue)
        if blocked_time is not None:
            shadow.frontier = max(shadow.frontier, blocked_time - 1)
        elif limit is not None:
            shadow.frontier = limit
        if not published and limit is None:
            # Every producer suspended: the frontier cannot move and there
            # is nothing to persist.
            return None, {'frontier': shadow.frontier, 'events': []}
        journal_events = []
        reply_events = []
        for seq, event_time, order, producer, value in published:
            event = {'seq': seq, 'time': event_time,
                     'producer': producer, 'value': value}
            reply_events.append(dict(event))
            recorded = dict(event)
            recorded['order'] = order
            journal_events.append(recorded)
        # A drain that moves only the frontier still journals the move so a
        # reopen restores it; only the all-suspended no-op stays unjournaled.
        return ({'kind': 'drain', 'frontier': shadow.frontier,
                 'events': journal_events},
                {'frontier': shadow.frontier, 'events': reply_events})

    def _evict_shadow_for(self, needed, shadow):
        """Evict the earliest acked shadow replay events for ``needed`` slots."""
        slots = shadow.replay_capacity - len(shadow.replay)
        while slots < needed:
            candidate = None
            for seq in shadow.replay:
                if seq <= shadow.acked_through and \
                        (candidate is None or seq < candidate):
                    candidate = seq
            if candidate is None:
                return False
            del shadow.replay[candidate]
            slots += 1
        return True

    def _stage_ack(self, message, shadow):
        through = message.get('through')
        # Range was already validated against the committed tip by the
        # caller; only a genuine advance changes the shadow.
        if through > shadow.acked_through:
            shadow.acked_through = through
            return {'kind': 'ack', 'through': through}, {'acked': through}
        return None, {'acked': shadow.acked_through}

    def _stage_open_report(self, shadow):
        if shadow.reports and not all(report['closed']
                                      for report in shadow.reports.values()):
            raise ValueError('a report is already open')
        report_id = shadow.next_report_id
        shadow.next_report_id += 1
        if shadow.replay:
            first = min(shadow.replay)
            last = max(shadow.replay)
        else:
            first, last = 0, -1
        shadow.reports[report_id] = {
            'first': first, 'last': last, 'closed': False,
            'events': {seq: dict(event)
                       for seq, event in shadow.replay.items()}}
        return ({'kind': 'open_report', 'id': report_id,
                 'first': first, 'last': last},
                {'report_id': report_id, 'first': first, 'last': last})

    def _stage_close_report(self, message, shadow):
        report_id = message.get('report_id')
        if type(report_id) is not int or isinstance(report_id, bool):
            raise ValueError('invalid report id')
        report = shadow.reports.get(report_id)
        if report is None:
            raise ValueError('unknown report id')
        if report['closed']:
            raise ValueError('report already closed')
        report['closed'] = True
        return ({'kind': 'close_report', 'id': report_id},
                {'closed': report_id})

    def change(self, op, producer, message):
        generation = message.get('generation')
        if type(generation) is not int or generation != self.generation:
            raise ValueError('stale membership generation')
        if op == 'suspend':
            if producer in self.suspended:
                raise ValueError('producer already suspended')
            self.suspended.add(producer)
            record = {'kind': 'suspend', 'producer': producer}
        else:
            time = self.time(message)
            if producer not in self.suspended or \
                    time < max(self.frontier, self.watermarks[producer]):
                raise ValueError(
                    'resume requires a suspended producer at or beyond '
                    'frontier')
            self.suspended.remove(producer)
            self.watermarks[producer] = time
            record = {'kind': 'resume', 'producer': producer, 'time': time}
        self.generation += 1
        record['generation'] = self.generation
        if self.persistent:
            self.storage.append(record)
            self._after_commit()
        return {'generation': self.generation}

    def offer(self, producer, time, message):
        value = message.get('value')
        serial = message.get('serial')
        if self.retention_erase and \
                time <= self.redactions.get(producer, -1):
            # The erasure boundary check outranks serial deduplication,
            # watermark and capacity: any legal offer whose event time falls
            # inside the erased range is refused and never consumes a serial.
            raise ValueError('retention erased')
        if serial is not None:
            if type(serial) is not int or not 1 <= serial < 2**63:
                raise ValueError('invalid offer serial')
            last = self.serials.get(producer)
            if last is not None:
                last_serial, last_time, last_value, reply = last
                if serial == last_serial:
                    # Serial checks come before watermark and capacity
                    # checks: a faithful retry always returns the original
                    # acknowledgement, a conflicting reuse is an error.
                    if time == last_time and value == last_value:
                        return dict(reply)
                    raise ValueError('offer serial conflict')
                if serial < last_serial:
                    raise ValueError('stale offer serial')
        if time <= max(self.frontier, self.watermarks[producer]):
            raise ValueError('event arrived after its watermark')
        if not isinstance(value, str) or len(value) > 128:
            raise ValueError('expected a short event value')
        if len(self.queue) >= self.capacity:
            raise ValueError('holdback queue full')
        order = next(self.arrival)
        heapq.heappush(self.queue, (time, order, producer, value))
        reply = {'queued': len(self.queue)}
        if self.persistent:
            record = {'kind': 'offer', 'producer': producer,
                      'time': time, 'value': value, 'order': order}
            if serial is not None:
                record['serial'] = serial
                self.serials[producer] = (serial, time, value, reply)
            self.storage.append(record)
            self._after_commit()
        return reply

    # ------------------------------------------------------------ attachments
    def attachment(self, op, message):
        if op == 'read_attachment':
            return self.read_attachment(message)
        producer = message.get('producer')
        if not isinstance(producer, str) or producer not in self.watermarks:
            raise ValueError('unknown producer')
        if op == 'begin_attachment':
            if producer in self.suspended:
                raise ValueError('producer suspended')
            return self.begin_attachment(producer, message)
        # Upload, commit and cancel only locate an existing reservation by
        # (producer, id); they stay legal while the producer is suspended
        # or its watermark has moved past the reservation's event time.
        if op == 'put_attachment':
            return self.put_attachment(producer, message)
        if op == 'repair_chunk':
            return self.repair_chunk(producer, message)
        if op == 'commit_attachment':
            return self.commit_attachment(producer, message)
        if op == 'cancel_attachment':
            return self.cancel_attachment(producer, message)
        raise ValueError('unknown operation')

    @staticmethod
    def _attachment_id(message):
        attachment_id = message.get('id')
        if type(attachment_id) is not int or isinstance(attachment_id, bool) \
                or not 1 <= attachment_id < 2**63:
            raise ValueError('invalid attachment id')
        return attachment_id

    def begin_attachment(self, producer, message):
        attachment_id = self._attachment_id(message)
        time = self.time(message)
        size = message.get('bytes')
        if type(size) is not int or isinstance(size, bool) \
                or not 1 <= size <= _ATTACHMENT_QUOTA:
            raise ValueError('invalid attachment bytes')
        existing = self.attachments.get((producer, attachment_id))
        if existing is not None:
            # While the reservation is retained, a faithful retry returns
            # the original reply before any other check; changing the
            # parameters of the same id is a conflict.
            if existing['time'] == time and existing['bytes'] == size:
                return {'id': attachment_id}
            raise ValueError('attachment id conflict')
        last = self.attachment_last.get(producer, 0)
        if attachment_id < last:
            raise ValueError('stale attachment id')
        if attachment_id == last:
            # The reservation was released; its id stays consumed.
            raise ValueError('attachment id conflict')
        # A new reservation obeys the original offer limits.
        if time <= max(self.frontier, self.watermarks[producer]):
            raise ValueError('event arrived after its watermark')
        if len(self.queue) >= self.capacity:
            raise ValueError('holdback queue full')
        if self._attachment_bytes + size > _ATTACHMENT_QUOTA:
            raise ValueError('attachment quota exhausted')
        order = next(self.arrival)
        attachment = {'producer': producer, 'id': attachment_id,
                      'time': time, 'bytes': size, 'order': order,
                      'committed': False, 'seq': None, 'chunks': {},
                      # index -> SHA-256 hex of the chunk's first
                      # confirmed original bytes.  Present only for
                      # chunks first confirmed by the credential-aware
                      # code; pre-upgrade chunks stay absent (legacy).
                      'creds': {}}
        self.attachments[(producer, attachment_id)] = attachment
        self.attachment_last[producer] = attachment_id
        self._attachment_bytes += size
        heapq.heappush(self.queue,
                       (time, order, producer, _AttachmentRef(attachment_id)))
        self.storage.append({'kind': 'attach_begin', 'producer': producer,
                             'id': attachment_id, 'time': time,
                             'bytes': size, 'order': order})
        self._after_commit()
        return {'id': attachment_id}

    def put_attachment(self, producer, message):
        attachment_id = self._attachment_id(message)
        attachment = self.attachments.get((producer, attachment_id))
        if attachment is None:
            raise ValueError('unknown attachment')
        index = message.get('index')
        if type(index) is not int or isinstance(index, bool) \
                or not 0 <= index < _attachment_chunks(attachment['bytes']):
            raise ValueError('attachment chunk out of range')
        data = message.get('data')
        if not isinstance(data, str):
            raise ValueError('invalid attachment chunk')
        try:
            decoded = base64.b64decode(data, validate=True)
        except ValueError:
            raise ValueError('invalid attachment chunk')
        if len(decoded) != _attachment_chunk_length(attachment['bytes'],
                                                    index):
            raise ValueError('invalid attachment chunk')
        if index in attachment['chunks']:
            # A confirmed chunk is immutable -- before and after commit.
            # For credentialed (post-upgrade) chunks the durable original
            # credential is the identity: a faithful retry (even while the
            # disk block is corrupt) returns the receipt, different bytes
            # conflict, and put never repairs the data file.  Credential-
            # less legacy chunks keep the original disk/cache comparison.
            cred = attachment['creds'].get(index)
            if cred is not None:
                if hashlib.sha256(decoded).hexdigest() == cred:
                    return {'stored': index}
                raise ValueError(_ATTACHMENT_CHUNK_CONFLICT)
            if self._chunk_data(attachment, index) == decoded:
                return {'stored': index}
            raise ValueError(_ATTACHMENT_CHUNK_CONFLICT)
        # The chunk bytes are fsynced before the confirmation (and its
        # original-content credential) is journaled, so a hard exit keeps
        # either the whole request or none of it.
        credential = hashlib.sha256(decoded).hexdigest()
        self._write_chunk(attachment, index, decoded)
        attachment['chunks'][index] = decoded
        attachment['creds'][index] = credential
        self.storage.append({'kind': 'attach_put', 'producer': producer,
                             'id': attachment_id, 'index': index,
                             'cred': credential})
        self._after_commit()
        return {'stored': index}

    def commit_attachment(self, producer, message):
        attachment_id = self._attachment_id(message)
        attachment = self.attachments.get((producer, attachment_id))
        if attachment is None:
            raise ValueError('unknown attachment')
        if attachment['committed']:
            return {'committed': attachment_id}
        if len(attachment['chunks']) < _attachment_chunks(
                attachment['bytes']):
            raise ValueError('attachment incomplete')
        attachment['committed'] = True
        self.storage.append({'kind': 'attach_commit', 'producer': producer,
                             'id': attachment_id})
        self._after_commit()
        return {'committed': attachment_id}

    def cancel_attachment(self, producer, message):
        attachment_id = self._attachment_id(message)
        attachment = self.attachments.get((producer, attachment_id))
        if attachment is None:
            raise ValueError('unknown attachment')
        if attachment['committed']:
            raise ValueError('attachment already committed')
        self.queue = [entry for entry in self.queue
                      if entry[1] != attachment['order']]
        heapq.heapify(self.queue)
        self._detach_attachment(attachment)
        self.storage.append({'kind': 'attach_cancel', 'producer': producer,
                             'id': attachment_id})
        self._after_commit()
        self._remove_attachment_file(attachment['order'])
        return {'canceled': attachment_id}

    def read_attachment(self, message):
        seq = message.get('seq')
        if type(seq) is not int or isinstance(seq, bool) or seq < 1:
            raise ValueError('invalid attachment seq')
        offset = message.get('offset')
        if type(offset) is not int or isinstance(offset, bool) or offset < 0:
            raise ValueError('invalid attachment offset')
        length = message.get('length')
        if type(length) is not int or isinstance(length, bool) \
                or not 1 <= length <= _ATTACHMENT_CHUNK:
            raise ValueError('invalid attachment length')
        report_id = message.get('report_id')
        if report_id is None:
            event = self.replay.get(seq)
        else:
            if type(report_id) is not int or isinstance(report_id, bool):
                raise ValueError('invalid report id')
            report = self.reports.get(report_id)
            if report is None:
                raise ValueError('unknown report id')
            if report['closed']:
                raise ValueError('report already closed')
            event = report['events'].get(seq)
        if event is None or 'attachment' not in event:
            raise ValueError('attachment unavailable')
        attachment = self.attachments.get(
            (event['producer'], event['attachment']))
        if attachment is None:
            raise ValueError('attachment unavailable')
        if offset > attachment['bytes'] \
                or length > attachment['bytes'] - offset:
            raise ValueError('attachment read out of range')
        data = bytearray()
        position = offset
        remaining = length
        while remaining:
            index, within = divmod(position, _ATTACHMENT_CHUNK)
            piece = self._attachment_chunk_for_read(attachment, index)
            piece = piece[within:within + remaining]
            data += piece
            position += len(piece)
            remaining -= len(piece)
        return {'data': base64.b64encode(bytes(data)).decode('ascii')}

    def repair_chunk(self, producer, message):
        """Point-in-place restoration of one confirmed attachment block.

        The request carries the original block bytes with the same
        index/length/Base64 rules as ``put_attachment``.  Only a
        credentialed, already-confirmed chunk whose attachment still has
        a live reference (pending slot, online replay position or open
        report) is eligible.  The supplied bytes must match the
        credential minted at the chunk's first confirmation; the block
        is then overwritten in place and fsynced before the receipt is
        returned.  Repair never changes attachment identity, sequence
        positions, reports or quota, and credential-less legacy chunks
        can neither be repaired nor gain a credential this way.
        """
        attachment_id = self._attachment_id(message)
        index = message.get('index')
        if type(index) is not int or isinstance(index, bool):
            raise ValueError('attachment chunk out of range')
        attachment = self.attachments.get((producer, attachment_id))
        if attachment is None:
            # A released/unknown reservation (its last reference is gone)
            # is a repair eligibility failure, not the upload surface's
            # "unknown attachment".
            raise ValueError(_ATTACHMENT_REPAIR_UNAVAILABLE)
        if not 0 <= index < _attachment_chunks(attachment['bytes']):
            raise ValueError('attachment chunk out of range')
        data = message.get('data')
        if not isinstance(data, str):
            raise ValueError('invalid attachment chunk')
        try:
            decoded = base64.b64decode(data, validate=True)
        except ValueError:
            raise ValueError('invalid attachment chunk')
        if len(decoded) != _attachment_chunk_length(attachment['bytes'],
                                                    index):
            raise ValueError('invalid attachment chunk')
        credential = attachment['creds'].get(index)
        if credential is None or index not in attachment['chunks'] \
                or not self._attachment_referenced(attachment):
            raise ValueError(_ATTACHMENT_REPAIR_UNAVAILABLE)
        if hashlib.sha256(decoded).hexdigest() != credential:
            # The operator's block is not the one originally confirmed;
            # never overwrite anything with unverified bytes.
            raise ValueError(_ATTACHMENT_CHUNK_CONFLICT)
        # Single full-chunk pwrite over the damaged region plus fsync is
        # the repair commit point.  A kill before the reply leaves the
        # file either fully restored (the write landed) or still
        # verifiably corrupt, in which case the same original retry is
        # accepted again.
        self._write_chunk(attachment, index, decoded)
        self._verified_chunk_data(attachment, index)
        attachment['chunks'][index] = decoded
        return {'repaired': index}

    def _attachment_chunk_for_read(self, attachment, index):
        """Bytes for one read-touched chunk.

        Credentialed chunks are always re-read from disk and checked
        against their durable original credential, so an external same
        length mutation is caught even after an earlier successful read
        populated the in-memory cache.  Credential-less pre-upgrade
        chunks keep the legacy lazy disk/cache read exactly.
        """
        if attachment['creds'].get(index) is None:
            return self._chunk_data(attachment, index)
        return self._verified_chunk_data(attachment, index)

    def _verified_chunk_data(self, attachment, index):
        """Read one protected chunk from disk and prove it is original.

        Raises ``ValueError('attachment corrupt')`` for a missing data
        file, a short read or any content whose SHA-256 differs from the
        credential recorded at first confirmation.
        """
        credential = attachment['creds'][index]
        length = _attachment_chunk_length(attachment['bytes'], index)
        path = self._attachment_path(attachment['order'])
        try:
            descriptor = os.open(path, os.O_RDONLY)
            try:
                data = os.pread(descriptor, length,
                                index * _ATTACHMENT_CHUNK)
            finally:
                os.close(descriptor)
        except OSError as error:
            raise ValueError(_ATTACHMENT_CORRUPT) from error
        if len(data) != length \
                or hashlib.sha256(data).hexdigest() != credential:
            raise ValueError(_ATTACHMENT_CORRUPT)
        return data

    def _assert_crossed_attachments_intact(self, old_through, through):
        """Audit gate for an advancing ``ack``.

        Every attachment event at a sequence position newly crossed by
        the advance is checked block by block against its credentials;
        any corrupt protected chunk rejects the whole advance so the
        progress marker does not move by even one position.  Chunks the
        auditor never read are verified here as well.
        """
        for seq in range(old_through + 1, through + 1):
            event = self.replay.get(seq)
            if event is None or 'attachment' not in event:
                continue
            attachment = self.attachments.get(
                (event['producer'], event['attachment']))
            if attachment is None:
                continue
            for index in sorted(attachment['creds']):
                self._verified_chunk_data(attachment, index)

    def _group_waits_on_attachment(self, group):
        """Whether a same-time group contains an uncommitted attachment."""
        for _time, _order, producer, value in group:
            if isinstance(value, _AttachmentRef):
                attachment = self.attachments.get((producer, value.id))
                if attachment is not None and not attachment['committed']:
                    return True
        return False

    def _published_event(self, seq, time, producer, value):
        """Public/persisted shape of one published queue entry."""
        if isinstance(value, _AttachmentRef):
            attachment = self.attachments[(producer, value.id)]
            return {'seq': seq, 'time': time, 'producer': producer,
                    'attachment': attachment['id'],
                    'bytes': attachment['bytes']}
        return _event_dict(seq, time, producer, value)

    def _attachment_referenced(self, attachment):
        """Whether a pending slot, the replay window or an open report
        still needs the reservation's data and quota."""
        seq = attachment['seq']
        if seq is None:
            return True  # pending queue slot
        if seq in self.replay:
            return True
        return any(not report['closed'] and seq in report['events']
                   for report in self.reports.values())

    def _detach_attachment(self, attachment):
        """Forget a reservation and refund its quota; returns the data
        file path for the caller to unlink after the journal commit."""
        del self.attachments[(attachment['producer'], attachment['id'])]
        self._attachment_bytes -= attachment['bytes']
        return self._attachment_path(attachment['order'])

    def _attachment_file_name(self, order):
        return '%s%d' % (_ATTACHMENT_FILE_PREFIX, order)

    def _attachment_path(self, order):
        return os.path.join(self.storage.state_dir,
                            self._attachment_file_name(order))

    def _write_chunk(self, attachment, index, data):
        path = self._attachment_path(attachment['order'])
        created = not os.path.exists(path)
        descriptor = os.open(path, os.O_WRONLY | os.O_CREAT, 0o644)
        try:
            os.pwrite(descriptor, data, index * _ATTACHMENT_CHUNK)
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
        if created:
            self.storage.fsync_directory()

    def _chunk_data(self, attachment, index):
        """Confirmed chunk bytes, read back from the data file if needed."""
        data = attachment['chunks'][index]
        if data is None:
            path = self._attachment_path(attachment['order'])
            length = _attachment_chunk_length(attachment['bytes'], index)
            try:
                descriptor = os.open(path, os.O_RDONLY)
                try:
                    data = os.pread(descriptor, length,
                                    index * _ATTACHMENT_CHUNK)
                finally:
                    os.close(descriptor)
            except OSError as error:
                raise ValueError('corrupt state directory') from error
            if len(data) != length:
                raise ValueError('corrupt state directory')
            attachment['chunks'][index] = data
        return data

    def _remove_attachment_file(self, order):
        self._remove_file(self._attachment_path(order))

    @staticmethod
    def _remove_file(path):
        try:
            os.unlink(path)
        except OSError:
            pass

    def _reconcile_attachments(self):
        """Release reservations no live reference still needs.

        Runs before the reopened instance accepts clients: references are
        the pending queue slot, the online replay window and open reports.
        Data files of forgotten reservations (e.g. an unlink lost to a
        hard exit) are removed so the directory is back within its budget.
        """
        for key, attachment in list(self.attachments.items()):
            if not self._attachment_referenced(attachment):
                del self.attachments[key]
                self._remove_attachment_file(attachment['order'])
        self._attachment_bytes = sum(
            attachment['bytes'] for attachment in self.attachments.values())
        keep = {self._attachment_file_name(attachment['order'])
                for attachment in self.attachments.values()}
        for name in os.listdir(self.storage.state_dir):
            if name.startswith(_ATTACHMENT_FILE_PREFIX) and name not in keep:
                self._remove_file(os.path.join(self.storage.state_dir, name))

    # -------------------------------------------------------------- redaction
    def redact(self, message):
        """Advance one producer's erase boundary and wipe matching bodies.

        The boundary is inclusive over event time (``time <= through``), is
        per producer and never moves backwards.  Validation happens before
        any state change so an illegal request has no side effect.  The
        actual erasure is committed by atomically replacing the journal with a
        snapshot that contains only redacted placeholders; the rename is the
        single commit point and the reply is only sent after every file in
        the directory is clean.
        """
        producer = message.get('producer')
        if not isinstance(producer, str) or producer not in self.watermarks:
            raise ValueError('unknown producer')
        through = message.get('through')
        if type(through) is not int or isinstance(through, bool) \
                or not 0 <= through < 2**63:
            raise ValueError('invalid redaction through')
        current = self.redactions.get(producer)
        if current is not None and through <= current:
            # A repeated or smaller legal request (including a retry after a
            # lost reply) observes the committed boundary without rewriting.
            return {'redacted_through': current}
        boundary = through if current is None else max(current, through)
        self.redactions[producer] = boundary
        self._scrub_producer(producer, boundary)
        # Whole-state rewrite: the new journal has no erased payload anywhere
        # (queue, replay window, open and closed reports, serial receipts),
        # and the atomic replace unlinks every older journal/temp copy.
        self.storage.rewrite_snapshot(self._snapshot())
        self._erase_marker_durable = True
        return {'redacted_through': boundary}

    def _scrub_producer(self, producer, through):
        """Replace erased payloads with placeholders without touching slots.

        Queue entries keep their exact ``(time, order, producer)`` positions
        (and therefore capacity, watermark grouping, arrival tie-breaking and
        seq assignment timing); published and report events keep their
        ``seq``/interval keys.  Only the body bytes are removed.
        """
        self.queue = [
            (time, order, p,
             REDACTED if (p == producer and time <= through
                          and value is not REDACTED) else value)
            for time, order, p, value in self.queue]
        heapq.heapify(self.queue)
        for seq, event in list(self.replay.items()):
            if event.get('producer') == producer \
                    and event['time'] <= through and 'value' in event:
                self.replay[seq] = _event_dict(
                    seq, event['time'], producer, REDACTED)
        for report in self.reports.values():
            events = report['events']
            for seq, event in list(events.items()):
                if event.get('producer') == producer \
                        and event['time'] <= through and 'value' in event:
                    events[seq] = _event_dict(
                        seq, event['time'], producer, REDACTED)
        remembered = self.serials.get(producer)
        if remembered is not None and remembered[1] <= through \
                and remembered[2] is not REDACTED:
            serial, serial_time, _value, reply = remembered
            # Keep the serial floor (and receipt) but drop the remembered
            # body so the snapshot cannot carry it.
            self.serials[producer] = (serial, serial_time, REDACTED, reply)

    # ------------------------------------------------------------------- drain
    def drain(self):
        if not self.persistent:
            active = [time for producer, time in self.watermarks.items()
                      if producer not in self.suspended]
            if active:
                self.frontier = max(self.frontier, min(active))
            events = []
            while self.queue and self.queue[0][0] <= self.frontier:
                time, _, producer, value = heapq.heappop(self.queue)
                events.append({'time': time, 'producer': producer,
                               'value': value})
            return {'frontier': self.frontier, 'events': events}
        return self._drain_persistent()

    def _active_limit(self):
        active = [time for producer, time in self.watermarks.items()
                  if producer not in self.suspended]
        if not active:
            return None
        return max(self.frontier, min(active))

    def _drain_persistent(self):
        limit = self._active_limit()
        published = []
        blocked_time = None
        trash = []
        index = 0
        while index < len(self.queue):
            group_time = self.queue[index][0]
            group = []
            while index < len(self.queue) and \
                    self.queue[index][0] == group_time:
                group.append(self.queue[index])
                index += 1
            if limit is None or group_time > limit:
                blocked_time = group_time
                break
            if self._group_waits_on_attachment(group):
                # An uncommitted attachment holds its whole same-time group
                # (and every later event) back: nothing is published, no
                # replay event is evicted to make room, and the frontier
                # closes just before the group's time.
                blocked_time = group_time
                break
            if len(self.replay) + len(group) > self.replay_capacity:
                if not self._evict_for(len(group), trash):
                    blocked_time = group_time
                    break
            for time, order, producer, value in group:
                seq = self.next_seq
                self.next_seq += 1
                if isinstance(value, _AttachmentRef):
                    self.attachments[(producer, value.id)]['seq'] = seq
                self.replay[seq] = self._published_event(seq, time,
                                                         producer, value)
                published.append((seq, time, order, producer, value))
        if published:
            order_keys = [item[2] for item in published]
            self.queue = [entry for entry in self.queue
                          if entry[1] not in order_keys]
            heapq.heapify(self.queue)
        if blocked_time is not None:
            self.frontier = max(self.frontier, blocked_time - 1)
        elif limit is not None:
            self.frontier = limit
        if published or limit is not None:
            journal_events = []
            for seq, time, order, producer, value in published:
                recorded = self._published_event(seq, time, producer, value)
                recorded['order'] = order
                journal_events.append(recorded)
            self.storage.append({
                'kind': 'drain',
                'frontier': self.frontier,
                'events': journal_events,
            })
            self._after_commit()
        # Data files are unlinked only after the journal commit that
        # released their last reference.
        for path in trash:
            self._remove_file(path)
        events = [self._published_event(seq, time, producer, value)
                  for seq, time, order, producer, value in published]
        return {'frontier': self.frontier, 'events': events}

    def _evict_for(self, needed, trash):
        """Evict the earliest acked replay events until ``needed`` slots free.

        Evicted attachment events whose last reference just disappeared
        are detached and their data files queued in ``trash`` for the
        caller to unlink after the drain commit.
        """
        slots = self.replay_capacity - len(self.replay)
        while slots < needed:
            candidate = None
            for seq in self.replay:
                if seq <= self.acked_through and \
                        (candidate is None or seq < candidate):
                    candidate = seq
            if candidate is None:
                return False
            event = self.replay.pop(candidate)
            if 'attachment' in event:
                attachment = self.attachments.get(
                    (event['producer'], event['attachment']))
                if attachment is not None \
                        and not self._attachment_referenced(attachment):
                    trash.append(self._detach_attachment(attachment))
            slots += 1
        return True

    # ------------------------------------------------------------- replay/acks
    def _replay_window(self):
        if not self.replay:
            return 0, -1
        seqs = self.replay.keys()
        return min(seqs), max(seqs)

    def _page(self, after, limit, window, store):
        first, last = window
        if not isinstance(after, int) or isinstance(after, bool) or after < 0:
            raise ValueError('after must be a non-negative integer')
        if not isinstance(limit, int) or isinstance(limit, bool) \
                or not 1 <= limit <= 128:
            raise ValueError('limit must be between 1 and 128')
        interval = {'first': first, 'last': last}
        if last < first:
            # Empty retained interval: only a request from the start is valid.
            if after != 0:
                raise ValueError('after is beyond the retained interval')
            return dict(interval, events=[])
        if after < first - 1:
            return dict(interval, error='replay gap')
        if after > last:
            raise ValueError('after is beyond the retained interval')
        return dict(interval, events=[
            dict(store[seq]) for seq in sorted(store)
            if seq > after][:limit])

    def replay_events(self, message):
        after = message.get('after')
        limit = message.get('limit')
        return self._page(after, limit, self._replay_window(), self.replay)

    def ack(self, message):
        through = message.get('through')
        if type(through) is not int or isinstance(through, bool) \
                or not 0 <= through <= self.next_seq - 1:
            raise ValueError('through must be between 0 and the last '
                             'published sequence')
        if through > self.acked_through:
            # Before moving the durable progress marker, verify every
            # attachment referenced by a newly crossed online position.
            # A corrupt protected block rejects the entire advance with
            # no state or journal change; already-committed earlier
            # progress is untouched.
            self._assert_crossed_attachments_intact(
                self.acked_through, through)
            self.acked_through = through
            self.storage.append({'kind': 'ack', 'through': through})
            self._after_commit()
        return {'acked': self.acked_through}

    # --------------------------------------------------------------- reports
    def report(self, op, message):
        if op == 'open_report':
            if self.reports and not all(report['closed']
                                        for report in self.reports.values()):
                raise ValueError('a report is already open')
            report_id = self.next_report_id
            self.next_report_id += 1
            first, last = self._replay_window()
            self.reports[report_id] = {
                'first': first,
                'last': last,
                'events': {seq: dict(event)
                           for seq, event in self.replay.items()},
                'closed': False,
            }
            self.storage.append({'kind': 'open_report', 'id': report_id,
                                 'first': first, 'last': last})
            self._after_commit()
            return {'report_id': report_id, 'first': first, 'last': last}
        report_id = message.get('report_id')
        if type(report_id) is not int or isinstance(report_id, bool):
            raise ValueError('invalid report id')
        report = self.reports.get(report_id)
        if report is None:
            raise ValueError('unknown report id')
        if op == 'close_report':
            if report['closed']:
                raise ValueError('report already closed')
            report['closed'] = True
            trash = []
            for attachment in list(self.attachments.values()):
                # A closed report drops its references; reservations no
                # other reference still needs are released with this reply.
                if not self._attachment_referenced(attachment):
                    trash.append(self._detach_attachment(attachment))
            self.storage.append({'kind': 'close_report', 'id': report_id})
            self._after_commit()
            for path in trash:
                self._remove_file(path)
            return {'closed': report_id}
        if report['closed']:
            raise ValueError('report already closed')
        return self._page(message.get('after'), message.get('limit'),
                          (report['first'], report['last']),
                          report['events'])

    # --------------------------------------------------------------- handoff
    def handoff(self, op, message):
        if op == 'prepare_handoff':
            if self.standby:
                raise ValueError('standby inactive')
            if self.promoted:
                return {'preparing': True}
            port = message.get('port')
            if type(port) is not int or not 1 <= port <= 65535:
                raise ValueError('invalid standby port')
            if self.handoff_target is not None \
                    and self.handoff_target != port:
                raise ValueError('handoff target already registered')
            self.handoff_target = port
            self._synced_offset = 0
            self._replica_error = None
            self._sync_replica()
            return {'preparing': True}
        if op == 'handoff_status':
            if self.promoted:
                return {'ready': True}
            if self.standby:
                return {'ready': self._replica_current()}
            if self.handoff_target is None:
                return {'ready': False}
            self._sync_replica()
            return {'ready': self._replica_error is None
                    and self._synced_offset >= self.storage.offset}
        # promote
        if self.standby:
            if self.role == 'active':
                # Already promoted through the active instance.
                return {'active': True}
            raise ValueError('standby inactive')
        if self.promoted:
            return {'active': True}
        if self.handoff_target is None:
            raise ValueError('standby not current')
        self._sync_replica()
        if self._replica_error is not None \
                or self._synced_offset < self.storage.offset:
            raise ValueError('standby not current')
        self._request_promotion()
        self.promoted = True
        return {'active': True}

    def _replica_current(self):
        """Whether this standby verifiably holds the full committed prefix."""
        return self._replica_contacted and self._replica_error is None \
            and self._replica_offset >= self._replica_tip

    def _remote_promote(self):
        """Activate this standby at the active instance's request."""
        with self.lock:
            if self.role == 'active':
                return {'active': True}
            if not self.standby or not self._replica_current():
                return {'error': 'standby not current'}
            self.storage.append({'kind': 'promote'})
            self.role = 'active'
            self._replica_offset = self.storage.offset
            self._replica_tip = self.storage.offset
            return {'active': True}

    def _request_promotion(self):
        try:
            with socket.create_connection(('127.0.0.1', self.handoff_target),
                                          timeout=_SYNC_CONNECT_TIMEOUT) \
                    as conn:
                conn.settimeout(_SYNC_IO_TIMEOUT)
                with conn.makefile('rwb') as io:
                    io.write(b'{"op": "_promote"}\n')
                    io.flush()
                    reply = json.loads(io.readline())
        except (OSError, ValueError) as error:
            raise ValueError('standby not current') from error
        if reply != {'active': True}:
            raise ValueError('standby not current')

    def _proxy(self, message):
        """Forward one client request to the promoted standby."""
        try:
            with socket.create_connection(('127.0.0.1', self.handoff_target),
                                          timeout=_SYNC_CONNECT_TIMEOUT) \
                    as conn:
                conn.settimeout(_SYNC_IO_TIMEOUT)
                with conn.makefile('rwb') as io:
                    io.write(json.dumps(message).encode() + b'\n')
                    io.flush()
                    return json.loads(io.readline())
        except (OSError, ValueError) as error:
            return {'error': 'standby unreachable: %s'
                             % (error or type(error).__name__)}

    def _after_commit(self):
        """Mirror the newly committed journal prefix to a registered standby."""
        if self.handoff_target is not None and not self.promoted:
            self._sync_replica()

    def _sync_replica(self):
        """Push the committed journal prefix to the standby, best effort.

        Every frame carries the committed tip; the standby persists each
        record and only reports itself current once it holds the complete
        prefix.  Failures are remembered for ``handoff_status`` and retried
        after every later commit; normal traffic is never blocked and each
        attempt stays well inside the per-request latency budget.
        """
        target = self.handoff_target
        if target is None:
            return
        confirmed = 0
        try:
            tip = self.storage.offset
            self.storage.log.flush()
            frames = []
            with open(self.storage.path, 'rb') as journal:
                while True:
                    line = journal.readline()
                    if not line:
                        break
                    end = journal.tell()
                    if not line.endswith(b'\n'):
                        break  # torn tail: not yet committed
                    try:
                        record = json.loads(line)
                    except json.JSONDecodeError:
                        break
                    if end > self._synced_offset:
                        frames.append({'op': '_replicate', 'end': end,
                                       'tip': tip, 'record': record})
            # A trailing heartbeat always confirms the current tip, so a
            # restarted standby is noticed (and noticed current) even when
            # no new records exist.
            frames.append({'op': '_replicate', 'end': None, 'tip': tip,
                           'record': None})
            deadline = time.monotonic() + _SYNC_DEADLINE
            with socket.create_connection(('127.0.0.1', target),
                                          timeout=_SYNC_CONNECT_TIMEOUT) \
                    as conn:
                conn.settimeout(_SYNC_IO_TIMEOUT)
                with conn.makefile('rwb') as io:
                    for frame in frames:
                        if time.monotonic() > deadline:
                            raise ValueError('replication deadline')
                        io.write(json.dumps(frame).encode() + b'\n')
                        io.flush()
                        reply = json.loads(io.readline())
                        if not isinstance(reply, dict) or 'error' in reply:
                            raise ValueError(
                                (reply or {}).get('error')
                                if isinstance(reply, dict)
                                else 'standby rejected replication')
                        if frame['end'] is not None:
                            confirmed = frame['end']
            self._synced_offset = tip
            self._replica_error = None
        except (OSError, ValueError, KeyError, TypeError) as error:
            self._synced_offset = confirmed
            self._replica_error = str(error) or type(error).__name__

    def _apply_replica(self, record, end, tip):
        """Persist one replicated journal record, idempotent by end offset."""
        with self.lock:
            if not self.persistent or self.role == 'active':
                # Already promoted (or not a replica at all): the local
                # journal is authoritative, nothing to apply.
                return {'replicated': self._replica_offset}
            if self.retention_erase:
                return {'error': 'retention erase mode is single-instance '
                                  'only'}
            if type(tip) is not int or tip < 0:
                raise ValueError('invalid replica frame')
            if record is None:
                # Heartbeat: the offsets must agree exactly, otherwise the
                # journals diverged (e.g. the active instance compacted
                # while this standby was away) and a full re-sync follows.
                if end is not None:
                    raise ValueError('invalid replica frame')
                if tip != self._replica_offset:
                    self._reset_replica()
                    raise ValueError('standby journal diverged')
                self._replica_tip = tip
                self._replica_contacted = True
                self._replica_error = None
                return {'replicated': self._replica_offset}
            if not isinstance(record, dict) or type(end) is not int \
                    or end <= 0:
                raise ValueError('invalid replica record')
            line = json.dumps(record, separators=(',', ':')).encode('utf-8') \
                + b'\n'
            if end <= self._replica_offset:
                if self._replica_map.get(end) == line:
                    self._replica_tip = tip
                    self._replica_contacted = True
                    return {'replicated': self._replica_offset}
                # Same offset, different content: the active instance's
                # journal was rebuilt while this standby was away.
                self._reset_replica()
                raise ValueError('standby journal diverged')
            if end != self._replica_offset + len(line):
                raise ValueError('replication gap')
            if record.get('kind') == 'snapshot':
                self._apply_snapshot(record)
            else:
                self._apply_record(record)
            if self.storage.append(record):
                # The append triggered compaction; offsets moved.
                self._scan_replica_map()
            else:
                self._replica_map[end] = line
            self._replica_offset = self.storage.offset
            self._replica_tip = tip
            self._replica_contacted = True
            self._replica_error = None
            return {'replicated': self._replica_offset}

    def _reset_replica(self):
        """Drop the replicated state so a full prefix can be re-received."""
        self._apply_empty_snapshot()
        self.storage.reset()
        self._replica_map = {}
        self._replica_offset = 0
        self._replica_tip = 0

    def _scan_replica_map(self):
        """Index the local journal's record end offsets for deduplication."""
        self._replica_map = {}
        with open(self.storage.path, 'rb') as journal:
            while True:
                line = journal.readline()
                if not line or not line.endswith(b'\n'):
                    break
                self._replica_map[journal.tell()] = line
        self._replica_offset = self.storage.offset

    def _replica_failed(self, error):
        with self.lock:
            self._replica_error = str(error) or 'replication failed'

    # ------------------------------------------------------------- durability
    def _snapshot(self, shadow=None):
        if shadow is None:
            queue = self.queue
            watermarks = self.watermarks
            suspended = self.suspended
            frontier = self.frontier
            generation = self.generation
            replay = self.replay
            next_seq = self.next_seq
            acked_through = self.acked_through
            reports = self.reports
            next_report_id = self.next_report_id
        else:
            queue = shadow.queue
            watermarks = shadow.watermarks
            suspended = shadow.suspended
            frontier = shadow.frontier
            generation = shadow.generation
            replay = shadow.replay
            next_seq = shadow.next_seq
            acked_through = shadow.acked_through
            reports = shadow.reports
            next_report_id = shadow.next_report_id
        arrival = next_arrival(queue)
        return {
            'kind': 'snapshot',
            'producers': list(self.producers),
            'capacity': self.capacity,
            'replay_capacity': self.replay_capacity,
            'retention_erase': self.retention_erase,
            'redactions': dict(self.redactions),
            'watermarks': dict(watermarks),
            'suspended': sorted(suspended),
            'frontier': frontier,
            'generation': generation,
            'next_arrival': arrival,
            'queue': [{'time': time, 'order': order,
                       'producer': producer,
                       **({'redacted': True} if value is REDACTED
                          else {'attachment': value.id}
                          if isinstance(value, _AttachmentRef)
                          else {'value': value})}
                      for time, order, producer, value in
                      sorted(queue, key=lambda item: item[1])],
            'replay': [dict(replay[seq]) for seq in sorted(replay)],
            'next_seq': next_seq,
            'acked_through': acked_through,
            'attachments_mode': self.attachments_mode,
            'attachment_last': dict(self.attachment_last),
            'attachments': [
                {'producer': attachment['producer'],
                 'id': attachment['id'],
                 'time': attachment['time'],
                 'bytes': attachment['bytes'],
                 'order': attachment['order'],
                 'committed': attachment['committed'],
                 'seq': attachment['seq'],
                 # Each confirmed index carries its durable original
                 # credential (SHA-256 hex) when the chunk was first
                 # confirmed by the credential-aware code.  A plain int
                 # entry (or a None cred) denotes a pre-upgrade legacy
                 # chunk that must keep the old disk-trusting behaviour.
                 'chunks': [{'index': index,
                             'cred': attachment['creds'].get(index)}
                            for index in sorted(attachment['chunks'])]}
                for attachment in sorted(
                    self.attachments.values(),
                    key=lambda item: (item['producer'], item['id']))],
            'serials': {producer: {'serial': serial, 'time': time,
                                   'value': None if value is REDACTED
                                   else value,
                                   'redacted': value is REDACTED,
                                   'reply': reply}
                        for producer, (serial, time, value, reply)
                        in self.serials.items()},
            'reports': [{'id': report_id, 'first': report['first'],
                         'last': report['last'],
                         'closed': report['closed'],
                         'events': [dict(report['events'][seq])
                                    for seq in sorted(report['events'])]}
                        for report_id, report in sorted(reports.items())],
            'next_report_id': next_report_id,
        }

    def _restore(self):
        try:
            records = self.storage.load()
            snapshot = None
            for record in records:
                if record.get('kind') == 'snapshot':
                    snapshot = record
                    break
            if snapshot is None:
                # A journal from an older process that crashed before its
                # first compaction contains only mutation records from an
                # empty initial state.
                self._apply_empty_snapshot()
                for record in records:
                    self._apply_record(record)
                return
            self._apply_snapshot(snapshot)
            seen_snapshot = False
            for record in records:
                if record.get('kind') == 'snapshot':
                    seen_snapshot = True
                    continue
                if seen_snapshot:
                    self._apply_record(record)
        except (KeyError, TypeError) as error:
            raise ValueError('corrupt state directory') from error

    def _apply_empty_snapshot(self):
        self.watermarks = dict.fromkeys(self.producers, -1)
        self.suspended = set()
        self.frontier = -1
        self.generation = 0
        self.arrival = itertools.count()
        self.queue = []
        self.replay = {}
        self.next_seq = 1
        self.acked_through = 0
        self.reports = {}
        self.next_report_id = 1
        self.serials = {}
        self.redactions = {}
        self.attachments = {}
        self.attachment_last = {}
        self._attachment_bytes = 0

    def _apply_snapshot(self, record):
        if list(record.get('producers', ())) != list(self.producers) \
                or record.get('capacity') != self.capacity \
                or record.get('replay_capacity') != self.replay_capacity:
            raise ValueError('state directory configuration mismatch')
        try:
            # The directory's durable erase mode wins over the constructor
            # switch: once a directory has been erase-enabled, omitting
            # retention_erase on reopen must not disable enforcement.
            self.redactions = {producer: int(through)
                               for producer, through
                               in record.get('redactions', {}).items()}
            if record.get('retention_erase'):
                self.retention_erase = True
                self._erase_marker_durable = True
            if record.get('attachments_mode'):
                # The directory's durable attachment mode wins over the
                # constructor switch, exactly like the erase marker.
                self.attachments_mode = True
                self._attachment_marker_durable = True
            self.attachment_last = {
                producer: int(last)
                for producer, last
                in record.get('attachment_last', {}).items()}
            self.attachments = {}
            for saved in record.get('attachments', []):
                chunks = {}
                creds = {}
                for saved_chunk in saved.get('chunks', []):
                    if isinstance(saved_chunk, dict):
                        # New format: a confirmed index plus its original
                        # credential (cred may be None for a legacy chunk
                        # carried through a later compaction).
                        chunk_index = saved_chunk['index']
                        credential = saved_chunk.get('cred')
                    else:
                        # Pre-upgrade snapshot: bare confirmed index with
                        # no original-content credential.
                        chunk_index = saved_chunk
                        credential = None
                    # Chunk bytes are read back from the data file lazily.
                    chunks[chunk_index] = None
                    if credential:
                        creds[chunk_index] = credential
                attachment = {
                    'producer': saved['producer'],
                    'id': saved['id'],
                    'time': saved['time'],
                    'bytes': saved['bytes'],
                    'order': saved['order'],
                    'committed': saved['committed'],
                    'seq': saved['seq'],
                    'chunks': chunks,
                    'creds': creds,
                }
                self.attachments[(attachment['producer'],
                                  attachment['id'])] = attachment
            self.watermarks = {producer: record['watermarks'][producer]
                               for producer in self.producers}
            self.suspended = set(record['suspended'])
            self.frontier = record['frontier']
            self.generation = record['generation']
            self.arrival = itertools.count(record['next_arrival'])
            self.queue = []
            for entry in record['queue']:
                if entry.get('redacted'):
                    value = REDACTED
                elif 'attachment' in entry:
                    value = _AttachmentRef(entry['attachment'])
                else:
                    value = entry['value']
                heapq.heappush(
                    self.queue,
                    (entry['time'], entry['order'], entry['producer'],
                     value))
            self.replay = {event['seq']: dict(event)
                           for event in record['replay']}
            self.next_seq = record['next_seq']
            self.acked_through = record['acked_through']
            self.reports = {}
            for saved in record['reports']:
                self.reports[saved['id']] = {
                    'first': saved['first'],
                    'last': saved['last'],
                    'closed': saved['closed'],
                    'events': {event['seq']: dict(event)
                               for event in saved['events']},
                }
            self.next_report_id = record['next_report_id']
            self.serials = {
                producer: (saved['serial'], saved['time'],
                           REDACTED if saved.get('redacted')
                           else saved['value'],
                           saved['reply'])
                for producer, saved in record.get('serials', {}).items()}
        except (KeyError, TypeError) as error:
            raise ValueError('corrupt state directory') from error

    def _apply_record(self, record):
        kind = record['kind']
        if kind == 'watermark':
            self.watermarks[record['producer']] = record['time']
        elif kind == 'suspend':
            self.suspended.add(record['producer'])
            self.generation = record['generation']
        elif kind == 'resume':
            self.suspended.discard(record['producer'])
            self.watermarks[record['producer']] = record['time']
            self.generation = record['generation']
        elif kind == 'offer':
            order = record['order']
            heapq.heappush(self.queue,
                           (record['time'], order, record['producer'],
                            record['value']))
            current = next(self.arrival)
            self.arrival = itertools.count(max(current, order + 1))
            serial = record.get('serial')
            if serial is not None:
                producer = record['producer']
                reply = {'queued': len(self.queue)}
                self.serials[producer] = (serial, record['time'],
                                          record['value'], reply)
        elif kind == 'drain':
            order_keys = {event['order'] for event in record['events']}
            self.queue = [entry for entry in self.queue
                          if entry[1] not in order_keys]
            heapq.heapify(self.queue)
            for event in record['events']:
                if event.get('redacted'):
                    self.replay[event['seq']] = _event_dict(
                        event['seq'], event['time'], event['producer'],
                        REDACTED)
                elif 'attachment' in event:
                    self.replay[event['seq']] = {
                        'seq': event['seq'], 'time': event['time'],
                        'producer': event['producer'],
                        'attachment': event['attachment'],
                        'bytes': event['bytes']}
                    attachment = self.attachments.get(
                        (event['producer'], event['attachment']))
                    if attachment is not None:
                        attachment['seq'] = event['seq']
                else:
                    self.replay[event['seq']] = {
                        'seq': event['seq'], 'time': event['time'],
                        'producer': event['producer'],
                        'value': event['value']}
                self.next_seq = max(self.next_seq, event['seq'] + 1)
            # Rebuild the bounded online window: journal replay does not
            # record individual evictions, only the surviving snapshot does.
            overflow = len(self.replay) - self.replay_capacity
            if overflow > 0:
                for seq in sorted(self.replay)[:overflow]:
                    del self.replay[seq]
            self.frontier = record['frontier']
        elif kind == 'ack':
            self.acked_through = max(self.acked_through, record['through'])
        elif kind == 'erase_mode':
            # Durable opt-in marker written when an existing directory is
            # first opened with retention_erase=True.
            self.retention_erase = True
            self._erase_marker_durable = True
        elif kind == 'attachment_mode':
            # Durable opt-in marker written when a directory is first
            # opened with attachments=True.
            self.attachments_mode = True
            self._attachment_marker_durable = True
        elif kind == 'attach_begin':
            attachment = {'producer': record['producer'],
                          'id': record['id'],
                          'time': record['time'],
                          'bytes': record['bytes'],
                          'order': record['order'],
                          'committed': False, 'seq': None,
                          'chunks': {}, 'creds': {}}
            self.attachments[(attachment['producer'],
                              attachment['id'])] = attachment
            heapq.heappush(
                self.queue,
                (attachment['time'], attachment['order'],
                 attachment['producer'], _AttachmentRef(attachment['id'])))
            current = next(self.arrival)
            self.arrival = itertools.count(
                max(current, attachment['order'] + 1))
            last = self.attachment_last.get(attachment['producer'], 0)
            if attachment['id'] > last:
                self.attachment_last[attachment['producer']] = \
                    attachment['id']
        elif kind == 'attach_put':
            attachment = self.attachments[(record['producer'],
                                           record['id'])]
            index = record['index']
            # The chunk bytes are already durable in the data file; they
            # are read back lazily on first use.
            attachment['chunks'][index] = None
            # A credential recorded at first confirmation survives both
            # reopen and snapshot compaction; records without one are
            # pre-upgrade legacy chunks.
            credential = record.get('cred')
            if credential:
                attachment['creds'][index] = credential
        elif kind == 'attach_commit':
            self.attachments[(record['producer'],
                              record['id'])]['committed'] = True
        elif kind == 'attach_cancel':
            attachment = self.attachments.pop((record['producer'],
                                               record['id']))
            self.queue = [entry for entry in self.queue
                          if entry[1] != attachment['order']]
            heapq.heapify(self.queue)
            self._remove_attachment_file(attachment['order'])
        elif kind == 'open_report':
            self.reports[record['id']] = {
                'first': record['first'], 'last': record['last'],
                'closed': False,
                'events': {seq: dict(event)
                           for seq, event in self.replay.items()},
            }
            self.next_report_id = max(self.next_report_id,
                                      record['id'] + 1)
        elif kind == 'close_report':
            self.reports[record['id']]['closed'] = True
        elif kind == 'promote':
            # Written locally when this standby was promoted; only the
            # startup replay ever applies it, restoring the active role.
            self.role = 'active'
        else:
            raise ValueError('corrupt state directory')


class _Storage:
    """Append-only JSON-line journal with whole-file snapshot compaction."""

    def __init__(self, state_dir, budget, snapshot_func):
        self.state_dir = state_dir
        self.budget = budget
        self.snapshot_func = snapshot_func
        os.makedirs(state_dir, exist_ok=True)
        self.path = os.path.join(state_dir, _LOG_NAME)
        self.tmp_path = os.path.join(state_dir, _TMP_NAME)
        self.log = open(self.path, 'a+b')
        self.log.seek(0, os.SEEK_END)
        # Committed length of the journal; replication prefixes refer to it.
        self.offset = self.log.tell()

    def _fsync(self, descriptor):
        """Durability seam: flush one open file to stable storage.

        Tests simulate a slow or full disk by replacing this method; every
        durable commit in the module goes through it so the injection point
        is single and well defined.
        """
        os.fsync(descriptor)

    def _call_compact(self, snapshot_func=None):
        """Invoke compaction, tolerating a zero-argument test double that
        has replaced ``compact`` on the instance."""
        try:
            parameters = inspect.signature(self.compact).parameters
        except (TypeError, ValueError):
            parameters = ()
        if parameters:
            self.compact(snapshot_func)
        else:
            self.compact()

    def append(self, record):
        line = json.dumps(record, separators=(',', ':')).encode('utf-8') \
            + b'\n'
        start = self.offset
        compact_first = start + len(line) > self.budget // 4
        try:
            if compact_first:
                # Compact before the append so the new record is durable
                # exactly once: if the snapshot rewrite cannot be persisted
                # the original journal stays the committed prefix and the
                # caller's write fails atomically with no side effect.
                self._call_compact()
                start = self.offset
            self.log.write(line)
            self.log.flush()
            self._fsync(self.log.fileno())
        except OSError:
            self._rollback_to(start)
            raise
        self.offset = start + len(line)
        return compact_first

    def commit_group(self, records, snapshot_func):
        """Durably commit a whole batch with a single fsync.

        All records are written and synced together so the batch is the
        atomic unit: on any storage error the journal is truncated back to
        its last committed prefix and the in-memory batch is discarded by
        the caller, leaving no business side effect.  Returns whether a
        snapshot compaction was performed first.
        """
        payload = b''.join(
            json.dumps(record, separators=(',', ':')).encode('utf-8')
            + b'\n' for record in records)
        start = self.offset
        compacted = False
        try:
            if start + len(payload) > self.budget // 4:
                # Rewrite the whole pending batch as one snapshot first so
                # the directory never exceeds its budget after an
                # acknowledged batch and the compacted journal itself is
                # fully durable before the batch is considered committed.
                self._call_compact(snapshot_func)
                start = self.offset
                compacted = True
            self.log.write(payload)
            self.log.flush()
            self._fsync(self.log.fileno())
        except OSError:
            self._rollback_to(start)
            raise
        self.offset = start + len(payload)
        return compacted

    def _rollback_to(self, offset):
        """Truncate an uncommitted write tail back to ``offset``.

        Best effort only: the fsync of the truncated file may itself fail
        while the disk is unavailable, but the in-memory ``offset`` is kept
        at the committed prefix and a later reopen drops any torn tail via
        ``load``, so a failed write never becomes observable.
        """
        try:
            self.log.seek(0, os.SEEK_END)
            if self.log.tell() > offset:
                self.log.truncate(offset)
                self.log.seek(0, os.SEEK_END)
                self._fsync(self.log.fileno())
        except OSError:
            pass
        self.offset = offset

    def close(self):
        self.log.close()

    def reset(self):
        """Truncate the journal to empty (a replica re-receives the prefix)."""
        self.log.close()
        with open(self.path, 'wb') as cleared:
            cleared.flush()
            self._fsync(cleared.fileno())
        self.log = open(self.path, 'a+b')
        self.log.seek(0, os.SEEK_END)
        self.offset = 0
        self._fsync_dir()

    def compact(self, snapshot_func=None):
        if snapshot_func is None:
            snapshot_func = self.snapshot_func
        data = json.dumps(snapshot_func(),
                          separators=(',', ':')).encode('utf-8') + b'\n'
        if len(data) > self.budget // 2:
            raise RuntimeError('state directory budget exhausted')
        try:
            with open(self.tmp_path, 'wb') as tmp:
                tmp.write(data)
                tmp.flush()
                self._fsync(tmp.fileno())
            os.replace(self.tmp_path, self.path)
            self.log.close()
            self.log = open(self.path, 'a+b')
            self.log.seek(0, os.SEEK_END)
            self.offset = self.log.tell()
            self._fsync_dir()
        except OSError:
            # The previous journal is untouched by a failed rename; make
            # sure the canonical log handle still points at it and drop any
            # partial temp file so the directory is left clean.
            try:
                if self.log.closed:
                    self.log = open(self.path, 'a+b')
                    self.log.seek(0, os.SEEK_END)
                    self.offset = self.log.tell()
            except OSError:
                pass
            self._remove_tmp()
            raise

    def _remove_tmp(self):
        try:
            os.unlink(self.tmp_path)
        except OSError:
            pass

    def _fsync_dir(self):
        directory_fd = os.open(self.state_dir, os.O_RDONLY)
        try:
            self._fsync(directory_fd)
        finally:
            os.close(directory_fd)

    def fsync_directory(self):
        """Fsync the state directory itself (a data file was created)."""
        self._fsync_dir()

    def rewrite_snapshot(self, record):
        """Commit a whole-state snapshot as the new journal.

        Retention erasure uses this instead of an append-plus-compact so that
        the erase commit is a single atomic rename: a crash before the rename
        leaves the previous journal untouched (pre-erasure state), a crash
        after it leaves the complete redacted snapshot (fully erased state)
        -- there is no observable intermediate.  The replacement snapshot is
        built from already scrubbed in-memory state, and every other regular
        file in the directory (including a temp file left by an earlier
        crash) is removed, so no erased body copy survives in the directory.
        """
        data = json.dumps(record, separators=(',', ':')).encode('utf-8') \
            + b'\n'
        if len(data) > self.budget // 2:
            raise RuntimeError('state directory budget exhausted')
        # Opening the canonical temp with 'wb' truncates any stale temp that
        # might still contain older payloads before we write the clean data.
        with open(self.tmp_path, 'wb') as tmp:
            tmp.write(data)
            tmp.flush()
            self._fsync(tmp.fileno())
        os.replace(self.tmp_path, self.path)
        self.log.close()
        self.log = open(self.path, 'a+b')
        self.log.seek(0, os.SEEK_END)
        self.offset = self.log.tell()
        self._fsync_dir()
        journal_abs = os.path.abspath(self.path)
        for name in os.listdir(self.state_dir):
            full = os.path.join(self.state_dir, name)
            if os.path.abspath(full) != journal_abs and os.path.isfile(full):
                os.unlink(full)
        self._fsync_dir()

    def load(self):
        self.log.seek(0)
        records = []
        while True:
            line = self.log.readline()
            if not line:
                break
            if not line.endswith(b'\n'):
                break  # torn tail from a hard crash
            try:
                records.append(json.loads(line))
            except json.JSONDecodeError:
                # A torn trailing record from a hard crash: drop it, keeping
                # every fully synced prefix record.
                break
        committed = self.log.tell()
        self.log.seek(0, os.SEEK_END)
        if self.log.tell() != committed:
            # Truncate the torn tail so later appends extend a clean prefix.
            self.log.truncate(committed)
            self.log.seek(0, os.SEEK_END)
            self._fsync(self.log.fileno())
        self.offset = committed
        return records


class Connection(socketserver.StreamRequestHandler):
    def handle(self):
        while line := self.rfile.readline(_FRAME_LIMIT + 1):
            if len(line) > _FRAME_LIMIT or not line.endswith(b'\n'):
                self.reply({'error': 'invalid frame size'})
                return
            try:
                message = json.loads(line)
            except ValueError as error:
                self.reply({'error': str(error)})
                continue
            if isinstance(message, dict) and message.get('op') == '_replicate':
                # Internal replication stream from the active instance.
                try:
                    result = self.server.buffer._apply_replica(
                        message['record'], message.get('end'),
                        message.get('tip', 0))
                except (ValueError, KeyError, TypeError,
                        RecursionError) as error:
                    result = {'error': str(error)}
                    self.server.buffer._replica_failed(error)
                self.reply(result)
                continue
            if isinstance(message, dict) and message.get('op') == '_promote':
                try:
                    result = self.server.buffer._remote_promote()
                except (ValueError, RuntimeError, KeyError,
                        TypeError) as error:
                    result = {'error': str(error)}
                self.reply(result)
                continue
            if len(line) > 2048 and not (
                    isinstance(message, dict)
                    and message.get('op') in ('put_attachment',
                                              'repair_chunk')):
                # Attachment chunks (256 KiB Base64) are the only frames
                # allowed beyond the classic request size cap; they still
                # stay well under the absolute frame limit.
                self.reply({'error': 'invalid frame size'})
                return
            try:
                result = self.server.buffer.apply(message)
            except StorageUnavailable:
                # A temporary storage failure is a normal request-level
                # error: the exact error document is sent on the same open
                # connection and the failed write left no side effect.
                result = {'error': 'storage unavailable'}
            except (ValueError, RecursionError) as error:
                result = {'error': str(error)}
            self.reply(result)

    def reply(self, result):
        self.wfile.write(json.dumps(result).encode() + b'\n')


class Server(socketserver.ThreadingTCPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, port, buffer):
        self.buffer = buffer
        super().__init__(('127.0.0.1', port), Connection)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--port', type=int, default=7700)
    parser.add_argument('--capacity', type=int, default=128)
    parser.add_argument('--state-dir')
    parser.add_argument('--replay-capacity', type=int)
    parser.add_argument('--standby', action='store_true')
    parser.add_argument('--retention-erase', action='store_true',
                        help='enable per-producer payload redaction '
                             '(persistent single-instance mode only)')
    parser.add_argument('--attachments', action='store_true',
                        help='enable chunked telemetry attachments '
                             '(persistent single-instance mode only)')
    parser.add_argument('producers', nargs='+')
    args = parser.parse_args()
    if args.standby and args.retention_erase:
        parser.error('--retention-erase cannot be combined with --standby')
    if args.standby and args.attachments:
        parser.error('--attachments cannot be combined with --standby')
    if args.retention_erase and args.attachments:
        parser.error('--attachments cannot be combined with '
                     '--retention-erase')
    buffer = Holdback(args.producers, capacity=args.capacity,
                      state_dir=args.state_dir,
                      replay_capacity=args.replay_capacity,
                      standby=args.standby,
                      retention_erase=args.retention_erase,
                      attachments=args.attachments)
    with Server(args.port, buffer) as server:
        server.serve_forever()
