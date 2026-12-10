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
"""

import argparse
import heapq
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

# Internal queue/replay payload marker for an event body that has been
# erased by ``redact``.  It is never written to a journal as a user value:
# persisted and presented events carry ``"redacted": true`` with no
# ``value`` field instead.  The marker is a unique object so it can never
# collide with a legal (string) event value.
REDACTED = object()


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
                 replay_capacity=None, standby=False, retention_erase=False):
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
        self.producers = tuple(names)
        self.watermarks = dict.fromkeys(self.producers, -1)
        self.suspended = set()
        self.frontier = -1
        self.generation = 0
        self.capacity = capacity
        self.queue = []
        self.arrival = itertools.count()
        self.lock = threading.Lock()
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
        with self.lock:
            op = message.get('op')
            if self.persistent and op in ('prepare_handoff', 'handoff_status',
                                          'promote'):
                if self.retention_erase:
                    raise ValueError(
                        'retention erase mode is single-instance only')
                return self.handoff(op, message)
            if self.promoted:
                # The handoff completed: this instance now forwards its own
                # connections to the promoted standby, so both paths observe
                # the same active queue and publish sequence.
                return self._proxy(message)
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
            producer = message.get('producer')
            if not isinstance(producer, str) or producer not in self.watermarks:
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
            if len(self.replay) + len(group) > self.replay_capacity:
                if not self._evict_for(len(group)):
                    blocked_time = group_time
                    break
            for time, order, producer, value in group:
                seq = self.next_seq
                self.next_seq += 1
                self.replay[seq] = _event_dict(seq, time, producer, value)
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
                recorded = _event_dict(seq, time, producer, value)
                recorded['order'] = order
                journal_events.append(recorded)
            self.storage.append({
                'kind': 'drain',
                'frontier': self.frontier,
                'events': journal_events,
            })
            self._after_commit()
        events = [_event_dict(seq, time, producer, value)
                  for seq, time, order, producer, value in published]
        return {'frontier': self.frontier, 'events': events}

    def _evict_for(self, needed):
        """Evict the earliest acked replay events until ``needed`` slots free."""
        slots = self.replay_capacity - len(self.replay)
        while slots < needed:
            candidate = None
            for seq in self.replay:
                if seq <= self.acked_through and \
                        (candidate is None or seq < candidate):
                    candidate = seq
            if candidate is None:
                return False
            del self.replay[candidate]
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
            self.storage.append({'kind': 'close_report', 'id': report_id})
            self._after_commit()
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
    def _snapshot(self):
        next_arrival = 0
        for time, order, producer, value in self.queue:
            next_arrival = max(next_arrival, order + 1)
        return {
            'kind': 'snapshot',
            'producers': list(self.producers),
            'capacity': self.capacity,
            'replay_capacity': self.replay_capacity,
            'retention_erase': self.retention_erase,
            'redactions': dict(self.redactions),
            'watermarks': self.watermarks,
            'suspended': sorted(self.suspended),
            'frontier': self.frontier,
            'generation': self.generation,
            'next_arrival': next_arrival,
            'queue': [{'time': time, 'order': order,
                       'producer': producer,
                       **({'redacted': True} if value is REDACTED
                          else {'value': value})}
                      for time, order, producer, value in
                      sorted(self.queue, key=lambda item: item[1])],
            'replay': [dict(self.replay[seq]) for seq in sorted(self.replay)],
            'next_seq': self.next_seq,
            'acked_through': self.acked_through,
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
                        for report_id, report in sorted(self.reports.items())],
            'next_report_id': self.next_report_id,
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
            self.watermarks = {producer: record['watermarks'][producer]
                               for producer in self.producers}
            self.suspended = set(record['suspended'])
            self.frontier = record['frontier']
            self.generation = record['generation']
            self.arrival = itertools.count(record['next_arrival'])
            self.queue = []
            for entry in record['queue']:
                value = REDACTED if entry.get('redacted') else entry['value']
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

    def _directory_bytes(self):
        total = 0
        for name in os.listdir(self.state_dir):
            path = os.path.join(self.state_dir, name)
            if os.path.isfile(path):
                total += os.path.getsize(path)
        return total

    def append(self, record):
        line = json.dumps(record, separators=(',', ':')).encode('utf-8') \
            + b'\n'
        self.log.write(line)
        self.log.flush()
        os.fsync(self.log.fileno())
        self.offset += len(line)
        # Compact once the journal crosses a quarter of the budget.  The
        # compacted snapshot never exceeds half of it, so even while the old
        # journal and its replacement temporarily coexist, the sum of all
        # regular files in the directory stays below the budget after every
        # acknowledged write.
        if self._directory_bytes() > self.budget // 4:
            self.compact()
            return True
        return False

    def close(self):
        self.log.close()

    def reset(self):
        """Truncate the journal to empty (a replica re-receives the prefix)."""
        self.log.close()
        with open(self.path, 'wb') as cleared:
            cleared.flush()
            os.fsync(cleared.fileno())
        self.log = open(self.path, 'a+b')
        self.log.seek(0, os.SEEK_END)
        self.offset = 0
        directory_fd = os.open(self.state_dir, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)

    def compact(self):
        data = json.dumps(self.snapshot_func(),
                          separators=(',', ':')).encode('utf-8') + b'\n'
        if len(data) > self.budget // 2:
            raise RuntimeError('state directory budget exhausted')
        with open(self.tmp_path, 'wb') as tmp:
            tmp.write(data)
            tmp.flush()
            os.fsync(tmp.fileno())
        os.replace(self.tmp_path, self.path)
        self.log.close()
        self.log = open(self.path, 'a+b')
        self.log.seek(0, os.SEEK_END)
        self.offset = self.log.tell()
        self._fsync_dir()

    def _fsync_dir(self):
        directory_fd = os.open(self.state_dir, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)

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
            os.fsync(tmp.fileno())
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
            os.fsync(self.log.fileno())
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
            if len(line) > 2048:
                self.reply({'error': 'invalid frame size'})
                return
            try:
                result = self.server.buffer.apply(message)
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
    parser.add_argument('producers', nargs='+')
    args = parser.parse_args()
    if args.standby and args.retention_erase:
        parser.error('--retention-erase cannot be combined with --standby')
    buffer = Holdback(args.producers, capacity=args.capacity,
                      state_dir=args.state_dir,
                      replay_capacity=args.replay_capacity,
                      standby=args.standby,
                      retention_erase=args.retention_erase)
    with Server(args.port, buffer) as server:
        server.serve_forever()
