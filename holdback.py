"""Bounded event-time holdback over persistent TCP sessions.

In memory mode the service keeps everything in a heap and loses its state when
the process exits.  Persistent mode (both ``state_dir`` and ``replay_capacity``
supplied) additionally journals every committed mutation to a dedicated state
directory so that a restarted service with the same configuration restores the
pending queue, frontier, membership generation, publish position, ack progress
and open investigation reports.  Published events stay addressable by a
monotonic per-event sequence number for online replay until the replay window
evicts them.
"""

import argparse
import heapq
import itertools
import json
import os
import socketserver
import threading


_LOG_NAME = 'holdback.log'
_TMP_NAME = 'holdback.log.tmp'


class Holdback:
    def __init__(self, producers, capacity=128, state_dir=None,
                 replay_capacity=None):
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
            if op == 'drain':
                return self.drain()
            if self.persistent and op == 'replay':
                return self.replay_events(message)
            if self.persistent and op == 'ack':
                return self.ack(message)
            if self.persistent and op in ('open_report', 'read_report',
                                          'close_report'):
                return self.report(op, message)
            producer = message.get('producer')
            if not isinstance(producer, str) or producer not in self.watermarks:
                raise ValueError('unknown producer')
            if op in ('suspend', 'resume'):
                return self.change(op, producer, message)
            if producer in self.suspended:
                raise ValueError('producer suspended')
            time = self.time(message)
            if op == 'watermark':
                if time < self.watermarks[producer]:
                    raise ValueError('watermark regressed')
                self.watermarks[producer] = time
                if self.persistent:
                    self.storage.append({'kind': 'watermark',
                                         'producer': producer, 'time': time})
            elif op == 'offer':
                return self.offer(producer, time, message.get('value'))
            else:
                raise ValueError('unknown operation')
            return {'watermark': time}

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
        return {'generation': self.generation}

    def offer(self, producer, time, value):
        if time <= max(self.frontier, self.watermarks[producer]):
            raise ValueError('event arrived after its watermark')
        if not isinstance(value, str) or len(value) > 128:
            raise ValueError('expected a short event value')
        if len(self.queue) >= self.capacity:
            raise ValueError('holdback queue full')
        order = next(self.arrival)
        heapq.heappush(self.queue, (time, order, producer, value))
        if self.persistent:
            self.storage.append({'kind': 'offer', 'producer': producer,
                                 'time': time, 'value': value, 'order': order})
        return {'queued': len(self.queue)}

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
                self.replay[seq] = {'seq': seq, 'time': time,
                                    'producer': producer, 'value': value}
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
            self.storage.append({
                'kind': 'drain',
                'frontier': self.frontier,
                'events': [
                    {'seq': seq, 'time': time, 'order': order,
                     'producer': producer, 'value': value}
                    for seq, time, order, producer, value in published],
            })
        events = [{'seq': seq, 'time': time, 'producer': producer,
                   'value': value}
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
            return {'closed': report_id}
        if report['closed']:
            raise ValueError('report already closed')
        return self._page(message.get('after'), message.get('limit'),
                          (report['first'], report['last']),
                          report['events'])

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
            'watermarks': self.watermarks,
            'suspended': sorted(self.suspended),
            'frontier': self.frontier,
            'generation': self.generation,
            'next_arrival': next_arrival,
            'queue': [{'time': time, 'order': order,
                       'producer': producer, 'value': value}
                      for time, order, producer, value in
                      sorted(self.queue, key=lambda item: item[1])],
            'replay': [self.replay[seq] for seq in sorted(self.replay)],
            'next_seq': self.next_seq,
            'acked_through': self.acked_through,
            'reports': [{'id': report_id, 'first': report['first'],
                         'last': report['last'],
                         'closed': report['closed'],
                         'events': [report['events'][seq]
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

    def _apply_snapshot(self, record):
        if list(record.get('producers', ())) != list(self.producers) \
                or record.get('capacity') != self.capacity \
                or record.get('replay_capacity') != self.replay_capacity:
            raise ValueError('state directory configuration mismatch')
        try:
            self.watermarks = {producer: record['watermarks'][producer]
                               for producer in self.producers}
            self.suspended = set(record['suspended'])
            self.frontier = record['frontier']
            self.generation = record['generation']
            self.arrival = itertools.count(record['next_arrival'])
            self.queue = []
            for entry in record['queue']:
                heapq.heappush(
                    self.queue,
                    (entry['time'], entry['order'], entry['producer'],
                     entry['value']))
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
        elif kind == 'drain':
            order_keys = {event['order'] for event in record['events']}
            self.queue = [entry for entry in self.queue
                          if entry[1] not in order_keys]
            heapq.heapify(self.queue)
            for event in record['events']:
                self.replay[event['seq']] = {
                    'seq': event['seq'], 'time': event['time'],
                    'producer': event['producer'], 'value': event['value']}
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
        # Compact once the journal crosses a quarter of the budget.  The
        # compacted snapshot never exceeds half of it, so even while the old
        # journal and its replacement temporarily coexist, the sum of all
        # regular files in the directory stays below the budget after every
        # acknowledged write.
        if self._directory_bytes() > self.budget // 4:
            self.compact()

    def close(self):
        self.log.close()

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
        directory_fd = os.open(self.state_dir, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)

    def load(self):
        self.log.seek(0)
        records = []
        for line in self.log:
            line = line.strip()
            if not line:
                continue
            try:
                records.append(json.loads(line))
            except json.JSONDecodeError:
                # A torn trailing record from a hard crash: drop it, keeping
                # every fully synced prefix record.
                break
        self.log.seek(0, os.SEEK_END)
        return records


class Connection(socketserver.StreamRequestHandler):
    def handle(self):
        while line := self.rfile.readline(2049):
            if len(line) > 2048 or not line.endswith(b'\n'):
                self.reply({'error': 'invalid frame size'})
                return
            try:
                result = self.server.buffer.apply(json.loads(line))
            except (ValueError, RecursionError) as error:
                result = {'error': str(error)}
            self.reply(result)

    def reply(self, result):
        self.wfile.write(json.dumps(result).encode() + b'\n')


class Server(socketserver.ThreadingTCPServer):
    daemon_threads = True

    def __init__(self, port, buffer):
        self.buffer = buffer
        super().__init__(('127.0.0.1', port), Connection)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--port', type=int, default=7700)
    parser.add_argument('--capacity', type=int, default=128)
    parser.add_argument('--state-dir')
    parser.add_argument('--replay-capacity', type=int)
    parser.add_argument('producers', nargs='+')
    args = parser.parse_args()
    buffer = Holdback(args.producers, capacity=args.capacity,
                      state_dir=args.state_dir,
                      replay_capacity=args.replay_capacity)
    with Server(args.port, buffer) as server:
        server.serve_forever()
