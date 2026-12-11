"""Tests for storage-fault tolerance of plain persistent instances.

A plain single-instance holdback (no attachments, retention erasure or
handoff) must keep serving committed data to audit connections while a
durable write is stalled or rejected by the state directory, and it must
resume publishing over the original connections once storage recovers.

The rules exercised here:

* reads (``replay``/``read_report``) and an out-of-range ``ack`` rejection
  answer from the last committed state within a second, without waiting on
  the stalled writer;
* a write that cannot be persisted answers
  ``{"error": "storage unavailable"}`` on the still-open connection and
  leaves no business side effect -- not even recoverable after a reopen;
* the four effects of one ``drain`` (pending removal, frontier advance,
  sequence assignment and replay eviction) take effect together, only after
  the journal record is durable;
* concurrent small batches from many connections are group-committed, so a
  slow disk with a fixed per-sync cost still meets the latency budget;
* a hard exit followed by a reopen on the same directory loses only writes
  whose success reply was never sent.
"""

import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from threading import Event, Thread

from holdback import Holdback, Server, StorageUnavailable

PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
HOLDBACK_PY = os.path.join(PROJECT_DIR, 'holdback.py')


def free_port():
    with socket.socket() as probe:
        probe.bind(('127.0.0.1', 0))
        return probe.getsockname()[1]


class TcpClient:
    def __init__(self, port, timeout=10):
        self.conn = socket.create_connection(('127.0.0.1', port),
                                             timeout=timeout)
        self.io = self.conn.makefile('rwb')

    def send(self, op, **payload):
        self.io.write(json.dumps({'op': op, **payload}).encode() + b'\n')
        self.io.flush()
        line = self.io.readline()
        if not line:
            raise ConnectionError('server closed connection')
        return json.loads(line)

    def close(self):
        try:
            self.conn.close()
        except OSError:
            pass


class FaultStorage:
    """Wrap a Holdback's storage fsync seam with stalls and failures.

    Every durability sync goes through the same seam, so a held gate stalls
    the whole state directory (journal, snapshot/temp and directory fsyncs),
    matching a disk that blocks durable syncs during a drain.  Releasing
    with ``fail_log`` armed makes the journal sync raise ENOSPC instead;
    non-journal syncs still pass so a rollback/cleanup can complete.
    """

    def __init__(self, buffer):
        self.buffer = buffer
        self.storage = buffer.storage
        self.real = self.storage._fsync
        self.gate = Event()
        self.gate.set()
        self.fail_log = False
        self.fail_any = False
        self.syncs = 0
        self.in_sync = Event()
        self.storage._fsync = self._fsync

    def _is_log(self, descriptor):
        try:
            return descriptor == self.storage.log.fileno()
        except (OSError, ValueError):
            return False

    def _fsync(self, descriptor):
        is_log = self._is_log(descriptor)
        # Arm the "a sync is blocked" signal for any durable sync, since a
        # compaction may stall on its temp file rather than the journal.
        self.in_sync.set()
        if is_log:
            self.syncs += 1
        # A held gate blocks every durable sync, not just the journal.
        self.gate.wait()
        if self.fail_log and (is_log or self.fail_any):
            self.fail_log = False
            self.fail_any = False
            raise OSError(28, 'No space left on device')
        return self.real(descriptor)

    def stall(self):
        self.gate.clear()
        self.in_sync.clear()

    def wait_stalled(self, timeout=5):
        if not self.in_sync.wait(timeout):
            raise AssertionError('storage sync did not stall in time')

    def release(self):
        self.gate.set()

    def fail_once(self, any_sync=False):
        # By default only the next journal sync raises ENOSPC; with
        # ``any_sync`` the very next durable sync (e.g. a compaction's
        # snapshot temp file) fails instead.
        self.fail_any = any_sync
        self.fail_log = True
        self.gate.set()


class StorageFaultCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix='holdback-fault-')
        self.buffers = []
        self.clients = []
        self.servers = []
        self.procs = []

    def tearDown(self):
        for client in self.clients:
            client.close()
        for server, thread in self.servers:
            try:
                server.shutdown()
                server.server_close()
                thread.join(timeout=5)
            except Exception:
                pass
        for buffer in self.buffers:
            try:
                buffer.close()
            except Exception:
                pass
        for proc in self.procs:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=10)
        shutil.rmtree(self.tmp, ignore_errors=True)

    def path(self, name='state'):
        path = os.path.join(self.tmp, name)
        os.makedirs(path, exist_ok=True)
        return path

    def make(self, name='state', capacity=4, replay=4):
        buffer = Holdback(('east', 'west'), capacity=capacity,
                          state_dir=self.path(name),
                          replay_capacity=replay)
        self.buffers.append(buffer)
        return buffer

    def reopen(self, path, capacity=4, replay=4):
        buffer = Holdback(('east', 'west'), capacity=capacity,
                          state_dir=path, replay_capacity=replay)
        self.buffers.append(buffer)
        return buffer

    def start_server(self, buffer):
        server = Server(0, buffer)
        thread = Thread(target=server.serve_forever,
                        kwargs={'poll_interval': .01}, daemon=True)
        thread.start()
        self.servers.append((server, thread))
        return server.server_address[1]

    def connect(self, port):
        client = TcpClient(port)
        self.clients.append(client)
        return client

    def seed_four_published_acked_to_one(self, buffer):
        for n in range(1, 5):
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': n,
                          'value': 'v%d' % n})
        for producer in ('east', 'west'):
            buffer.apply({'op': 'watermark', 'producer': producer,
                          'time': 4})
        drained = buffer.apply({'op': 'drain'})
        self.assertEqual([event['seq'] for event in drained['events']],
                         [1, 2, 3, 4])
        buffer.apply({'op': 'ack', 'through': 1})

    # ------------------------------------------------- reads beat a stalled write
    def test_reads_serve_committed_state_while_drain_is_stalled(self):
        buffer = self.make()
        self.seed_four_published_acked_to_one(buffer)
        report = buffer.apply({'op': 'open_report'})
        self.assertEqual((report['first'], report['last']), (1, 4))

        # A time-5 event becomes publishable.
        buffer.apply({'op': 'offer', 'producer': 'east', 'time': 5,
                      'value': 'v5'})
        for producer in ('east', 'west'):
            buffer.apply({'op': 'watermark', 'producer': producer,
                          'time': 5})

        fault = FaultStorage(buffer)
        fault.stall()
        result = {}

        def do_drain():
            result['reply'] = buffer.apply({'op': 'drain'})

        writer = Thread(target=do_drain)
        writer.start()
        fault.wait_stalled()

        # Another connection keeps auditing the last committed state.
        replay = buffer.apply({'op': 'replay', 'after': 0, 'limit': 128})
        self.assertEqual((replay['first'], replay['last']), (1, 4))
        self.assertEqual([event['seq'] for event in replay['events']],
                         [1, 2, 3, 4])
        page = buffer.apply({'op': 'read_report', 'report_id': 1,
                             'after': 0, 'limit': 128})
        self.assertEqual((page['first'], page['last']), (1, 4))
        self.assertEqual([event['value'] for event in page['events']],
                         ['v1', 'v2', 'v3', 'v4'])

        # An ack beyond the committed tail is refused even though the
        # in-flight drain already assigns seq 5.
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'ack', 'through': 5})
        self.assertEqual(str(error.exception),
                         'ack beyond committed sequence')

        fault.release()
        writer.join(timeout=5)
        self.assertFalse(writer.is_alive())
        # Once durable, the drain published only seq 5 and evicted seq 1
        # from the live replay window.
        self.assertEqual([event['seq']
                          for event in result['reply']['events']], [5])
        # A legal ack still goes through durability once the disk is back.
        self.assertEqual(buffer.apply({'op': 'ack', 'through': 0}),
                         {'acked': 1})
        window = buffer.apply({'op': 'replay', 'after': 0, 'limit': 128})
        self.assertEqual((window['first'], window['last']), (2, 5))
        # The frozen report still spans the original interval.
        page = buffer.apply({'op': 'read_report', 'report_id': 1,
                             'after': 0, 'limit': 128})
        self.assertEqual((page['first'], page['last']), (1, 4))

    def test_read_and_rejection_latency_under_one_second_over_tcp(self):
        buffer = self.make()
        self.seed_four_published_acked_to_one(buffer)
        buffer.apply({'op': 'open_report'})
        buffer.apply({'op': 'offer', 'producer': 'east', 'time': 5,
                      'value': 'v5'})
        for producer in ('east', 'west'):
            buffer.apply({'op': 'watermark', 'producer': producer,
                          'time': 5})
        port = self.start_server(buffer)
        drain_conn = self.connect(port)
        reader_conn = self.connect(port)

        fault = FaultStorage(buffer)
        fault.stall()

        def slow_drain():
            return drain_conn.send('drain')

        writer = Thread(target=slow_drain)
        writer.start()
        fault.wait_stalled()
        try:
            start = time.monotonic()
            replay = reader_conn.send('replay', after=0, limit=128)
            read_elapsed = time.monotonic() - start
            self.assertEqual((replay['first'], replay['last']), (1, 4))

            start = time.monotonic()
            page = reader_conn.send('read_report', report_id=1,
                                    after=0, limit=128)
            report_elapsed = time.monotonic() - start
            self.assertEqual([event['seq']
                              for event in page['events']], [1, 2, 3, 4])

            start = time.monotonic()
            rejected = reader_conn.send('ack', through=5)
            reject_elapsed = time.monotonic() - start
            self.assertEqual(rejected,
                             {'error': 'ack beyond committed sequence'})

            self.assertLess(read_elapsed, 1.0)
            self.assertLess(report_elapsed, 1.0)
            self.assertLess(reject_elapsed, 1.0)
        finally:
            fault.release()
            writer.join(timeout=5)

    # ---------------------------------------------------- failed drain rollback
    def test_failed_drain_has_no_side_effect_and_retry_publishes_once(self):
        path = self.path('rollback')
        buffer = self.make(name='rollback')
        self.seed_four_published_acked_to_one(buffer)
        buffer.apply({'op': 'open_report'})
        buffer.apply({'op': 'offer', 'producer': 'east', 'time': 5,
                      'value': 'v5'})
        for producer in ('east', 'west'):
            buffer.apply({'op': 'watermark', 'producer': producer,
                          'time': 5})

        fault = FaultStorage(buffer)
        fault.stall()
        holder = {}

        def do_drain():
            try:
                holder['reply'] = buffer.apply({'op': 'drain'})
            except StorageUnavailable as error:
                holder['error'] = error

        writer = Thread(target=do_drain)
        writer.start()
        fault.wait_stalled()
        # During the stalled attempt the committed state is untouched.
        replay = buffer.apply({'op': 'replay', 'after': 0, 'limit': 128})
        self.assertEqual((replay['first'], replay['last']), (1, 4))
        fault.fail_once()
        writer.join(timeout=5)
        self.assertIsInstance(holder['error'], StorageUnavailable)

        # No in-memory side effect: the event is still pending, the
        # frontier did not move and no seq 5 exists.
        self.assertEqual(len(buffer.queue), 1)
        self.assertEqual(buffer.frontier, 4)
        self.assertEqual(buffer.next_seq, 5)
        replay = buffer.apply({'op': 'replay', 'after': 0, 'limit': 128})
        self.assertEqual((replay['first'], replay['last']), (1, 4))

        # The failed write is not recoverable after a reopen either.
        buffer.close()
        reopened = self.reopen(path)
        self.assertEqual(len(reopened.queue), 1)
        self.assertEqual(reopened.frontier, 4)
        self.assertEqual(reopened.next_seq, 5)
        replay = reopened.apply({'op': 'replay', 'after': 0, 'limit': 128})
        self.assertEqual((replay['first'], replay['last']), (1, 4))
        page = reopened.apply({'op': 'read_report', 'report_id': 1,
                               'after': 0, 'limit': 128})
        self.assertEqual((page['first'], page['last']), (1, 4))

        # Storage recovered: the retry publishes exactly seq 5 and only
        # now evicts seq 1 from the live window.
        drained = reopened.apply({'op': 'drain'})
        self.assertEqual([event['seq'] for event in drained['events']], [5])
        self.assertEqual(drained['frontier'], 5)
        window = reopened.apply({'op': 'replay', 'after': 1, 'limit': 128})
        self.assertEqual((window['first'], window['last']), (2, 5))
        self.assertNotIn('error', window)
        self.assertEqual([event['seq'] for event in window['events']],
                         [2, 3, 4, 5])

    def test_failed_write_returns_storage_unavailable_over_open_tcp(self):
        path = self.path('tcp-rollback')
        buffer = self.make(name='tcp-rollback')
        self.seed_four_published_acked_to_one(buffer)
        buffer.apply({'op': 'offer', 'producer': 'east', 'time': 5,
                      'value': 'v5'})
        for producer in ('east', 'west'):
            buffer.apply({'op': 'watermark', 'producer': producer,
                          'time': 5})
        port = self.start_server(buffer)
        conn = self.connect(port)
        fault = FaultStorage(buffer)
        fault.stall()
        holder = {}

        def do_drain():
            holder['reply'] = conn.send('drain')

        writer = Thread(target=do_drain)
        writer.start()
        fault.wait_stalled()
        fault.fail_once()
        writer.join(timeout=5)
        self.assertEqual(holder['reply'],
                         {'error': 'storage unavailable'})
        # The same connection still works after the explicit failure.
        follow = conn.send('replay', after=0, limit=128)
        self.assertEqual((follow['first'], follow['last']), (1, 4))
        recovered = conn.send('drain')
        self.assertEqual([event['seq']
                          for event in recovered['events']], [5])

    def test_failed_ack_does_not_advance_ack_progress(self):
        path = self.path('ack-rollback')
        buffer = self.make(name='ack-rollback')
        self.seed_four_published_acked_to_one(buffer)
        fault = FaultStorage(buffer)
        fault.stall()
        holder = {}

        def do_ack():
            try:
                holder['reply'] = buffer.apply({'op': 'ack',
                                                'through': 3})
            except StorageUnavailable as error:
                holder['error'] = error

        writer = Thread(target=do_ack)
        writer.start()
        fault.wait_stalled()
        # The uncommitted ack is not visible while stalled.
        self.assertEqual(buffer.acked_through, 1)
        fault.fail_once()
        writer.join(timeout=5)
        self.assertIsInstance(holder['error'], StorageUnavailable)
        self.assertEqual(buffer.acked_through, 1)
        buffer.close()
        reopened = self.reopen(path)
        self.assertEqual(reopened.acked_through, 1)
        self.assertEqual(reopened.apply({'op': 'ack', 'through': 3}),
                         {'acked': 3})

    # ------------------------------------------------- full capacity-4 scenario
    def test_capacity_four_fault_acceptance_scenario(self):
        path = self.path('accept')
        buffer = self.make(name='accept')
        self.seed_four_published_acked_to_one(buffer)
        opened = buffer.apply({'op': 'open_report'})
        report_id = opened['report_id']

        # Time-5 event becomes publishable.
        buffer.apply({'op': 'offer', 'producer': 'east', 'time': 5,
                      'value': 'v5'})
        for producer in ('east', 'west'):
            buffer.apply({'op': 'watermark', 'producer': producer,
                          'time': 5})

        # First drain stalls inside its persistence sync.
        fault = FaultStorage(buffer)
        fault.stall()
        first = {}
        writer = Thread(target=lambda: first.update(
            reply=buffer.apply({'op': 'drain'})))
        writer.start()
        fault.wait_stalled()
        replay = buffer.apply({'op': 'replay', 'after': 0, 'limit': 128})
        self.assertEqual((replay['first'], replay['last']), (1, 4))
        report = buffer.apply({'op': 'read_report',
                               'report_id': report_id,
                               'after': 0, 'limit': 128})
        self.assertEqual((report['first'], report['last']), (1, 4))
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'ack', 'through': 5})
        self.assertEqual(str(error.exception),
                         'ack beyond committed sequence')
        # Storage reports insufficient space: explicit failure, no effects.
        fault.fail_once()
        writer.join(timeout=5)
        self.assertEqual(buffer.frontier, 4)
        self.assertEqual(buffer.next_seq, 5)

        # Retry over the same instance publishes only seq 5 and only now
        # evicts seq 1 from the online window.
        drained = buffer.apply({'op': 'drain'})
        self.assertEqual([event['seq'] for event in drained['events']], [5])
        self.assertEqual(drained['frontier'], 5)
        window = buffer.apply({'op': 'replay', 'after': 0, 'limit': 128})
        self.assertEqual((window['first'], window['last']), (2, 5))

        # Ack through 2, then make the next drain hit space shortage again.
        buffer.apply({'op': 'ack', 'through': 2})
        buffer.apply({'op': 'offer', 'producer': 'east', 'time': 6,
                      'value': 'v6'})
        for producer in ('east', 'west'):
            buffer.apply({'op': 'watermark', 'producer': producer,
                          'time': 6})
        fault.stall()
        second = {}
        writer = Thread(target=lambda: second.update(
            reply=buffer.apply({'op': 'drain'})))
        writer.start()
        fault.wait_stalled()
        fault.fail_once()
        writer.join(timeout=5)
        self.assertEqual(buffer.frontier, 5)
        self.assertEqual(buffer.next_seq, 6)

        # Client stops the process immediately after the explicit failure
        # and reopens the same directory.
        buffer.close()
        reopened = self.reopen(path)
        window = reopened.apply({'op': 'replay', 'after': 0,
                                 'limit': 128})
        self.assertEqual((window['first'], window['last']), (2, 5))
        report = reopened.apply({'op': 'read_report',
                                 'report_id': report_id,
                                 'after': 0, 'limit': 128})
        self.assertEqual((report['first'], report['last']), (1, 4))
        self.assertEqual(reopened.frontier, 5)
        self.assertEqual(reopened.next_seq, 6)
        # The next drain publishes only seq 6, exactly once.
        drained = reopened.apply({'op': 'drain'})
        self.assertEqual([event['seq'] for event in drained['events']], [6])
        self.assertEqual(drained['frontier'], 6)
        window = reopened.apply({'op': 'replay', 'after': 0, 'limit': 128})
        self.assertEqual((window['first'], window['last']), (3, 6))

    # ------------------------------------------------------- group commit timing
    def test_sixteen_concurrent_offers_meet_budget_on_slow_disk(self):
        buffer = self.make(name='slow', capacity=32, replay=32)
        # Pending starts empty; each log fsync adds a fixed 150 ms delay.
        real = buffer.storage._fsync
        log_syncs = []

        def slow_fsync(descriptor):
            if descriptor == buffer.storage.log.fileno():
                log_syncs.append(1)
                time.sleep(0.15)
            return real(descriptor)

        buffer.storage._fsync = slow_fsync
        replies = [None] * 16
        errors = []

        def offer(index):
            try:
                replies[index] = buffer.apply({
                    'op': 'offer', 'producer': 'east',
                    'time': index + 1, 'value': 't%d' % index})
            except Exception as error:  # pragma: no cover - reported below
                errors.append(error)

        start = time.monotonic()
        threads = [Thread(target=offer, args=(index,))
                   for index in range(16)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=5)
        elapsed = time.monotonic() - start
        self.assertEqual(errors, [])
        self.assertLessEqual(elapsed, 1.4)
        # The 16 offers share group-commit batches: a serial implementation
        # would need 16 log syncs (>= 2.4 s); grouping must use far fewer.
        self.assertLessEqual(len(log_syncs), 4)
        self.assertEqual(len(buffer.queue), 16)
        self.assertEqual(
            sorted(reply['queued'] for reply in replies),
            list(range(1, 17)))

        # Hard exit and reopen: the 16 acknowledged offers all survive and
        # a drain publishes each exactly once.
        buffer.close()
        reopened = self.reopen(self.path('slow'), capacity=32, replay=32)
        self.assertEqual(len(reopened.queue), 16)
        for producer in ('east', 'west'):
            reopened.apply({'op': 'watermark', 'producer': producer,
                            'time': 16})
        drained = reopened.apply({'op': 'drain'})
        self.assertEqual([event['seq'] for event in drained['events']],
                         list(range(1, 17)))
        self.assertEqual(len(reopened.queue), 0)

    def test_group_commit_over_tcp_with_sixteen_connections(self):
        buffer = self.make(name='slow-tcp', capacity=32, replay=32)
        real = buffer.storage._fsync

        def slow_fsync(descriptor):
            time.sleep(0.15)
            return real(descriptor)

        buffer.storage._fsync = slow_fsync
        port = self.start_server(buffer)
        conns = [self.connect(port) for _ in range(16)]
        replies = [None] * 16
        errors = []
        barrier = threading.Barrier(16)

        def offer(index, conn):
            try:
                barrier.wait()
                replies[index] = conn.send(
                    'offer', producer='east',
                    time=index + 1, value='t%d' % index)
            except Exception as error:  # pragma: no cover - reported below
                errors.append(repr(error))

        start = time.monotonic()
        threads = [Thread(target=offer, args=(index, conn))
                   for index, conn in enumerate(conns)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=5)
        elapsed = time.monotonic() - start
        self.assertEqual(errors, [])
        self.assertLessEqual(elapsed, 1.4)
        self.assertEqual(sorted(reply['queued'] for reply in replies),
                         list(range(1, 17)))

    # ------------------------------------------------- success visibility ordering
    def test_journal_stays_clean_through_repeated_failures(self):
        path = self.path('hygiene')
        buffer = self.make(name='hygiene')
        self.seed_four_published_acked_to_one(buffer)
        fault = FaultStorage(buffer)
        # Repeatedly fail an advancing ack; each failure must roll the
        # journal back with no torn tail and no leftover temp files.
        for through in (2, 3, 4):
            fault.stall()
            holder = {}
            writer = Thread(target=lambda t=through: holder.update(
                error=_catch(lambda: buffer.apply(
                    {'op': 'ack', 'through': t}))))
            writer.start()
            fault.wait_stalled()
            fault.fail_once()
            writer.join(timeout=5)
            self.assertIsInstance(holder['error'], StorageUnavailable)
            self.assertEqual(buffer.acked_through, 1)
            names = sorted(os.listdir(path))
            self.assertEqual(names, ['holdback.log'])
        buffer.close()
        # Reopen reads a clean journal: no torn tail, still acked only to 1.
        reopened = self.reopen(path)
        self.assertEqual(reopened.acked_through, 1)
        self.assertEqual(len(reopened.replay), 4)

    def test_failed_compaction_rolls_back_without_losing_committed_state(self):
        path = self.path('compact-fail')
        buffer = self.make(name='compact-fail')
        self.seed_four_published_acked_to_one(buffer)
        committed_offset = buffer.storage.offset
        committed_tail = buffer.next_seq - 1
        east_watermark = buffer.watermarks['east']

        # Arm a storage fault, then drive a batch whose journal growth
        # crosses the quarter-budget trigger so the group commit compacts
        # the snapshot before appending.  Shrink the trigger temporarily to
        # make the branch deterministic without forging thousands of rows.
        original_quarter = buffer.storage.budget
        buffer.storage.budget = max(1, committed_offset) * 3
        try:
            fault = FaultStorage(buffer)
            fault.stall()
            holder = {}
            writer = Thread(target=lambda: holder.update(
                error=_catch(lambda: buffer.apply(
                    {'op': 'watermark', 'producer': 'east', 'time': 950}))))
            writer.start()
            fault.wait_stalled()
            fault.fail_once(any_sync=True)
            writer.join(timeout=5)
        finally:
            buffer.storage.budget = original_quarter
        self.assertIsInstance(holder['error'], StorageUnavailable)
        # The rejected watermark never applied; the journal retained its
        # committed prefix and no temp file survived.
        self.assertEqual(buffer.watermarks['east'], east_watermark)
        self.assertEqual(buffer.storage.offset, committed_offset)
        self.assertEqual(sorted(os.listdir(path)), ['holdback.log'])
        self.assertEqual(buffer.next_seq - 1, committed_tail)
        buffer.close()
        reopened = self.reopen(path)
        self.assertEqual(reopened.watermarks['east'], east_watermark)
        self.assertEqual(reopened.next_seq - 1, committed_tail)
        self.assertEqual(reopened.acked_through, 1)
        self.assertEqual(len(reopened.replay), 4)
        # Recovery: a later write persists and compacts cleanly.
        reopened.apply({'op': 'watermark', 'producer': 'east', 'time': 950})
        self.assertEqual(reopened.watermarks['east'], 950)

    def test_group_commit_keeps_directory_within_budget(self):
        path = self.path('budget')
        buffer = self.make(name='budget', capacity=64, replay=64)
        budget = 256 * 1024 + 4096 * (64 + 2 * 64)
        for round_no in range(3):
            threads = []

            def offer(index, round_no=round_no):
                buffer.apply({'op': 'offer', 'producer': 'east',
                              'time': round_no * 100 + index,
                              'value': 'y' * 100})

            for index in range(16):
                threads.append(Thread(target=offer, args=(index,)))
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(timeout=10)
            self.assertEqual(len(buffer.queue), (round_no + 1) * 16)
            self.assertLessEqual(
                sum(os.path.getsize(os.path.join(path, name))
                    for name in os.listdir(path)
                    if os.path.isfile(os.path.join(path, name))),
                budget)
        self.assertEqual(sorted(os.listdir(path)), ['holdback.log'])

    def test_mixed_concurrent_writes_stay_consistent_and_durable(self):
        buffer = self.make(name='stress', capacity=32, replay=32)
        # Offers must stay strictly above the current watermark/frontier,
        # so workers offer at high, distinct times; no drain can release
        # them (the watermark stays at -1), which keeps the accounting
        # simple while offers and idempotent acks race on the disk.
        errors = []

        def worker(index):
            try:
                producer = 'east' if index % 2 == 0 else 'west'
                buffer.apply({'op': 'offer', 'producer': producer,
                              'time': 1000 + index,
                              'value': 'w%d' % index})
                if index % 2 == 1:
                    # A legal no-op ack (nothing published yet) still enters
                    # the group-commit path and waits on durability.
                    buffer.apply({'op': 'ack', 'through': 0})
                else:
                    # A drain that publishes nothing but races the batches.
                    buffer.apply({'op': 'drain'})
            except Exception as error:  # pragma: no cover - reported below
                errors.append((index, repr(error)))

        threads = [Thread(target=worker, args=(index,))
                   for index in range(24)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)
        self.assertEqual(errors, [])
        # Every offer is durably queued, none were lost or double counted.
        self.assertEqual(len(buffer.queue), 24)
        self.assertEqual(buffer.next_seq, 1)
        self.assertEqual(sorted(item[0] for item in buffer.queue),
                         list(range(1000, 1024)))

    # ------------------------------------------------- success visibility ordering
    def test_later_request_sees_earlier_success(self):
        buffer = self.make()
        buffer.apply({'op': 'offer', 'producer': 'east', 'time': 1,
                      'value': 'a'})
        # A later request observes the successful write's full effect.
        self.assertEqual(len(buffer.queue), 1)
        for producer in ('east', 'west'):
            buffer.apply({'op': 'watermark', 'producer': producer,
                          'time': 1})
        drained = buffer.apply({'op': 'drain'})
        self.assertEqual(drained['events'][0]['seq'], 1)
        self.assertEqual(
            buffer.apply({'op': 'replay', 'after': 0, 'limit': 128})
            ['events'][0]['seq'], 1)

    def test_successful_writes_survive_reopen_alongside_failed_one(self):
        path = self.path('mixed')
        buffer = self.make(name='mixed')
        self.seed_four_published_acked_to_one(buffer)
        # A committed ack that must be preserved.
        buffer.apply({'op': 'ack', 'through': 2})
        # Then a failed offer attempt (queue is full, so this is rejected
        # before storage; next force a durable-write failure on an ack).
        fault = FaultStorage(buffer)
        fault.stall()
        holder = {}
        writer = Thread(target=lambda: holder.update(
            reply=None,
            error=_catch(lambda: buffer.apply({'op': 'ack',
                                               'through': 4}))))
        writer.start()
        fault.wait_stalled()
        fault.fail_once()
        writer.join(timeout=5)
        self.assertIsInstance(holder['error'], StorageUnavailable)
        buffer.close()
        reopened = self.reopen(path)
        # The earlier successful ack survives; the failed one never landed.
        self.assertEqual(reopened.acked_through, 2)

    # ------------------------------------------------------- real SIGKILL restart
    def test_subprocess_sigkill_keeps_only_acknowledged_writes(self):
        path = self.path('kill')
        port = free_port()
        proc = self._spawn_server(path, port)
        try:
            client = self.connect(port)
            for n in range(1, 5):
                self.assertEqual(
                    client.send('offer', producer='east', time=n,
                                value='k%d' % n),
                    {'queued': n})
            for producer in ('east', 'west'):
                client.send('watermark', producer=producer, time=4)
            drained = client.send('drain')
            self.assertEqual([event['seq']
                              for event in drained['events']],
                             [1, 2, 3, 4])
            client.send('ack', through=2)
        finally:
            client.close()
            self.clients.remove(client)
        proc.kill()
        proc.wait(timeout=10)
        self.procs.remove(proc)

        port2 = free_port()
        proc2 = self._spawn_server(path, port2)
        try:
            client = self.connect(port2)
            replay = client.send('replay', after=0, limit=128)
            self.assertEqual((replay['first'], replay['last']), (1, 4))
            self.assertEqual(client.send('ack', through=2),
                             {'acked': 2})
            # Offer first, then advance both watermarks past its time.
            client.send('offer', producer='east', time=5, value='k5')
            for producer in ('east', 'west'):
                client.send('watermark', producer=producer, time=6)
            drained = client.send('drain')
            self.assertEqual([event['seq']
                              for event in drained['events']], [5])
        finally:
            client.close()
            self.clients.remove(client)
            proc2.terminate()
            try:
                proc2.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc2.kill()
                proc2.wait(timeout=10)
            if proc2 in self.procs:
                self.procs.remove(proc2)

    def _spawn_server(self, path, port):
        log_path = os.path.join(self.tmp, 'server-%d.log' % port)
        with open(log_path, 'wb') as log:
            proc = subprocess.Popen(
                [sys.executable, '-B', HOLDBACK_PY, 'east', 'west',
                 '--capacity', '4', '--replay-capacity', '4',
                 '--state-dir', path, '--port', str(port)],
                stdout=log, stderr=subprocess.STDOUT, cwd=PROJECT_DIR)
        self.procs.append(proc)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                with open(log_path, 'rb') as handle:
                    output = handle.read().decode('utf-8', 'replace')
                raise AssertionError('server exited early: %s' % output)
            try:
                with socket.create_connection(('127.0.0.1', port),
                                              timeout=1):
                    return proc
            except OSError:
                time.sleep(0.02)
        proc.kill()
        raise AssertionError('server did not start')


def _catch(func):
    try:
        return func()
    except Exception as error:
        return error


if __name__ == '__main__':
    unittest.main()
