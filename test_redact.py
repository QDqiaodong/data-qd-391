"""Tests for producer-cutoff payload redaction (retention erasure).

Covers the ``retention_erase=True`` opt-in, the ``redact`` protocol op,
placeholder semantics for pending/published/report events, the erase-first
offer gate and serial-floor rules, restart durability (including reopening
without the switch), the single-instance restriction, budget hygiene, TCP
behaviour across connections and a real SIGKILL/restart acceptance run.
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
from threading import Thread

from holdback import Holdback, REDACTED, Server

PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
HOLDBACK_PY = os.path.join(PROJECT_DIR, 'holdback.py')

EAST_SECRET_1 = 'EAST-BODY-TIME-1-SECRET-aaaa'
WEST_SECRET_1 = 'WEST-BODY-TIME-1-SECRET-bbbb'
WEST_SECRET_3 = 'WEST-BODY-TIME-3-SECRET-cccc'
EAST_SECRET_3 = 'EAST-BODY-TIME-3-SECRET-dddd'
EAST_NEW_6 = 'EAST-BODY-TIME-6-AFTER-eeee'


def free_port():
    with socket.socket() as probe:
        probe.bind(('127.0.0.1', 0))
        return probe.getsockname()[1]


def regular_files(path):
    return [os.path.join(path, name) for name in os.listdir(path)
            if os.path.isfile(os.path.join(path, name))]


def directory_bytes(path):
    return sum(os.path.getsize(p) for p in regular_files(path))


def file_contains(path, needle):
    for full in regular_files(path):
        with open(full, 'rb') as handle:
            if needle.encode('utf-8') in handle.read():
                return True
    return False


class TcpClient:
    def __init__(self, port, timeout=5):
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


class RedactionCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix='redact-test-')
        self.buffers = []
        self.clients = []
        self.procs = []
        self.servers = []
        self.threads = []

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

    def make(self, name='state', retention_erase=True, **kw):
        params = dict(producers=('east', 'west'), capacity=4,
                      state_dir=self.path(name), replay_capacity=4,
                      retention_erase=retention_erase)
        params.update(kw)
        buffer = Holdback(**params)
        self.buffers.append(buffer)
        return buffer

    def reopen(self, path, retention_erase=True, **kw):
        params = dict(producers=('east', 'west'), capacity=4, state_dir=path,
                      replay_capacity=4, retention_erase=retention_erase)
        params.update(kw)
        buffer = Holdback(**params)
        self.buffers.append(buffer)
        return buffer

    def start_server(self, buffer):
        server = Server(0, buffer)
        thread = Thread(target=server.serve_forever,
                        kwargs={'poll_interval': .02}, daemon=True)
        thread.start()
        self.servers.append((server, thread))
        return server.server_address[1]

    def connect(self, port):
        client = TcpClient(port)
        self.clients.append(client)
        return client

    def seed_acceptance_state(self, buffer, east_first=True):
        """Time-1 published pair + open report + two queued time-3 events.

        East's time-3 event carries serial 11.  Watermarks stay at 1.
        """
        buffer.apply({'op': 'offer', 'producer': 'east', 'time': 1,
                      'value': EAST_SECRET_1})
        buffer.apply({'op': 'offer', 'producer': 'west', 'time': 1,
                      'value': WEST_SECRET_1})
        buffer.apply({'op': 'watermark', 'producer': 'east', 'time': 1})
        buffer.apply({'op': 'watermark', 'producer': 'west', 'time': 1})
        drained = buffer.apply({'op': 'drain'})
        self.assertEqual([e['seq'] for e in drained['events']], [1, 2])
        opened = buffer.apply({'op': 'open_report'})
        self.assertEqual(opened, {'report_id': 1, 'first': 1, 'last': 2})
        if east_first:
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': 3,
                          'value': EAST_SECRET_3, 'serial': 11})
            buffer.apply({'op': 'offer', 'producer': 'west', 'time': 3,
                          'value': WEST_SECRET_3})
        else:
            buffer.apply({'op': 'offer', 'producer': 'west', 'time': 3,
                          'value': WEST_SECRET_3})
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': 3,
                          'value': EAST_SECRET_3, 'serial': 11})
        return opened

    # ------------------------------------------------------------- validation
    def test_flag_requires_persistent_and_rejects_standby(self):
        with self.assertRaises(ValueError):
            Holdback(('east', 'west'), retention_erase=True)
        path = self.path('standby')
        with self.assertRaises(ValueError):
            Holdback(('east', 'west'), capacity=4, state_dir=path,
                     replay_capacity=4, standby=True, retention_erase=True)
        # A standby opened against an erase-marked directory is refused too.
        buffer = self.make(name='marked')
        buffer.apply({'op': 'redact', 'producer': 'east', 'through': 1})
        buffer.close()
        self.buffers.remove(buffer)
        with self.assertRaises(ValueError):
            standby = Holdback(('east', 'west'), capacity=4,
                               state_dir=os.path.join(self.tmp, 'marked'),
                               replay_capacity=4, standby=True)
            self.buffers.append(standby)

    def test_redact_validation_and_monotone_boundary(self):
        buffer = self.make()
        self.assertEqual(
            buffer.apply({'op': 'redact', 'producer': 'east',
                          'through': 5}),
            {'redacted_through': 5})
        # Repeated and smaller legal requests return the existing boundary.
        self.assertEqual(
            buffer.apply({'op': 'redact', 'producer': 'east',
                          'through': 5}),
            {'redacted_through': 5})
        self.assertEqual(
            buffer.apply({'op': 'redact', 'producer': 'east',
                          'through': 2}),
            {'redacted_through': 5})
        # A larger boundary advances; the other producer is independent.
        self.assertEqual(
            buffer.apply({'op': 'redact', 'producer': 'east',
                          'through': 9}),
            {'redacted_through': 9})
        self.assertEqual(
            buffer.apply({'op': 'redact', 'producer': 'west',
                          'through': 0}),
            {'redacted_through': 0})
        self.assertEqual(buffer.redactions,
                         {'east': 9, 'west': 0})
        before = dict(buffer.redactions)
        for bad in ({'producer': 'north', 'through': 1},
                    {'producer': 'east', 'through': -1},
                    {'producer': 'east', 'through': 2**63},
                    {'producer': 'east', 'through': '5'},
                    {'producer': 'east', 'through': 1.5},
                    {'producer': 'east', 'through': True},
                    {'producer': 'east'},
                    {'through': 5},
                    {}):
            with self.assertRaises(ValueError):
                buffer.apply({'op': 'redact', **bad})
        self.assertEqual(buffer.redactions, before)

    def test_redact_unknown_op_without_flag(self):
        path = self.path('plain')
        plain = Holdback(('east', 'west'), capacity=4, state_dir=path,
                         replay_capacity=4)
        self.buffers.append(plain)
        with self.assertRaises(ValueError) as error:
            plain.apply({'op': 'redact', 'producer': 'east', 'through': 1})
        self.assertEqual(str(error.exception), 'unknown operation')
        # The original interface and behavior are untouched.
        plain.apply({'op': 'offer', 'producer': 'east', 'time': 1,
                     'value': 'keep'})
        plain.apply({'op': 'watermark', 'producer': 'east', 'time': 1})
        plain.apply({'op': 'watermark', 'producer': 'west', 'time': 1})
        self.assertEqual(plain.apply({'op': 'drain'})['events'][0]['value'],
                         'keep')

    def test_handoff_ops_refused_in_erase_mode(self):
        buffer = self.make()
        for op in ('prepare_handoff', 'handoff_status', 'promote'):
            message = {'op': op}
            if op == 'prepare_handoff':
                message['port'] = free_port()
            with self.assertRaises(ValueError) as error:
                buffer.apply(message)
            self.assertEqual(str(error.exception),
                             'retention erase mode is single-instance only')

    # ------------------------------------------------------------- scrubbing
    def test_redact_wipes_all_copies_immediately_and_keeps_others(self):
        path = self.path('wipe')
        buffer = Holdback(('east', 'west'), capacity=4, state_dir=path,
                          replay_capacity=4, retention_erase=True)
        self.buffers.append(buffer)
        self.seed_acceptance_state(buffer)
        # A second, already closed report leaves a persisted remnant too.
        buffer.apply({'op': 'close_report', 'report_id': 1})
        buffer.apply({'op': 'open_report'})
        # Before redaction the secrets are plainly on disk.
        self.assertTrue(file_contains(path, EAST_SECRET_1))
        self.assertTrue(file_contains(path, EAST_SECRET_3))
        self.assertTrue(file_contains(path, WEST_SECRET_1))
        reply = buffer.apply({'op': 'redact', 'producer': 'east',
                              'through': 5})
        self.assertEqual(reply, {'redacted_through': 5})
        # At the success reply every regular file is clean of east bodies.
        for secret in (EAST_SECRET_1, EAST_SECRET_3):
            self.assertFalse(file_contains(path, secret),
                             'erased body still present in directory')
        # West bodies (same event times, different producer) survive.
        self.assertTrue(file_contains(path, WEST_SECRET_1))
        self.assertTrue(file_contains(path, WEST_SECRET_3))
        # No temp files remain; the directory holds exactly the journal.
        self.assertEqual(sorted(os.listdir(path)), ['holdback.log'])
        with open(os.path.join(path, 'holdback.log'), 'rb') as handle:
            snapshot = json.loads(handle.read())
        self.assertEqual(snapshot['kind'], 'snapshot')
        self.assertTrue(snapshot['retention_erase'])
        self.assertEqual(snapshot['redactions'], {'east': 5})
        # The closed report (id 1) and the open report (id 2) are both scrubbed.
        for saved_report in snapshot['reports']:
            for event in saved_report['events']:
                if event['producer'] == 'east':
                    self.assertEqual(event, {'seq': event['seq'],
                                            'time': event['time'],
                                            'producer': 'east',
                                            'redacted': True})
                    self.assertNotIn('value', event)

    def test_enable_flag_on_existing_plain_directory(self):
        path = self.path('upgrade')
        old = Holdback(('east', 'west'), capacity=4, state_dir=path,
                       replay_capacity=4)
        self.buffers.append(old)
        old.apply({'op': 'offer', 'producer': 'east', 'time': 1,
                   'value': EAST_SECRET_1})
        old.apply({'op': 'offer', 'producer': 'west', 'time': 1,
                   'value': WEST_SECRET_1})
        old.apply({'op': 'watermark', 'producer': 'east', 'time': 1})
        old.apply({'op': 'watermark', 'producer': 'west', 'time': 1})
        old.apply({'op': 'drain'})
        old.apply({'op': 'open_report'})
        old.close()
        self.buffers.remove(old)
        self.assertTrue(file_contains(path, EAST_SECRET_1))
        # Directly enable erasure on the existing directory.
        upgraded = self.reopen(path, retention_erase=True)
        self.assertTrue(upgraded.retention_erase)
        self.assertEqual(
            upgraded.apply({'op': 'redact', 'producer': 'east',
                            'through': 1}),
            {'redacted_through': 1})
        self.assertFalse(file_contains(path, EAST_SECRET_1))
        self.assertTrue(file_contains(path, WEST_SECRET_1))
        # The open report now returns the placeholder at the same position.
        page = upgraded.apply({'op': 'read_report', 'report_id': 1,
                               'after': 0, 'limit': 128})
        self.assertEqual(page['first'], 1)
        self.assertEqual(page['last'], 2)
        self.assertEqual(page['events'][0],
                         {'seq': 1, 'time': 1, 'producer': 'east',
                          'redacted': True})
        self.assertEqual(page['events'][1]['value'], WEST_SECRET_1)

    # ------------------------------------------------------------- semantics
    def test_acceptance_flow_in_process(self):
        path = self.path('accept')
        buffer = self.make(name='accept')
        # West's time-3 event is queued first; east's serial-11 event second,
        # matching the acceptance ordering (west then east at time 3).
        self.seed_acceptance_state(buffer, east_first=False)
        self.assertEqual(
            buffer.apply({'op': 'redact', 'producer': 'east', 'through': 5}),
            {'redacted_through': 5})

        # Pending slots are unchanged: two time-3 entries remain with their
        # original orders; the east payload is the marker only.
        self.assertEqual(len(buffer.queue), 2)
        queued = {(p, t): (order, v) for t, order, p, v in buffer.queue}
        self.assertEqual(queued[('east', 3)][1], REDACTED)
        self.assertEqual(queued[('west', 3)][1], WEST_SECRET_3)

        # With watermarks still at 1 the time-3 group does not publish and
        # the frontier stops one before it: no shortening or early release.
        blocked = buffer.apply({'op': 'drain'})
        self.assertEqual(blocked['events'], [])
        self.assertEqual(blocked['frontier'], 2)
        self.assertEqual(len(buffer.queue), 2)
        self.assertEqual(buffer.next_seq, 3)

        # Erase-first gate, including the serial-11 retry from the scenario.
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': 4,
                          'value': 'backfill'})
        self.assertEqual(str(error.exception), 'retention erased')
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': 3,
                          'value': EAST_SECRET_3, 'serial': 11})
        self.assertEqual(str(error.exception), 'retention erased')
        # The serial floor survives scrubbing: same serial outside the
        # boundary is a conflict; a smaller serial is stale.  Neither
        # rejection consumes a serial or enqueues anything.
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': 6,
                          'value': 'changed', 'serial': 11})
        self.assertEqual(str(error.exception), 'offer serial conflict')
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': 6,
                          'value': 'older', 'serial': 10})
        self.assertEqual(str(error.exception), 'stale offer serial')
        self.assertEqual(len(buffer.queue), 2)

        # Audit/report reads keep identity and interval, swap the body.
        live = buffer.apply({'op': 'replay', 'after': 0, 'limit': 128})
        self.assertEqual((live['first'], live['last']), (1, 2))
        self.assertEqual(live['events'][0],
                         {'seq': 1, 'time': 1, 'producer': 'east',
                          'redacted': True})
        self.assertEqual(live['events'][1],
                         {'seq': 2, 'time': 1, 'producer': 'west',
                          'value': WEST_SECRET_1})
        report = buffer.apply({'op': 'read_report', 'report_id': 1,
                               'after': 0, 'limit': 128})
        self.assertEqual(report['events'], live['events'])

        # Confirm the old prefix and advance watermarks; the time-3 pair
        # releases in original arrival order with contiguous seq assignment.
        self.assertEqual(buffer.apply({'op': 'ack', 'through': 2}),
                         {'acked': 2})
        self.assertEqual(
            buffer.apply({'op': 'watermark', 'producer': 'east',
                          'time': 3}),
            {'watermark': 3})
        self.assertEqual(
            buffer.apply({'op': 'watermark', 'producer': 'west',
                          'time': 3}),
            {'watermark': 3})
        released = buffer.apply({'op': 'drain'})
        self.assertEqual(released['frontier'], 3)
        self.assertEqual(
            released['events'],
            [{'seq': 3, 'time': 3, 'producer': 'west',
              'value': WEST_SECRET_3},
             {'seq': 4, 'time': 3, 'producer': 'east',
              'redacted': True}])
        self.assertEqual(buffer.next_seq, 5)
        self.assertEqual(len(buffer.queue), 0)
        # The open report is still paged with its frozen interval and the
        # redacted original position.
        report_page = buffer.apply({'op': 'read_report', 'report_id': 1,
                                    'after': 1, 'limit': 1})
        self.assertEqual(report_page['first'], 1)
        self.assertEqual(report_page['last'], 2)
        self.assertEqual(report_page['events'][0]['seq'], 2)

        # Boundary-outside new data publishes normally afterwards; a new
        # larger serial occupies the retained floor and retries are idempotent.
        self.assertEqual(
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': 6,
                          'value': EAST_NEW_6, 'serial': 12}),
            {'queued': 1})
        self.assertEqual(
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': 6,
                          'value': EAST_NEW_6, 'serial': 12}),
            {'queued': 1})
        self.assertEqual(
            buffer.apply({'op': 'watermark', 'producer': 'east',
                          'time': 6}),
            {'watermark': 6})
        self.assertEqual(
            buffer.apply({'op': 'watermark', 'producer': 'west',
                          'time': 6}),
            {'watermark': 6})
        later = buffer.apply({'op': 'drain'})
        self.assertEqual(
            [(e['seq'], e['time'], e.get('value'), e.get('redacted'))
             for e in later['events']],
            [(5, 6, EAST_NEW_6, None)])
        # The directory budget still holds.
        self.assertLessEqual(directory_bytes(path),
                             256 * 1024 + 4096 * (4 + 2 * 4))

    def test_time3_group_order_is_arrival_order_either_way(self):
        for east_first in (True, False):
            path = self.path('order-%s' % east_first)
            buffer = Holdback(('east', 'west'), capacity=4, state_dir=path,
                              replay_capacity=4, retention_erase=True)
            self.buffers.append(buffer)
            self.seed_acceptance_state(buffer, east_first=east_first)
            buffer.apply({'op': 'redact', 'producer': 'east', 'through': 5})
            buffer.apply({'op': 'ack', 'through': 2})
            buffer.apply({'op': 'watermark', 'producer': 'east', 'time': 3})
            buffer.apply({'op': 'watermark', 'producer': 'west', 'time': 3})
            released = buffer.apply({'op': 'drain'})
            times_producers = [(e['seq'], e['producer'],
                                'redacted' if 'redacted' in e else 'value')
                               for e in released['events']]
            if east_first:
                self.assertEqual(times_producers,
                                 [(3, 'east', 'redacted'),
                                  (4, 'west', 'value')])
            else:
                self.assertEqual(times_producers,
                                 [(3, 'west', 'value'),
                                  (4, 'east', 'redacted')])

    def test_boundary_beyond_all_times_and_watermark(self):
        buffer = self.make()
        self.seed_acceptance_state(buffer)
        self.assertEqual(
            buffer.apply({'op': 'redact', 'producer': 'east',
                          'through': 10_000}),
            {'redacted_through': 10_000})
        # Every east event (published and queued) is a placeholder.
        self.assertTrue(all(v is REDACTED for t, o, p, v in buffer.queue
                            if p == 'east'))
        self.assertEqual(buffer.replay[1]['redacted'], True)
        # Even an offer at the boundary time is refused; just above is free.
        with self.assertRaises(ValueError):
            buffer.apply({'op': 'offer', 'producer': 'east',
                          'time': 10_000, 'value': 'x'})
        self.assertEqual(
            buffer.apply({'op': 'offer', 'producer': 'east',
                          'time': 10_001, 'value': 'outside'}),
            {'queued': 3})

    def test_gate_precedes_full_capacity_and_serial(self):
        buffer = self.make(capacity=2, replay_capacity=2)
        buffer.apply({'op': 'offer', 'producer': 'east', 'time': 1,
                      'value': 'a', 'serial': 1})
        buffer.apply({'op': 'offer', 'producer': 'east', 'time': 2,
                      'value': 'b'})
        # Queue is full; redact the range covering both.
        buffer.apply({'op': 'redact', 'producer': 'east', 'through': 2})
        # In-range retry of serial 1 would otherwise be an idempotent receipt
        # and the queue-full check would fire for a fresh serial; the erase
        # gate wins over both.
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': 1,
                          'value': 'a', 'serial': 1})
        self.assertEqual(str(error.exception), 'retention erased')
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': 2,
                          'value': 'c', 'serial': 99})
        self.assertEqual(str(error.exception), 'retention erased')
        # Rejected offers consumed no serial: serial 3 outside still works and
        # the queue-full capacity check is then the only obstacle once the
        # time is outside the boundary.
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': 3,
                          'value': 'd', 'serial': 3})
        self.assertEqual(str(error.exception), 'holdback queue full')

    def test_identical_body_under_other_producer_is_preserved(self):
        path = self.path('same-body')
        buffer = self.make(name='same-body')
        shared = 'SAME-PAYLOAD-BYTES-zzzz'
        buffer.apply({'op': 'offer', 'producer': 'east', 'time': 1,
                      'value': shared})
        buffer.apply({'op': 'offer', 'producer': 'west', 'time': 1,
                      'value': shared})
        buffer.apply({'op': 'watermark', 'producer': 'east', 'time': 1})
        buffer.apply({'op': 'watermark', 'producer': 'west', 'time': 1})
        drained = buffer.apply({'op': 'drain'})
        self.assertEqual([e['seq'] for e in drained['events']], [1, 2])
        buffer.apply({'op': 'open_report'})
        buffer.apply({'op': 'redact', 'producer': 'east', 'through': 1})
        # The shared bytes still exist because west's copy is retained.
        self.assertTrue(file_contains(path, shared))
        replay = buffer.apply({'op': 'replay', 'after': 0, 'limit': 128})
        by_producer = {e['producer']: e for e in replay['events']}
        self.assertEqual(by_producer['east'],
                         {'seq': 1, 'time': 1, 'producer': 'east',
                          'redacted': True})
        self.assertEqual(by_producer['west'],
                         {'seq': 2, 'time': 1, 'producer': 'west',
                          'value': shared})
        report = buffer.apply({'op': 'read_report', 'report_id': 1,
                               'after': 0, 'limit': 128})
        self.assertEqual(report['events'][1]['value'], shared)

    def test_tcp_redact_retry_returns_committed_boundary(self):
        path = self.path('tcp-retry')
        buffer = self.make(name='tcp-retry')
        port = self.start_server(buffer)
        client = self.connect(port)
        self.assertEqual(client.send('redact', producer='east', through=42),
                         {'redacted_through': 42})
        # Simulate a lost reply: the same request on the same (or another)
        # connection observes the already effective boundary.
        self.assertEqual(client.send('redact', producer='east', through=42),
                         {'redacted_through': 42})
        other = self.connect(port)
        self.assertEqual(other.send('redact', producer='east', through=10),
                         {'redacted_through': 42})
        self.assertEqual(other.send('redact', producer='east', through=80),
                         {'redacted_through': 80})

    # ------------------------------------------------------------- restart
    def test_restart_preserves_erase_and_switch_off_does_not_bypass(self):
        path = self.path('restart-erase')
        buffer = Holdback(('east', 'west'), capacity=4, state_dir=path,
                          replay_capacity=4, retention_erase=True)
        self.buffers.append(buffer)
        self.seed_acceptance_state(buffer)
        buffer.apply({'op': 'redact', 'producer': 'east', 'through': 5})
        buffer.close()
        self.buffers.remove(buffer)

        reopened = self.reopen(path, retention_erase=True)
        self.assertEqual(reopened.redactions, {'east': 5})
        self.assertTrue(reopened.retention_erase)
        report = reopened.apply({'op': 'read_report', 'report_id': 1,
                                'after': 0, 'limit': 128})
        self.assertEqual(report['events'][0],
                         {'seq': 1, 'time': 1, 'producer': 'east',
                          'redacted': True})
        self.assertEqual(report['events'][1]['value'], WEST_SECRET_1)
        with self.assertRaises(ValueError) as error:
            reopened.apply({'op': 'offer', 'producer': 'east', 'time': 4,
                            'value': 'x'})
        self.assertEqual(str(error.exception), 'retention erased')
        reopened.close()
        self.buffers.remove(reopened)

        # Reopen with the switch explicitly OFF: the durable marker and
        # boundary still enforce erasure and the placeholders stay redacted.
        switched_off = self.reopen(path, retention_erase=False)
        self.assertTrue(switched_off.retention_erase)
        self.assertEqual(switched_off.redactions, {'east': 5})
        page = switched_off.apply({'op': 'replay', 'after': 0,
                                  'limit': 128})
        self.assertEqual(page['events'][0]['redacted'], True)
        with self.assertRaises(ValueError) as error:
            switched_off.apply({'op': 'offer', 'producer': 'east',
                               'time': 3, 'value': EAST_SECRET_3,
                               'serial': 11})
        self.assertEqual(str(error.exception), 'retention erased')
        # A further redact advance is still honored through the same op.
        self.assertEqual(
            switched_off.apply({'op': 'redact', 'producer': 'east',
                                'through': 7}),
            {'redacted_through': 7})
        switched_off.close()
        self.buffers.remove(switched_off)

        final = self.reopen(path, retention_erase=False)
        self.assertEqual(final.redactions, {'east': 7})
        self.assertFalse(file_contains(path, EAST_SECRET_1))
        self.assertFalse(file_contains(path, EAST_SECRET_3))

    def test_restart_then_drain_keeps_sequences_and_placeholders(self):
        path = self.path('restart-drain')
        buffer = self.make(name='restart-drain')
        self.seed_acceptance_state(buffer, east_first=False)
        buffer.apply({'op': 'redact', 'producer': 'east', 'through': 5})
        buffer.close()
        self.buffers.remove(buffer)
        reopened = self.reopen(path)
        reopened.apply({'op': 'ack', 'through': 2})
        reopened.apply({'op': 'watermark', 'producer': 'east', 'time': 3})
        reopened.apply({'op': 'watermark', 'producer': 'west', 'time': 3})
        drained = reopened.apply({'op': 'drain'})
        self.assertEqual(
            [(e['seq'], e['producer'], e.get('redacted', False),
              e.get('value')) for e in drained['events']],
            [(3, 'west', False, WEST_SECRET_3),
             (4, 'east', True, None)])
        # Journal after the restarted drain still carries no east body.
        self.assertFalse(file_contains(path, EAST_SECRET_3))

    # --------------------------------------------------------------- TCP
    def test_tcp_redact_read_write_ordering(self):
        path = self.path('tcp-order')
        buffer = Holdback(('east', 'west'), capacity=4, state_dir=path,
                          replay_capacity=4, retention_erase=True)
        self.buffers.append(buffer)
        self.seed_acceptance_state(buffer)
        port = self.start_server(buffer)
        a = self.connect(port)
        b = self.connect(port)
        # Connection A performs the erase over the wire.
        self.assertEqual(a.send('redact', producer='east', through=5),
                         {'redacted_through': 5})
        # Connection B observes the committed result for report and replay.
        report = b.send('read_report', report_id=1, after=0, limit=128)
        self.assertEqual(report['events'][0]['redacted'], True)
        replay = b.send('replay', after=0, limit=128)
        self.assertEqual(replay['events'][0]['redacted'], True)
        # Writes from either connection are gated consistently.
        self.assertEqual(b.send('offer', producer='east', time=4,
                                value='x'),
                         {'error': 'retention erased'})
        self.assertEqual(a.send('offer', producer='east', time=4,
                                value='x'),
                         {'error': 'retention erased'})
        # West traffic is unaffected over the other connection.
        self.assertEqual(a.send('offer', producer='west', time=5,
                                value='WEST-EXTRA'),
                         {'queued': 3})
        self.assertFalse(file_contains(path, EAST_SECRET_1))
        self.assertFalse(file_contains(path, EAST_SECRET_3))

    def test_concurrent_redact_reads_and_writes_stay_consistent(self):
        path = self.path('concurrent')
        buffer = Holdback(('east', 'west'), capacity=16, state_dir=path,
                          replay_capacity=16, retention_erase=True)
        self.buffers.append(buffer)
        for n in range(8):
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': n,
                          'value': 'east-secret-%d' % n})
            buffer.apply({'op': 'offer', 'producer': 'west', 'time': n,
                          'value': 'west-body-%d' % n})
        buffer.apply({'op': 'watermark', 'producer': 'east', 'time': 7})
        buffer.apply({'op': 'watermark', 'producer': 'west', 'time': 7})
        buffer.apply({'op': 'drain'})
        buffer.apply({'op': 'open_report'})
        port = self.start_server(buffer)
        errors = []

        def redactor():
            client = TcpClient(port)
            try:
                for through in range(0, 8):
                    reply = client.send('redact', producer='east',
                                        through=through)
                    if reply['redacted_through'] < through:
                        errors.append(('boundary regression', reply))
                    time.sleep(0.002)
            except Exception as error:  # pragma: no cover - reported below
                errors.append(('redactor', repr(error)))
            finally:
                client.close()

        def validate_shapes(page, where):
            for event in page.get('events', []):
                has_body = 'value' in event and isinstance(
                    event['value'], str)
                is_redacted = event.get('redacted') is True and \
                    'value' not in event
                if not (has_body or is_redacted):
                    errors.append((where + ' malformed event', event))

        def reader():
            client = TcpClient(port)
            try:
                for _ in range(40):
                    validate_shapes(
                        client.send('replay', after=0, limit=128), 'replay')
                    validate_shapes(
                        client.send('read_report', report_id=1, after=0,
                                    limit=128), 'report')
                    time.sleep(0.001)
            except Exception as error:  # pragma: no cover
                errors.append(('reader', repr(error)))
            finally:
                client.close()

        threads = [Thread(target=redactor), Thread(target=reader),
                   Thread(target=reader)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=15)
        self.assertEqual(errors, [])
        # Final boundary is 7 and every east body is gone from the directory.
        self.assertEqual(buffer.redactions['east'], 7)
        for n in range(8):
            self.assertFalse(file_contains(path, 'east-secret-%d' % n))
        # West bodies remain.
        for n in range(8):
            self.assertTrue(file_contains(path, 'west-body-%d' % n))

    # ------------------------------------------------------------- budget
    def test_budget_holds_with_repeated_redactions_and_reports(self):
        path = self.path('budget-redact')
        buffer = Holdback(('east', 'west'), capacity=8, state_dir=path,
                          replay_capacity=8, retention_erase=True)
        self.buffers.append(buffer)
        budget = 256 * 1024 + 4096 * (8 + 2 * 8)
        for round_no in range(10):
            base = round_no * 4
            for offset in range(4):
                buffer.apply({'op': 'offer', 'producer': 'east',
                              'time': base + offset,
                              'value': 'E-%d-%s' % (round_no, 'x' * 100)})
                buffer.apply({'op': 'offer', 'producer': 'west',
                              'time': base + offset,
                              'value': 'W-%d-%s' % (round_no, 'y' * 100)})
            buffer.apply({'op': 'watermark', 'producer': 'east',
                          'time': base + 3})
            buffer.apply({'op': 'watermark', 'producer': 'west',
                          'time': base + 3})
            drained = buffer.apply({'op': 'drain'})
            buffer.apply({'op': 'ack',
                          'through': drained['events'][-1]['seq']})
            if round_no % 2 == 0:
                opened = buffer.apply({'op': 'open_report'})
                buffer.apply({'op': 'close_report',
                              'report_id': opened['report_id']})
            # Erase a growing east prefix each round.
            buffer.apply({'op': 'redact', 'producer': 'east',
                          'through': base + 3})
            self.assertLessEqual(directory_bytes(path), budget)
        self.assertLessEqual(directory_bytes(path), budget)
        buffer.close()
        self.buffers.remove(buffer)
        reopened = self.reopen(path, capacity=8, replay_capacity=8)
        self.assertLessEqual(directory_bytes(path), budget)
        self.assertEqual(reopened.redactions['east'], 39)

    # ----------------------------------------------- real process crash run
    def _spawn_server(self, path, port, extra=()):
        log_path = os.path.join(self.tmp, 'server-%d.log' % port)
        with open(log_path, 'wb') as log:
            proc = subprocess.Popen(
                [sys.executable, '-B', HOLDBACK_PY, 'east', 'west',
                 '--capacity', '4', '--replay-capacity', '4',
                 '--state-dir', path, '--port', str(port),
                 '--retention-erase', *extra],
                stdout=log, stderr=subprocess.STDOUT, cwd=PROJECT_DIR)
        # The child inherited its own duplicate of the log descriptor; the
        # parent handle is closed by the ``with`` block.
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
                time.sleep(0.05)
        raise AssertionError('server did not start')

    def test_cli_rejects_standby_with_erase(self):
        path = self.path('cli-conflict')
        port = free_port()
        proc = subprocess.run(
            [sys.executable, '-B', HOLDBACK_PY, 'east', 'west',
             '--state-dir', path, '--replay-capacity', '4',
             '--port', str(port), '--standby', '--retention-erase'],
            capture_output=True, text=True, cwd=PROJECT_DIR, timeout=15)
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn('--retention-erase cannot be combined with --standby',
                      proc.stderr)

    def test_subprocess_kill9_acceptance(self):
        path = self.path('crash-accept')
        port = free_port()
        proc = self._spawn_server(path, port)
        client = self.connect(port)
        # The exact acceptance setup over TCP.
        self.assertEqual(client.send('offer', producer='east', time=1,
                                     value=EAST_SECRET_1), {'queued': 1})
        self.assertEqual(client.send('offer', producer='west', time=1,
                                     value=WEST_SECRET_1), {'queued': 2})
        client.send('watermark', producer='east', time=1)
        client.send('watermark', producer='west', time=1)
        drained = client.send('drain')
        self.assertEqual([e['seq'] for e in drained['events']], [1, 2])
        self.assertEqual(client.send('open_report'),
                         {'report_id': 1, 'first': 1, 'last': 2})
        self.assertEqual(client.send('offer', producer='west', time=3,
                                     value=WEST_SECRET_3), {'queued': 1})
        self.assertEqual(client.send('offer', producer='east', time=3,
                                     value=EAST_SECRET_3, serial=11),
                         {'queued': 2})
        self.assertEqual(client.send('redact', producer='east', through=5),
                         {'redacted_through': 5})
        client.close()
        self.clients.remove(client)

        # At success time the directory cannot yield the east bodies.
        for secret in (EAST_SECRET_1, EAST_SECRET_3):
            self.assertFalse(file_contains(path, secret))
        self.assertTrue(file_contains(path, WEST_SECRET_1))
        self.assertTrue(file_contains(path, WEST_SECRET_3))

        # Hard kill, then reopen the same directory with the same switch.
        proc.kill()
        proc.wait(timeout=10)
        self.procs.remove(proc)
        port2 = free_port()
        proc2 = self._spawn_server(path, port2)
        try:
            client = self.connect(port2)
            report = client.send('read_report', report_id=1, after=0,
                                 limit=128)
            self.assertEqual((report['first'], report['last']), (1, 2))
            self.assertEqual(report['events'][0],
                             {'seq': 1, 'time': 1, 'producer': 'east',
                              'redacted': True})
            self.assertEqual(report['events'][1]['value'], WEST_SECRET_1)
            # Watermark still at 1: backfill and serial-11 retry rejected.
            self.assertEqual(client.send('offer', producer='east', time=4,
                                         value='backfill'),
                             {'error': 'retention erased'})
            self.assertEqual(client.send('offer', producer='east', time=3,
                                         value=EAST_SECRET_3, serial=11),
                             {'error': 'retention erased'})
            # Confirm the old prefix and advance the watermark.
            self.assertEqual(client.send('ack', through=2), {'acked': 2})
            self.assertEqual(client.send('watermark', producer='east',
                                         time=3),
                             {'watermark': 3})
            self.assertEqual(client.send('watermark', producer='west',
                                         time=3),
                             {'watermark': 3})
            drained = client.send('drain')
            self.assertEqual(
                [(e['seq'], e['time'], e['producer'],
                  e.get('value'), e.get('redacted', False))
                 for e in drained['events']],
                [(3, 3, 'west', WEST_SECRET_3, False),
                 (4, 3, 'east', None, True)])
            # Boundary-outside new data publishes right after.
            self.assertEqual(client.send('offer', producer='east', time=6,
                                         value=EAST_NEW_6), {'queued': 1})
            client.send('watermark', producer='east', time=6)
            client.send('watermark', producer='west', time=6)
            later = client.send('drain')
            self.assertEqual(
                [(e['seq'], e['value']) for e in later['events']],
                [(5, EAST_NEW_6)])
            page = client.send('replay', after=3, limit=128)
            self.assertEqual([(e['seq'], e.get('redacted', False))
                             for e in page['events']],
                            [(4, True), (5, False)])
            client.close()
            self.clients.remove(client)
        finally:
            proc2.terminate()
            try:
                proc2.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc2.kill()
                proc2.wait(timeout=10)
            if proc2 in self.procs:
                self.procs.remove(proc2)
        # Even after the post-restart drains the old east bodies never return.
        for secret in (EAST_SECRET_1, EAST_SECRET_3):
            self.assertFalse(file_contains(path, secret))


if __name__ == '__main__':
    unittest.main()
