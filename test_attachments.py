"""Tests for chunked telemetry attachments (persistent attachment mode).

Covers the ``attachments=True`` opt-in and its durable mode marker, the
``begin_attachment``/``put_attachment``/``commit_attachment``/
``cancel_attachment``/``read_attachment`` protocol ops, quota and slot
accounting, drain blocking and ordered release, report retention across
eviction, restart durability (including reopening without the switch),
the single-instance restriction, budget hygiene, TCP framing for
256 KiB chunks and a real SIGKILL/restart acceptance run.
"""

import base64
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from threading import Thread

from holdback import Holdback, Server

PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
HOLDBACK_PY = os.path.join(PROJECT_DIR, 'holdback.py')

CHUNK = 256 * 1024
QUOTA = 8 * 1024 * 1024


def free_port():
    with socket.socket() as probe:
        probe.bind(('127.0.0.1', 0))
        return probe.getsockname()[1]


def directory_bytes(path):
    return sum(os.path.getsize(os.path.join(path, name))
               for name in os.listdir(path)
               if os.path.isfile(os.path.join(path, name)))


def chunk_pattern(index, length=CHUNK):
    """Deterministic per-chunk payload: every byte is the chunk index."""
    return bytes([index % 256]) * length


def b64(data):
    return base64.b64encode(data).decode('ascii')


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


class AttachmentCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix='attach-test-')
        self.buffers = []
        self.clients = []
        self.procs = []
        self.servers = []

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

    def budget(self, capacity=4, replay=4):
        return 256 * 1024 + 4096 * (capacity + 2 * replay) + QUOTA

    def make(self, name='state', attachments=True, **kw):
        params = dict(producers=('east', 'west'), capacity=4,
                      state_dir=self.path(name), replay_capacity=4,
                      attachments=attachments)
        params.update(kw)
        buffer = Holdback(**params)
        self.buffers.append(buffer)
        return buffer

    def reopen(self, path, attachments=True, **kw):
        params = dict(producers=('east', 'west'), capacity=4,
                      state_dir=path, replay_capacity=4,
                      attachments=attachments)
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

    # ------------------------------------------------------------ validation
    def test_constructor_validation(self):
        with self.assertRaises(ValueError):
            Holdback(('east', 'west'), attachments=True)
        with self.assertRaises(ValueError):
            Holdback(('east', 'west'), capacity=4,
                     state_dir=self.path('a'), replay_capacity=4,
                     standby=True, attachments=True)
        with self.assertRaises(ValueError):
            Holdback(('east', 'west'), capacity=4,
                     state_dir=self.path('b'), replay_capacity=4,
                     retention_erase=True, attachments=True)
        # An attachment-marked directory refuses standby and erase opens.
        buffer = self.make(name='marked')
        buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                      'id': 1, 'time': 1, 'bytes': 10})
        buffer.close()
        self.buffers.remove(buffer)
        marked = os.path.join(self.tmp, 'marked')
        with self.assertRaises(ValueError):
            Holdback(('east', 'west'), capacity=4, state_dir=marked,
                     replay_capacity=4, standby=True)
        with self.assertRaises(ValueError):
            Holdback(('east', 'west'), capacity=4, state_dir=marked,
                     replay_capacity=4, retention_erase=True)
        # An erase-marked directory refuses attachment mode.
        erased = Holdback(('east', 'west'), capacity=4,
                          state_dir=self.path('erased'), replay_capacity=4,
                          retention_erase=True)
        erased.close()
        with self.assertRaises(ValueError):
            Holdback(('east', 'west'), capacity=4,
                     state_dir=os.path.join(self.tmp, 'erased'),
                     replay_capacity=4, attachments=True)

    def test_ops_rejected_without_mode(self):
        # Memory mode keeps the original surface.
        memory = Holdback(('east', 'west'), capacity=4)
        with self.assertRaises(ValueError):
            memory.apply({'op': 'begin_attachment', 'producer': 'east',
                          'id': 1, 'time': 1, 'bytes': 1})
        # A persistent directory that never enabled the mode does too.
        plain = self.make(attachments=False)
        for message in (
                {'op': 'begin_attachment', 'producer': 'east', 'id': 1,
                 'time': 1, 'bytes': 1},
                {'op': 'put_attachment', 'producer': 'east', 'id': 1,
                 'index': 0, 'data': b64(b'x')},
                {'op': 'commit_attachment', 'producer': 'east', 'id': 1},
                {'op': 'cancel_attachment', 'producer': 'east', 'id': 1},
                {'op': 'read_attachment', 'seq': 1, 'offset': 0,
                 'length': 1}):
            with self.assertRaises(ValueError) as error:
                plain.apply(message)
            self.assertEqual(str(error.exception), 'unknown operation')
        # Plain offer rules and replies are unchanged.
        self.assertEqual(
            plain.apply({'op': 'offer', 'producer': 'east', 'time': 1,
                         'value': 'x' * 128}), {'queued': 1})
        with self.assertRaises(ValueError) as error:
            plain.apply({'op': 'offer', 'producer': 'east', 'time': 2,
                         'value': 'x' * 129})
        self.assertEqual(str(error.exception),
                         'expected a short event value')

    def test_single_instance_restrictions(self):
        buffer = self.make()
        for op in ('prepare_handoff', 'handoff_status', 'promote'):
            message = {'op': op}
            if op == 'prepare_handoff':
                message['port'] = free_port()
            with self.assertRaises(ValueError) as error:
                buffer.apply(message)
            self.assertEqual(str(error.exception),
                             'attachment mode is single-instance only')
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'redact', 'producer': 'east',
                          'through': 1})
        self.assertEqual(str(error.exception), 'unknown operation')

    # ----------------------------------------------------------------- begin
    def test_begin_validation(self):
        buffer = self.make()
        for bad_id in (0, -1, 2**63, '1', True, 1.5, None):
            with self.assertRaises(ValueError) as error:
                buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                              'id': bad_id, 'time': 1, 'bytes': 1})
            self.assertEqual(str(error.exception), 'invalid attachment id')
        for bad_bytes in (0, -1, QUOTA + 1, '1', True, 1.5, None):
            with self.assertRaises(ValueError) as error:
                buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                              'id': 1, 'time': 1, 'bytes': bad_bytes})
            self.assertEqual(str(error.exception),
                             'invalid attachment bytes')
        with self.assertRaises(ValueError):
            buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                          'id': 1, 'time': -1, 'bytes': 1})
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'begin_attachment', 'producer': 'north',
                          'id': 1, 'time': 1, 'bytes': 1})
        self.assertEqual(str(error.exception), 'unknown producer')
        # Nothing was consumed: id 1 is still usable.
        self.assertEqual(
            buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                          'id': 1, 'time': 1, 'bytes': 1}), {'id': 1})

    def test_begin_idempotence_and_id_rules(self):
        buffer = self.make()
        request = {'op': 'begin_attachment', 'producer': 'east', 'id': 7,
                   'time': 5, 'bytes': 100}
        self.assertEqual(buffer.apply(dict(request)), {'id': 7})
        # A faithful retry returns the original reply and never re-queues.
        self.assertEqual(buffer.apply(dict(request)), {'id': 7})
        self.assertEqual(len(buffer.queue), 1)
        for changed in ({'time': 6}, {'bytes': 101}):
            with self.assertRaises(ValueError) as error:
                buffer.apply({**request, **changed})
            self.assertEqual(str(error.exception),
                             'attachment id conflict')
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                          'id': 6, 'time': 5, 'bytes': 1})
        self.assertEqual(str(error.exception), 'stale attachment id')
        # Ids are tracked per producer.
        self.assertEqual(
            buffer.apply({'op': 'begin_attachment', 'producer': 'west',
                          'id': 6, 'time': 5, 'bytes': 1}), {'id': 6})
        # A larger id begins the next reservation normally.
        self.assertEqual(
            buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                          'id': 8, 'time': 6, 'bytes': 1}), {'id': 8})
        # Cancel the newest reservation; reusing its released id conflicts.
        self.assertEqual(
            buffer.apply({'op': 'cancel_attachment', 'producer': 'east',
                          'id': 8}), {'canceled': 8})
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                          'id': 8, 'time': 6, 'bytes': 1})
        self.assertEqual(str(error.exception), 'attachment id conflict')
        # The still-retained id=7 reservation keeps its idempotent reply.
        self.assertEqual(buffer.apply(dict(request)), {'id': 7})
        # Cancel it too; now id 7 is both released and below the last id.
        self.assertEqual(
            buffer.apply({'op': 'cancel_attachment', 'producer': 'east',
                          'id': 7}), {'canceled': 7})
        with self.assertRaises(ValueError) as error:
            buffer.apply(dict(request))
        self.assertEqual(str(error.exception), 'stale attachment id')

    def test_begin_obeys_offer_limits(self):
        buffer = self.make(capacity=2, replay_capacity=2)
        # Watermark gate, exactly like offer.
        buffer.apply({'op': 'watermark', 'producer': 'east', 'time': 3})
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                          'id': 1, 'time': 3, 'bytes': 1})
        self.assertEqual(str(error.exception),
                         'event arrived after its watermark')
        # Suspended producers cannot reserve.
        buffer.apply({'op': 'suspend', 'producer': 'west', 'generation': 0})
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'begin_attachment', 'producer': 'west',
                          'id': 1, 'time': 9, 'bytes': 1})
        self.assertEqual(str(error.exception), 'producer suspended')
        # The reservation occupies one pending slot.
        self.assertEqual(
            buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                          'id': 1, 'time': 4, 'bytes': 1}), {'id': 1})
        self.assertEqual(
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': 4,
                          'value': 'x'}), {'queued': 2})
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                          'id': 2, 'time': 5, 'bytes': 1})
        self.assertEqual(str(error.exception), 'holdback queue full')
        # A failed begin consumes no id: after a cancel it is usable.
        self.assertEqual(
            buffer.apply({'op': 'cancel_attachment', 'producer': 'east',
                          'id': 1}), {'canceled': 1})
        self.assertEqual(
            buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                          'id': 2, 'time': 5, 'bytes': 1}), {'id': 2})

    def test_quota_accounting(self):
        buffer = self.make()
        self.assertEqual(
            buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                          'id': 1, 'time': 1, 'bytes': QUOTA // 2}),
            {'id': 1})
        self.assertEqual(
            buffer.apply({'op': 'begin_attachment', 'producer': 'west',
                          'id': 1, 'time': 1, 'bytes': QUOTA // 2}),
            {'id': 1})
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                          'id': 2, 'time': 2, 'bytes': 1})
        self.assertEqual(str(error.exception),
                         'attachment quota exhausted')
        # Cancel refunds the quota.
        buffer.apply({'op': 'cancel_attachment', 'producer': 'west',
                      'id': 1})
        self.assertEqual(
            buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                          'id': 2, 'time': 2, 'bytes': QUOTA // 2}),
            {'id': 2})
        # Exactly at the limit; one more byte is too much.
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'begin_attachment', 'producer': 'west',
                          'id': 2, 'time': 3, 'bytes': 1})
        self.assertEqual(str(error.exception),
                         'attachment quota exhausted')

    # ------------------------------------------------------------------- put
    def test_put_and_commit_flow(self):
        buffer = self.make()
        buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                      'id': 1, 'time': 1, 'bytes': 2 * CHUNK + 100})
        # Index validation against the declared chunk count (3 chunks).
        for bad_index in (-1, 3, '0', True):
            with self.assertRaises(ValueError) as error:
                buffer.apply({'op': 'put_attachment', 'producer': 'east',
                              'id': 1, 'index': bad_index,
                              'data': b64(b'x')})
            self.assertEqual(str(error.exception),
                             'attachment chunk out of range')
        # Data must be a standard Base64 string of the exact chunk length.
        for bad_data in (1, None, True):
            with self.assertRaises(ValueError):
                buffer.apply({'op': 'put_attachment', 'producer': 'east',
                              'id': 1, 'index': 0, 'data': bad_data})
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'put_attachment', 'producer': 'east',
                          'id': 1, 'index': 0, 'data': '!!!not-base64!!!'})
        self.assertEqual(str(error.exception), 'invalid attachment chunk')
        with self.assertRaises(ValueError):
            buffer.apply({'op': 'put_attachment', 'producer': 'east',
                          'id': 1, 'index': 0,
                          'data': b64(chunk_pattern(0)[:-1])})
        with self.assertRaises(ValueError):
            buffer.apply({'op': 'put_attachment', 'producer': 'east',
                          'id': 1, 'index': 2, 'data': b64(b'x' * 99)})
        # Unknown reservation.
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'put_attachment', 'producer': 'east',
                          'id': 9, 'index': 0,
                          'data': b64(chunk_pattern(0))})
        self.assertEqual(str(error.exception), 'unknown attachment')
        # Out-of-order upload: the short tail chunk first, then chunk 0.
        tail = b't' * 100
        self.assertEqual(
            buffer.apply({'op': 'put_attachment', 'producer': 'east',
                          'id': 1, 'index': 2, 'data': b64(tail)}),
            {'stored': 2})
        self.assertEqual(
            buffer.apply({'op': 'put_attachment', 'producer': 'east',
                          'id': 1, 'index': 0,
                          'data': b64(chunk_pattern(0))}), {'stored': 0})
        # Faithful retries return the receipt; different bytes conflict.
        self.assertEqual(
            buffer.apply({'op': 'put_attachment', 'producer': 'east',
                          'id': 1, 'index': 0,
                          'data': b64(chunk_pattern(0))}), {'stored': 0})
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'put_attachment', 'producer': 'east',
                          'id': 1, 'index': 0,
                          'data': b64(chunk_pattern(1))})
        self.assertEqual(str(error.exception), 'attachment chunk conflict')
        # Commit needs every chunk.
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'commit_attachment', 'producer': 'east',
                          'id': 1})
        self.assertEqual(str(error.exception), 'attachment incomplete')
        buffer.apply({'op': 'put_attachment', 'producer': 'east', 'id': 1,
                      'index': 1, 'data': b64(chunk_pattern(1))})
        self.assertEqual(
            buffer.apply({'op': 'commit_attachment', 'producer': 'east',
                          'id': 1}), {'committed': 1})
        # Committed attachments keep serving idempotent retries, unchanged.
        self.assertEqual(
            buffer.apply({'op': 'commit_attachment', 'producer': 'east',
                          'id': 1}), {'committed': 1})
        self.assertEqual(
            buffer.apply({'op': 'put_attachment', 'producer': 'east',
                          'id': 1, 'index': 2, 'data': b64(tail)}),
            {'stored': 2})
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'put_attachment', 'producer': 'east',
                          'id': 1, 'index': 2, 'data': b64(b'u' * 100)})
        self.assertEqual(str(error.exception), 'attachment chunk conflict')
        # A committed reservation cannot be canceled.
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'cancel_attachment', 'producer': 'east',
                          'id': 1})
        self.assertEqual(str(error.exception),
                         'attachment already committed')

    def test_cancel_releases_slot_and_forbids_reuse(self):
        path = self.path('cancel')
        buffer = self.make(name='cancel')
        buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                      'id': 1, 'time': 1, 'bytes': CHUNK})
        buffer.apply({'op': 'put_attachment', 'producer': 'east', 'id': 1,
                      'index': 0, 'data': b64(chunk_pattern(0))})
        self.assertEqual(
            buffer.apply({'op': 'cancel_attachment', 'producer': 'east',
                          'id': 1}), {'canceled': 1})
        self.assertEqual(buffer.queue, [])
        self.assertEqual(buffer._attachment_bytes, 0)
        # No more uploads, no commit, no second cancel, no id reuse.
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'put_attachment', 'producer': 'east',
                          'id': 1, 'index': 0,
                          'data': b64(chunk_pattern(0))})
        self.assertEqual(str(error.exception), 'unknown attachment')
        for op in ('commit_attachment', 'cancel_attachment'):
            with self.assertRaises(ValueError) as error:
                buffer.apply({'op': op, 'producer': 'east', 'id': 1})
            self.assertEqual(str(error.exception), 'unknown attachment')
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                          'id': 1, 'time': 1, 'bytes': CHUNK})
        self.assertEqual(str(error.exception), 'attachment id conflict')
        # The data file is gone with the cancel reply.
        self.assertEqual(sorted(os.listdir(path)), ['holdback.log'])

    # ----------------------------------------------------------------- drain
    def test_drain_blocks_group_until_commit(self):
        buffer = self.make()
        # Fill the online window so a premature eviction would be visible.
        for n in range(4):
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': n,
                          'value': 's%d' % n})
        for producer in ('east', 'west'):
            buffer.apply({'op': 'watermark', 'producer': producer,
                          'time': 3})
        buffer.apply({'op': 'drain'})
        buffer.apply({'op': 'ack', 'through': 4})
        # An uncommitted reservation at time 10 plus a plain same-time event.
        buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                      'id': 1, 'time': 10, 'bytes': CHUNK})
        buffer.apply({'op': 'offer', 'producer': 'west', 'time': 10,
                      'value': 'w'})
        for producer in ('east', 'west'):
            buffer.apply({'op': 'watermark', 'producer': producer,
                          'time': 10})
        blocked = buffer.apply({'op': 'drain'})
        self.assertEqual(blocked, {'frontier': 9, 'events': []})
        # No eviction happened to make room: the window is untouched.
        self.assertEqual(sorted(buffer.replay), [1, 2, 3, 4])
        # Watermark advancement does not block backfilling the reservation.
        buffer.apply({'op': 'put_attachment', 'producer': 'east', 'id': 1,
                      'index': 0, 'data': b64(chunk_pattern(0))})
        buffer.apply({'op': 'commit_attachment', 'producer': 'east',
                      'id': 1})
        released = buffer.apply({'op': 'drain'})
        self.assertEqual(released['frontier'], 10)
        self.assertEqual(
            released['events'],
            [{'seq': 5, 'time': 10, 'producer': 'east', 'attachment': 1,
              'bytes': CHUNK},
             {'seq': 6, 'time': 10, 'producer': 'west', 'value': 'w'}])

    def test_long_telemetry_needs_attachments(self):
        buffer = self.make()
        # The motivating failure: 129 ASCII bytes do not fit a plain offer.
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': 1,
                          'value': 'x' * 129})
        self.assertEqual(str(error.exception),
                         'expected a short event value')
        # The same 129 bytes ride an attachment instead.
        payload = b'x' * 129
        buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                      'id': 1, 'time': 1, 'bytes': 129})
        buffer.apply({'op': 'put_attachment', 'producer': 'east', 'id': 1,
                      'index': 0, 'data': b64(payload)})
        buffer.apply({'op': 'commit_attachment', 'producer': 'east',
                      'id': 1})
        for producer in ('east', 'west'):
            buffer.apply({'op': 'watermark', 'producer': producer,
                          'time': 1})
        drained = buffer.apply({'op': 'drain'})
        self.assertEqual(drained['events'][0],
                         {'seq': 1, 'time': 1, 'producer': 'east',
                          'attachment': 1, 'bytes': 129})
        read = buffer.apply({'op': 'read_attachment', 'seq': 1,
                             'offset': 0, 'length': 129})
        self.assertEqual(base64.b64decode(read['data']), payload)

    # ------------------------------------------------------------------ read
    def test_read_attachment_ranges_and_validation(self):
        buffer = self.make()
        buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                      'id': 1, 'time': 1, 'bytes': 2 * CHUNK + 100})
        tail = b't' * 100
        for index, data in ((0, chunk_pattern(0)), (1, chunk_pattern(1)),
                            (2, tail)):
            buffer.apply({'op': 'put_attachment', 'producer': 'east',
                          'id': 1, 'index': index, 'data': b64(data)})
        buffer.apply({'op': 'commit_attachment', 'producer': 'east',
                      'id': 1})
        buffer.apply({'op': 'offer', 'producer': 'west', 'time': 1,
                      'value': 'w'})
        for producer in ('east', 'west'):
            buffer.apply({'op': 'watermark', 'producer': producer,
                          'time': 1})
        drained = buffer.apply({'op': 'drain'})
        self.assertEqual([event['seq'] for event in drained['events']],
                         [1, 2])
        # seq/offset/length validation.
        for bad_seq in (0, -1, '1', True):
            with self.assertRaises(ValueError):
                buffer.apply({'op': 'read_attachment', 'seq': bad_seq,
                              'offset': 0, 'length': 1})
        for bad_offset in (-1, '0', True):
            with self.assertRaises(ValueError):
                buffer.apply({'op': 'read_attachment', 'seq': 1,
                              'offset': bad_offset, 'length': 1})
        for bad_length in (0, -1, CHUNK + 1, '1', True):
            with self.assertRaises(ValueError):
                buffer.apply({'op': 'read_attachment', 'seq': 1,
                              'offset': 0, 'length': bad_length})
        # Out-of-range reads are errors.
        for offset, length in ((2 * CHUNK + 100, 1), (2 * CHUNK, 101),
                               (CHUNK + 101, CHUNK)):
            with self.assertRaises(ValueError) as error:
                buffer.apply({'op': 'read_attachment', 'seq': 1,
                              'offset': offset, 'length': length})
            self.assertEqual(str(error.exception),
                             'attachment read out of range')
        # seq 2 is the plain event: not an attachment.  seq 99 is unknown.
        for bad_seq in (2, 99):
            with self.assertRaises(ValueError) as error:
                buffer.apply({'op': 'read_attachment', 'seq': bad_seq,
                              'offset': 0, 'length': 1})
            self.assertEqual(str(error.exception),
                             'attachment unavailable')
        # Full and partial reads, including a cross-chunk range.
        whole = buffer.apply({'op': 'read_attachment', 'seq': 1,
                              'offset': 0, 'length': CHUNK})
        self.assertEqual(base64.b64decode(whole['data']), chunk_pattern(0))
        cross = buffer.apply({'op': 'read_attachment', 'seq': 1,
                              'offset': CHUNK - 4, 'length': 8})
        self.assertEqual(base64.b64decode(cross['data']),
                         chunk_pattern(0)[-4:] + chunk_pattern(1)[:4])
        end = buffer.apply({'op': 'read_attachment', 'seq': 1,
                            'offset': 2 * CHUNK, 'length': 100})
        self.assertEqual(base64.b64decode(end['data']), tail)

    # ------------------------------------------------------- retention/release
    def test_report_retains_after_eviction_and_close_releases(self):
        buffer = self.make()
        buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                      'id': 1, 'time': 1, 'bytes': CHUNK})
        buffer.apply({'op': 'put_attachment', 'producer': 'east', 'id': 1,
                      'index': 0, 'data': b64(chunk_pattern(0))})
        buffer.apply({'op': 'commit_attachment', 'producer': 'east',
                      'id': 1})
        for producer in ('east', 'west'):
            buffer.apply({'op': 'watermark', 'producer': producer,
                          'time': 1})
        buffer.apply({'op': 'drain'})
        self.assertEqual(buffer.apply({'op': 'open_report'}),
                         {'report_id': 1, 'first': 1, 'last': 1})
        # Evict seq 1 from the online window.
        buffer.apply({'op': 'ack', 'through': 1})
        for n in range(2, 6):
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': n,
                          'value': 'v%d' % n})
        for producer in ('east', 'west'):
            buffer.apply({'op': 'watermark', 'producer': producer,
                          'time': 5})
        buffer.apply({'op': 'drain'})
        self.assertNotIn(1, buffer.replay)
        # Quota and data are retained for the open report.
        self.assertEqual(buffer._attachment_bytes, CHUNK)
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'read_attachment', 'seq': 1, 'offset': 0,
                          'length': 1})
        self.assertEqual(str(error.exception), 'attachment unavailable')
        via_report = buffer.apply({'op': 'read_attachment', 'seq': 1,
                                   'report_id': 1, 'offset': 0,
                                   'length': CHUNK})
        self.assertEqual(base64.b64decode(via_report['data']),
                         chunk_pattern(0))
        # read_report pages the frozen attachment metadata.
        page = buffer.apply({'op': 'read_report', 'report_id': 1,
                             'after': 0, 'limit': 10})
        self.assertEqual(page['events'],
                         [{'seq': 1, 'time': 1, 'producer': 'east',
                           'attachment': 1, 'bytes': CHUNK}])
        # Closing releases the last reference with the close reply.
        self.assertEqual(buffer.apply({'op': 'close_report',
                                       'report_id': 1}), {'closed': 1})
        self.assertEqual(buffer._attachment_bytes, 0)
        self.assertEqual(buffer.attachments, {})
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'read_attachment', 'seq': 1,
                          'report_id': 1, 'offset': 0, 'length': 1})
        self.assertEqual(str(error.exception), 'report already closed')

    def test_eviction_without_report_releases_quota(self):
        buffer = self.make()
        buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                      'id': 1, 'time': 1, 'bytes': QUOTA})
        for index in range(32):
            buffer.apply({'op': 'put_attachment', 'producer': 'east',
                          'id': 1, 'index': index,
                          'data': b64(chunk_pattern(index))})
        buffer.apply({'op': 'commit_attachment', 'producer': 'east',
                      'id': 1})
        for producer in ('east', 'west'):
            buffer.apply({'op': 'watermark', 'producer': producer,
                          'time': 1})
        buffer.apply({'op': 'drain'})
        buffer.apply({'op': 'ack', 'through': 1})
        for n in range(2, 6):
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': n,
                          'value': 'v%d' % n})
        for producer in ('east', 'west'):
            buffer.apply({'op': 'watermark', 'producer': producer,
                          'time': 5})
        buffer.apply({'op': 'drain'})
        self.assertNotIn(1, buffer.replay)
        self.assertEqual(buffer._attachment_bytes, 0)
        self.assertEqual(buffer.attachments, {})
        # The whole quota is available again.
        self.assertEqual(
            buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                          'id': 2, 'time': 6, 'bytes': QUOTA}), {'id': 2})

    # --------------------------------------------------------------- restart
    def test_restart_preserves_reservation_and_chunks(self):
        path = self.path('restart')
        buffer = self.make(name='restart')
        buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                      'id': 1, 'time': 4, 'bytes': 2 * CHUNK})
        buffer.apply({'op': 'put_attachment', 'producer': 'east', 'id': 1,
                      'index': 1, 'data': b64(chunk_pattern(1))})
        buffer.apply({'op': 'begin_attachment', 'producer': 'west',
                      'id': 5, 'time': 4, 'bytes': 10})
        buffer.apply({'op': 'cancel_attachment', 'producer': 'west',
                      'id': 5})
        # Force a compaction so the restart restores from a snapshot.
        buffer.storage.compact()
        buffer.close()
        self.buffers.remove(buffer)

        reopened = self.reopen(path)
        self.assertTrue(reopened.attachments_mode)
        # The confirmed chunk survives; a conflicting reupload is rejected
        # and a faithful retry returns the receipt.
        with self.assertRaises(ValueError) as error:
            reopened.apply({'op': 'put_attachment', 'producer': 'east',
                            'id': 1, 'index': 1,
                            'data': b64(chunk_pattern(0))})
        self.assertEqual(str(error.exception), 'attachment chunk conflict')
        self.assertEqual(
            reopened.apply({'op': 'put_attachment', 'producer': 'east',
                            'id': 1, 'index': 1,
                            'data': b64(chunk_pattern(1))}), {'stored': 1})
        # The canceled id stays consumed across the restart.
        with self.assertRaises(ValueError) as error:
            reopened.apply({'op': 'begin_attachment', 'producer': 'west',
                            'id': 5, 'time': 4, 'bytes': 10})
        self.assertEqual(str(error.exception), 'attachment id conflict')
        # Quota accounting survives: 512 KiB are still reserved.
        self.assertEqual(reopened._attachment_bytes, 2 * CHUNK)
        # Finish and publish after the restart.
        reopened.apply({'op': 'put_attachment', 'producer': 'east',
                        'id': 1, 'index': 0,
                        'data': b64(chunk_pattern(0))})
        reopened.apply({'op': 'commit_attachment', 'producer': 'east',
                        'id': 1})
        for producer in ('east', 'west'):
            reopened.apply({'op': 'watermark', 'producer': producer,
                            'time': 4})
        drained = reopened.apply({'op': 'drain'})
        self.assertEqual(drained['events'], [
            {'seq': 1, 'time': 4, 'producer': 'east', 'attachment': 1,
             'bytes': 2 * CHUNK}])
        first = reopened.apply({'op': 'read_attachment', 'seq': 1,
                                'offset': 0, 'length': CHUNK})
        second = reopened.apply({'op': 'read_attachment', 'seq': 1,
                                 'offset': CHUNK, 'length': CHUNK})
        self.assertEqual(base64.b64decode(first['data']), chunk_pattern(0))
        self.assertEqual(base64.b64decode(second['data']), chunk_pattern(1))

    def test_reopen_without_switch_keeps_mode(self):
        path = self.path('switch')
        buffer = self.make(name='switch')
        buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                      'id': 1, 'time': 1, 'bytes': 10})
        buffer.close()
        self.buffers.remove(buffer)
        # Omitting the switch must not open the directory as a plain one.
        reopened = self.reopen(path, attachments=False)
        self.assertTrue(reopened.attachments_mode)
        self.assertEqual(
            reopened.apply({'op': 'begin_attachment', 'producer': 'east',
                            'id': 1, 'time': 1, 'bytes': 10}), {'id': 1})
        self.assertEqual(
            reopened.apply({'op': 'cancel_attachment', 'producer': 'east',
                            'id': 1}), {'canceled': 1})
        reopened.close()
        self.buffers.remove(reopened)
        final = self.reopen(path, attachments=False)
        self.assertTrue(final.attachments_mode)

    def test_restart_releases_unreferenced_attachment(self):
        path = self.path('release')
        buffer = self.make(name='release')
        buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                      'id': 1, 'time': 1, 'bytes': QUOTA})
        for index in range(32):
            buffer.apply({'op': 'put_attachment', 'producer': 'east',
                          'id': 1, 'index': index,
                          'data': b64(chunk_pattern(index))})
        buffer.apply({'op': 'commit_attachment', 'producer': 'east',
                      'id': 1})
        for producer in ('east', 'west'):
            buffer.apply({'op': 'watermark', 'producer': producer,
                          'time': 1})
        buffer.apply({'op': 'drain'})
        buffer.apply({'op': 'ack', 'through': 1})
        for n in range(2, 6):
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': n,
                          'value': 'v%d' % n})
        for producer in ('east', 'west'):
            buffer.apply({'op': 'watermark', 'producer': producer,
                          'time': 5})
        buffer.apply({'op': 'drain'})
        self.assertNotIn(1, buffer.replay)
        buffer.close()
        self.buffers.remove(buffer)

        reopened = self.reopen(path)
        # The evicted reservation was released: quota and data are gone.
        self.assertEqual(reopened._attachment_bytes, 0)
        self.assertEqual(reopened.attachments, {})
        self.assertEqual(sorted(os.listdir(path)), ['holdback.log'])
        # Its id stays consumed even though the reservation is gone.
        with self.assertRaises(ValueError) as error:
            reopened.apply({'op': 'begin_attachment', 'producer': 'east',
                            'id': 1, 'time': 6, 'bytes': 1})
        self.assertEqual(str(error.exception), 'attachment id conflict')
        # A fresh id can reserve the whole quota again.
        self.assertEqual(
            reopened.apply({'op': 'begin_attachment', 'producer': 'east',
                            'id': 2, 'time': 6, 'bytes': QUOTA}), {'id': 2})

    # ---------------------------------------------------------------- budget
    def test_budget_holds_with_attachments_and_compaction(self):
        path = self.path('budget')
        buffer = self.make(name='budget')
        budget = self.budget()
        buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                      'id': 1, 'time': 1, 'bytes': QUOTA})
        for index in range(32):
            buffer.apply({'op': 'put_attachment', 'producer': 'east',
                          'id': 1, 'index': index,
                          'data': b64(chunk_pattern(index))})
            self.assertLessEqual(directory_bytes(path), budget)
        buffer.apply({'op': 'commit_attachment', 'producer': 'east',
                      'id': 1})
        # Drive journal compaction with small writes while the 8 MiB data
        # file sits in the directory.
        for n in range(200):
            buffer.apply({'op': 'offer', 'producer': 'west',
                          'time': 2 + n, 'value': 'x' * 128})
            for producer in ('east', 'west'):
                buffer.apply({'op': 'watermark', 'producer': producer,
                              'time': 2 + n})
            drained = buffer.apply({'op': 'drain'})
            if drained['events']:
                buffer.apply({'op': 'ack',
                              'through': drained['events'][-1]['seq']})
            self.assertLessEqual(directory_bytes(path), budget)
        buffer.close()
        self.buffers.remove(buffer)
        reopened = self.reopen(path)
        self.assertLessEqual(directory_bytes(path), budget)

    # ------------------------------------------------------------- acceptance
    def test_acceptance_attachment_lifecycle(self):
        path = self.path('accept')
        buffer = self.make(name='accept')
        # east reserves the whole 8 MiB quota at time 4; west's plain
        # event joins the same-time group afterwards.
        self.assertEqual(
            buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                          'id': 1, 'time': 4, 'bytes': QUOTA}), {'id': 1})
        self.assertEqual(
            buffer.apply({'op': 'offer', 'producer': 'west', 'time': 4,
                          'value': 'w'}), {'queued': 2})
        # The tail chunk is confirmed first, out of order.
        self.assertEqual(
            buffer.apply({'op': 'put_attachment', 'producer': 'east',
                          'id': 1, 'index': 31,
                          'data': b64(chunk_pattern(31))}), {'stored': 31})
        self.assertLessEqual(directory_bytes(path), self.budget())
        buffer.close()
        self.buffers.remove(buffer)

        # Reopen without the switch: the mode and the confirmed tail chunk
        # survive; omitting it must not open a plain directory.
        reopened = self.reopen(path, attachments=False)
        self.assertTrue(reopened.attachments_mode)
        self.assertLessEqual(directory_bytes(path), self.budget())
        # Conflict retransmission: other bytes for the confirmed tail
        # chunk are rejected, the faithful retry returns the receipt.
        with self.assertRaises(ValueError) as error:
            reopened.apply({'op': 'put_attachment', 'producer': 'east',
                            'id': 1, 'index': 31,
                            'data': b64(chunk_pattern(30))})
        self.assertEqual(str(error.exception), 'attachment chunk conflict')
        self.assertEqual(
            reopened.apply({'op': 'put_attachment', 'producer': 'east',
                            'id': 1, 'index': 31,
                            'data': b64(chunk_pattern(31))}), {'stored': 31})
        # Missing-chunk commit is refused.
        with self.assertRaises(ValueError) as error:
            reopened.apply({'op': 'commit_attachment', 'producer': 'east',
                            'id': 1})
        self.assertEqual(str(error.exception), 'attachment incomplete')
        # Both watermarks reach 4: the group is not scheduled while the
        # attachment is uncommitted, and the frontier stops before it.
        for producer in ('east', 'west'):
            reopened.apply({'op': 'watermark', 'producer': producer,
                            'time': 4})
        blocked = reopened.apply({'op': 'drain'})
        self.assertEqual(blocked, {'frontier': 3, 'events': []})
        # Fill the remaining chunks and commit; the group then publishes
        # in the original arrival order.
        for index in range(31):
            self.assertEqual(
                reopened.apply({'op': 'put_attachment', 'producer': 'east',
                                'id': 1, 'index': index,
                                'data': b64(chunk_pattern(index))}),
                {'stored': index})
        self.assertEqual(
            reopened.apply({'op': 'commit_attachment', 'producer': 'east',
                            'id': 1}), {'committed': 1})
        drained = reopened.apply({'op': 'drain'})
        self.assertEqual(drained['frontier'], 4)
        self.assertEqual(
            drained['events'],
            [{'seq': 1, 'time': 4, 'producer': 'east', 'attachment': 1,
              'bytes': QUOTA},
             {'seq': 2, 'time': 4, 'producer': 'west', 'value': 'w'}])
        # Open a report, then evict the attachment from the online window.
        self.assertEqual(reopened.apply({'op': 'open_report'}),
                         {'report_id': 1, 'first': 1, 'last': 2})
        reopened.apply({'op': 'ack', 'through': 2})
        for n in range(5, 9):
            reopened.apply({'op': 'offer', 'producer': 'east', 'time': n,
                            'value': 'v%d' % n})
        for producer in ('east', 'west'):
            reopened.apply({'op': 'watermark', 'producer': producer,
                            'time': 8})
        rolled = reopened.apply({'op': 'drain'})
        self.assertEqual([event['seq'] for event in rolled['events']],
                         [3, 4, 5, 6])
        window = reopened.apply({'op': 'replay', 'after': 0, 'limit': 128})
        self.assertEqual((window['first'], window['last']), (3, 6))
        # Online range reads fail now; the report still serves bytes,
        # including a read that spans two chunks.
        with self.assertRaises(ValueError) as error:
            reopened.apply({'op': 'read_attachment', 'seq': 1,
                            'offset': 0, 'length': 16})
        self.assertEqual(str(error.exception), 'attachment unavailable')
        cross = reopened.apply({'op': 'read_attachment', 'seq': 1,
                                'report_id': 1, 'offset': CHUNK - 8,
                                'length': 16})
        self.assertEqual(base64.b64decode(cross['data']),
                         chunk_pattern(0)[-8:] + chunk_pattern(1)[:8])
        # The report reference keeps the whole 8 MiB quota reserved: one
        # more byte cannot be reserved.
        with self.assertRaises(ValueError) as error:
            reopened.apply({'op': 'begin_attachment', 'producer': 'east',
                            'id': 2, 'time': 9, 'bytes': 1})
        self.assertEqual(str(error.exception),
                         'attachment quota exhausted')
        self.assertLessEqual(directory_bytes(path), self.budget())
        # Closing the report releases the last reference; the same
        # reservation now succeeds.
        self.assertEqual(reopened.apply({'op': 'close_report',
                                         'report_id': 1}), {'closed': 1})
        self.assertEqual(
            reopened.apply({'op': 'begin_attachment', 'producer': 'east',
                            'id': 2, 'time': 9, 'bytes': 1}), {'id': 2})
        self.assertLessEqual(directory_bytes(path), self.budget())
        reopened.close()
        self.buffers.remove(reopened)
        final = self.reopen(path, attachments=False)
        self.assertLessEqual(directory_bytes(path), self.budget())

    # ------------------------------------------------------------------- TCP
    def test_tcp_attachments(self):
        path = self.path('tcp')
        buffer = self.make(name='tcp')
        port = self.start_server(buffer)
        client = self.connect(port)
        self.assertEqual(client.send('begin_attachment', producer='east',
                                     id=1, time=1, bytes=CHUNK),
                         {'id': 1})
        # A 256 KiB chunk rides one frame well above the classic 2 KiB cap.
        self.assertEqual(client.send('put_attachment', producer='east',
                                     id=1, index=0,
                                     data=b64(chunk_pattern(0))),
                         {'stored': 0})
        self.assertEqual(client.send('commit_attachment', producer='east',
                                     id=1), {'committed': 1})
        client.send('watermark', producer='east', time=1)
        client.send('watermark', producer='west', time=1)
        drained = client.send('drain')
        self.assertEqual(drained['events'][0],
                         {'seq': 1, 'time': 1, 'producer': 'east',
                          'attachment': 1, 'bytes': CHUNK})
        read = client.send('read_attachment', seq=1, offset=0,
                           length=CHUNK)
        self.assertEqual(base64.b64decode(read['data']), chunk_pattern(0))
        # The classic 2 KiB cap still applies to other operations.
        client.io.write(json.dumps({'op': 'offer', 'producer': 'east',
                                    'time': 2,
                                    'value': 'x' * 3000}).encode() + b'\n')
        client.io.flush()
        self.assertEqual(json.loads(client.io.readline()),
                         {'error': 'invalid frame size'})

    # ----------------------------------------------- real process crash run
    def _spawn_server(self, path, port, extra=()):
        log_path = os.path.join(self.tmp, 'server-%d.log' % port)
        with open(log_path, 'wb') as log:
            proc = subprocess.Popen(
                [sys.executable, '-B', HOLDBACK_PY, 'east', 'west',
                 '--capacity', '4', '--replay-capacity', '4',
                 '--state-dir', path, '--port', str(port), *extra],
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

    def test_cli_rejects_conflicting_modes(self):
        path = self.path('cli')
        port = free_port()
        for extra in (('--standby', '--attachments'),
                      ('--retention-erase', '--attachments')):
            proc = subprocess.run(
                [sys.executable, '-B', HOLDBACK_PY, 'east', 'west',
                 '--state-dir', path, '--replay-capacity', '4',
                 '--port', str(port), *extra],
                capture_output=True, text=True, cwd=PROJECT_DIR,
                timeout=15)
            self.assertNotEqual(proc.returncode, 0)
            self.assertIn('--attachments cannot be combined', proc.stderr)

    def test_subprocess_kill9_acceptance(self):
        path = self.path('crash-accept')
        port = free_port()
        proc = self._spawn_server(path, port, extra=('--attachments',))
        client = self.connect(port)
        self.assertEqual(client.send('begin_attachment', producer='east',
                                     id=1, time=4, bytes=QUOTA),
                         {'id': 1})
        self.assertEqual(client.send('offer', producer='west', time=4,
                                     value='w'), {'queued': 2})
        # Confirm the tail chunk, then hard-kill the server.
        self.assertEqual(client.send('put_attachment', producer='east',
                                     id=1, index=31,
                                     data=b64(chunk_pattern(31))),
                         {'stored': 31})
        client.close()
        self.clients.remove(client)
        self.assertLessEqual(directory_bytes(path), self.budget())
        proc.kill()
        proc.wait(timeout=10)
        self.procs.remove(proc)

        # Reopen without the switch: the mode and the chunk survive.
        port2 = free_port()
        proc2 = self._spawn_server(path, port2)
        try:
            client = self.connect(port2)
            # Conflict retransmission and missing-chunk commit.
            self.assertEqual(
                client.send('put_attachment', producer='east', id=1,
                            index=31, data=b64(chunk_pattern(30))),
                {'error': 'attachment chunk conflict'})
            self.assertEqual(
                client.send('put_attachment', producer='east', id=1,
                            index=31, data=b64(chunk_pattern(31))),
                {'stored': 31})
            self.assertEqual(
                client.send('commit_attachment', producer='east', id=1),
                {'error': 'attachment incomplete'})
            # Watermarks at 4 cannot schedule the group yet.
            client.send('watermark', producer='east', time=4)
            client.send('watermark', producer='west', time=4)
            self.assertEqual(client.send('drain'),
                             {'frontier': 3, 'events': []})
            # Fill and commit; the group publishes in original order.
            for index in range(31):
                self.assertEqual(
                    client.send('put_attachment', producer='east', id=1,
                                index=index,
                                data=b64(chunk_pattern(index))),
                    {'stored': index})
            self.assertEqual(
                client.send('commit_attachment', producer='east', id=1),
                {'committed': 1})
            drained = client.send('drain')
            self.assertEqual(drained['frontier'], 4)
            self.assertEqual(
                drained['events'],
                [{'seq': 1, 'time': 4, 'producer': 'east', 'attachment': 1,
                  'bytes': QUOTA},
                 {'seq': 2, 'time': 4, 'producer': 'west', 'value': 'w'}])
            read = client.send('read_attachment', seq=1,
                               offset=QUOTA - 16, length=16)
            self.assertEqual(base64.b64decode(read['data']),
                             chunk_pattern(31)[-16:])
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
        self.assertLessEqual(directory_bytes(path), self.budget())


if __name__ == '__main__':
    unittest.main()
