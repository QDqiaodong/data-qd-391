"""Tests for credentialed attachment block repair and corruption gates.

Covers the post-upgrade original-content credentials (SHA-256 carried in
the journal and in compacted snapshots), the exact
``attachment corrupt`` gate on ``read_attachment`` (online window and
open reports, cache-bypassing and chunk-range isolation) and on advancing
``ack``, the new TCP ``repair_chunk`` operation (conflict / unavailable /
idempotent intact retry, eligibility against pending slot, online window
and open report, release semantics), the old behaviour of pre-upgrade
credential-less chunks and mixed-class attachments, plus a real subprocess
acceptance run with the Linux ``/proc/<pid>/io`` ``wchar`` budget and a
SIGKILL/reopen/evict/re-report lifecycle.
"""

import base64
import hashlib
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
MID = 15


def free_port():
    with socket.socket() as probe:
        probe.bind(('127.0.0.1', 0))
        return probe.getsockname()[1]


def chunk_pattern(index, length=CHUNK):
    return bytes([index % 256]) * length


def b64(data):
    return base64.b64encode(data).decode('ascii')


def directory_bytes(path):
    return sum(os.path.getsize(os.path.join(path, name))
               for name in os.listdir(path)
               if os.path.isfile(os.path.join(path, name)))


def corrupt_file(path, order, index, delta=0x5A, off=12345):
    """Flip one byte inside chunk ``index`` of the attachment data file,
    preserving the file length."""
    file_path = os.path.join(path, 'holdback.att-%d' % order)
    with open(file_path, 'r+b') as handle:
        handle.seek(index * CHUNK + off)
        original = handle.read(1)[0]
        handle.seek(-1, os.SEEK_CUR)
        handle.write(bytes([original ^ delta]))
    return file_path


def server_wchar(pid):
    with open('/proc/%d/io' % pid, 'r', encoding='ascii') as handle:
        for line in handle:
            if line.startswith('wchar:'):
                return int(line.split()[1])
    raise AssertionError('wchar accounting unavailable')


class TcpClient:
    def __init__(self, port, timeout=15):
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


class RepairBase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix='repair-test-')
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

    def spawn_server(self, path, port, extra=()):
        log_path = os.path.join(self.tmp, 'server-%d.log' % port)
        with open(log_path, 'wb') as log_handle:
            proc = subprocess.Popen(
                [sys.executable, '-B', HOLDBACK_PY, 'east', 'west',
                 '--capacity', '4', '--replay-capacity', '4',
                 '--state-dir', path, '--port', str(port), *extra],
                stdout=log_handle, stderr=subprocess.STDOUT,
                cwd=PROJECT_DIR)
        # The child inherited its own duplicate of the log descriptor; the
        # parent handle is closed by the ``with`` block above.
        self.procs.append(proc)
        deadline = time.monotonic() + 15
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

    def upload_full(self, buffer, producer='east', aid=1,
                    size=QUOTA, first_index=None):
        count = (size + CHUNK - 1) // CHUNK
        buffer.apply({'op': 'begin_attachment', 'producer': producer,
                       'id': aid, 'time': 4, 'bytes': size})
        order = None
        indices = list(range(count))
        if first_index is not None:
            indices = [first_index] + [i for i in range(count)
                                       if i != first_index]
        for index in indices:
            length = min(CHUNK, size - index * CHUNK)
            buffer.apply({'op': 'put_attachment', 'producer': producer,
                           'id': aid, 'index': index,
                           'data': b64(chunk_pattern(index, length))})
        buffer.apply({'op': 'commit_attachment', 'producer': producer,
                      'id': aid})
        return count

    def publish(self, buffer, producer='east', aid=1):
        for name in ('east', 'west'):
            buffer.apply({'op': 'watermark', 'producer': name, 'time': 4})
        drained = buffer.apply({'op': 'drain'})
        return drained

    def attachment(self, buffer, producer='east', aid=1):
        return buffer.attachments[(producer, aid)]

    def assert_corrupt(self, func, *args, **kwargs):
        with self.assertRaises(ValueError) as caught:
            func(*args, **kwargs)
        self.assertEqual(str(caught.exception), 'attachment corrupt')


class CredentialTests(RepairBase):
    def test_credential_minted_and_survives_reopen_and_compaction(self):
        path = self.path('cred')
        buffer = self.make(name='cred')
        size = 2 * CHUNK + 100
        self.upload_full(buffer, size=size)
        attachment = self.attachment(buffer)
        self.assertEqual(set(attachment['creds']), {0, 1, 2})
        for index in range(3):
            length = min(CHUNK, size - index * CHUNK)
            self.assertEqual(
                attachment['creds'][index],
                hashlib.sha256(chunk_pattern(index, length)).hexdigest())
        buffer.close()
        self.buffers.remove(buffer)

        reopened = self.reopen(path)
        self.assertEqual(set(reopened.attachments[('east', 1)]['creds']),
                         {0, 1, 2})
        reopened.storage.compact()
        reopened.close()
        self.buffers.remove(reopened)

        compacted = self.reopen(path)
        creds = compacted.attachments[('east', 1)]['creds']
        self.assertEqual(creds[0],
                         hashlib.sha256(chunk_pattern(0)).hexdigest())
        self.assertEqual(creds[2],
                         hashlib.sha256(chunk_pattern(2, 100)).hexdigest())
        # The snapshot itself carries the credentials in the new shape.
        with open(os.path.join(path, 'holdback.log'), 'rb') as handle:
            snapshot = json.loads(handle.readline())
        self.assertEqual(snapshot['kind'], 'snapshot')
        saved = next(a for a in snapshot['attachments'] if a['id'] == 1)
        self.assertTrue(all(isinstance(chunk, dict) and chunk['cred']
                            for chunk in saved['chunks']))
        compacted.close()
        self.buffers.remove(compacted)

    def test_new_chunks_after_upgrade_in_one_attachment_all_credentialed(self):
        # Every first successful confirmation from the new code is
        # credentialed immediately, including out-of-order uploads.
        buffer = self.make()
        buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                      'id': 1, 'time': 1, 'bytes': CHUNK + 7})
        buffer.apply({'op': 'put_attachment', 'producer': 'east', 'id': 1,
                      'index': 1, 'data': b64(b't' * 7)})
        buffer.apply({'op': 'put_attachment', 'producer': 'east', 'id': 1,
                      'index': 0, 'data': b64(chunk_pattern(0))})
        creds = self.attachment(buffer)['creds']
        self.assertEqual(set(creds), {0, 1})
        self.assertEqual(creds[1], hashlib.sha256(b't' * 7).hexdigest())


class CorruptionGateTests(RepairBase):
    def _setup_corruptible(self, name='corrupt', size=3 * CHUNK):
        path = self.path(name)
        buffer = self.make(name=name)
        self.upload_full(buffer, size=size, first_index=2)
        drained = self.publish(buffer)
        self.assertEqual(drained['events'][0]['seq'], 1)
        buffer.apply({'op': 'open_report'})
        return path, buffer

    def test_same_length_mutation_gates_reads_and_ack(self):
        path, buffer = self._setup_corruptible()
        attachment = self.attachment(buffer)
        # A successful read before corruption caches the original bytes.
        before = buffer.apply({'op': 'read_attachment', 'seq': 1,
                               'offset': CHUNK, 'length': CHUNK})
        self.assertEqual(base64.b64decode(before['data']),
                         chunk_pattern(1))
        corrupt_file(path, attachment['order'], 1)

        # Ranges confined to intact chunks still return original bytes.
        r0 = buffer.apply({'op': 'read_attachment', 'seq': 1,
                          'offset': 0, 'length': CHUNK})
        self.assertEqual(base64.b64decode(r0['data']), chunk_pattern(0))
        r2 = buffer.apply({'op': 'read_attachment', 'seq': 1,
                          'offset': 2 * CHUNK, 'length': CHUNK})
        self.assertEqual(base64.b64decode(r2['data']), chunk_pattern(2))
        tail = buffer.apply({'op': 'read_attachment', 'seq': 1,
                             'offset': 2 * CHUNK + CHUNK - 16,
                             'length': 16})
        self.assertEqual(base64.b64decode(tail['data']),
                         chunk_pattern(2)[-16:])

        # The previously cached chunk is still re-verified on disk.
        self.assert_corrupt(
            buffer.apply, {'op': 'read_attachment', 'seq': 1,
                           'offset': CHUNK, 'length': 32})
        # Cross-chunk ranges touching the damaged block fail wholly.
        self.assert_corrupt(
            buffer.apply, {'op': 'read_attachment', 'seq': 1,
                           'offset': CHUNK - 8, 'length': 16})
        # The open report source is gated identically.
        self.assert_corrupt(
            buffer.apply, {'op': 'read_attachment', 'seq': 1,
                           'report_id': 1, 'offset': CHUNK + 5,
                           'length': 10})
        # The audit advance crossing seq 1 is rejected with no movement.
        self.assertEqual(buffer.acked_through, 0)
        self.assert_corrupt(buffer.apply, {'op': 'ack', 'through': 1})
        self.assertEqual(buffer.acked_through, 0)
        self.assertEqual(buffer.apply({'op': 'ack', 'through': 0}),
                         {'acked': 0})
        # No ack journal record was appended for the rejected advance.
        with open(os.path.join(path, 'holdback.log'), 'rb') as handle:
            journal = handle.read().decode('utf-8')
        self.assertNotIn('"kind":"ack"', journal)

    def test_short_read_and_missing_file_are_corrupt(self):
        path, buffer = self._setup_corruptible(name='short')
        attachment = self.attachment(buffer)
        data_path = os.path.join(path,
                                'holdback.att-%d' % attachment['order'])
        # Truncate inside chunk 1's region: its pread comes back short.
        with open(data_path, 'r+b') as handle:
            handle.truncate(CHUNK + 10)
        self.assert_corrupt(
            buffer.apply, {'op': 'read_attachment', 'seq': 1,
                           'offset': CHUNK, 'length': 16})
        self.assert_corrupt(buffer.apply, {'op': 'ack', 'through': 1})
        self.assertEqual(buffer.acked_through, 0)

        # Restore a full (but wrong-credential-free) file then remove it.
        with open(data_path, 'wb') as handle:
            for index in range(3):
                handle.write(chunk_pattern(index))
        os.unlink(data_path)
        self.assert_corrupt(
            buffer.apply, {'op': 'read_attachment', 'seq': 1,
                           'offset': 0, 'length': 1})
        self.assert_corrupt(buffer.apply, {'op': 'ack', 'through': 1})

    def test_ack_gate_only_crosses_new_positions_and_keeps_old_confirm(self):
        path = self.path('ackgate')
        buffer = self.make(name='ackgate')
        self.upload_full(buffer, size=CHUNK)
        self.publish(buffer)  # seq 1 = attachment
        buffer.apply({'op': 'ack', 'through': 1})
        self.assertEqual(buffer.acked_through, 1)
        # Later corruption of the already confirmed position does not roll
        # the confirmation back; report/online reads still check it.
        corrupt_file(path, self.attachment(buffer)['order'], 0)
        self.assertEqual(buffer.apply({'op': 'ack', 'through': 1}),
                         {'acked': 1})  # duplicate answers as before
        self.assert_corrupt(
            buffer.apply, {'op': 'read_attachment', 'seq': 1,
                           'offset': 0, 'length': 4})
        # Publish plain events seq 2..4 and advance past them: the gate
        # only inspects newly crossed positions, so this succeeds.
        for n, t in enumerate((5, 6, 7)):
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': t,
                          'value': 'v%d' % n})
            buffer.apply({'op': 'watermark', 'producer': 'east',
                          'time': t})
            buffer.apply({'op': 'watermark', 'producer': 'west',
                          'time': t})
            drained = buffer.apply({'op': 'drain'})
            buffer.apply({'op': 'ack',
                          'through': drained['events'][-1]['seq']})
        self.assertEqual(buffer.acked_through, 4)

    def test_ack_rejected_when_newly_crossed_attachment_corrupt(self):
        buffer = self.make()
        self.upload_full(buffer, size=CHUNK)  # seq 1 attachment
        # A plain event at the same time becomes seq 2.
        buffer.apply({'op': 'offer', 'producer': 'west', 'time': 4,
                      'value': 'w'})
        self.publish(buffer)
        # Advance over nothing but validate the gate at through=2 after
        # corrupting the attachment.
        corrupt_file(buffer.state_dir, self.attachment(buffer)['order'], 0)
        self.assert_corrupt(buffer.apply, {'op': 'ack', 'through': 2})
        self.assertEqual(buffer.acked_through, 0)
        # through=0 remains the legal no-op reply.
        self.assertEqual(buffer.apply({'op': 'ack', 'through': 0}),
                         {'acked': 0})


class RepairChunkTests(RepairBase):
    def _corrupt_mid_attachment(self, name='repair', size=4 * CHUNK,
                                index=1, report=True):
        path = self.path(name)
        buffer = self.make(name=name)
        self.upload_full(buffer, size=size)
        self.publish(buffer)
        if report:
            buffer.apply({'op': 'open_report'})
        corrupt_file(path, self.attachment(buffer)['order'], index)
        return path, buffer

    def test_forged_bytes_conflict_and_correct_repair_succeeds(self):
        path, buffer = self._corrupt_mid_attachment(index=1)
        original = chunk_pattern(1)
        # Forged (but valid-length) block is rejected against the cred.
        with self.assertRaises(ValueError) as caught:
            buffer.apply({'op': 'repair_chunk', 'producer': 'east',
                          'id': 1, 'index': 1,
                          'data': b64(chunk_pattern(2))})
        self.assertEqual(str(caught.exception),
                         'attachment chunk conflict')
        # The disk stays corrupt after the rejected attempt.
        self.assert_corrupt(
            buffer.apply, {'op': 'read_attachment', 'seq': 1,
                           'offset': CHUNK, 'length': 8})
        # The correct original block repairs in one request.
        reply = buffer.apply({'op': 'repair_chunk', 'producer': 'east',
                              'id': 1, 'index': 1, 'data': b64(original)})
        self.assertEqual(reply, {'repaired': 1})
        read = buffer.apply({'op': 'read_attachment', 'seq': 1,
                             'offset': CHUNK, 'length': CHUNK})
        self.assertEqual(base64.b64decode(read['data']), original)
        # Same-content repair of the now-intact block repeats successfully.
        self.assertEqual(
            buffer.apply({'op': 'repair_chunk', 'producer': 'east',
                          'id': 1, 'index': 1, 'data': b64(original)}),
            {'repaired': 1})
        # A different block still conflicts even after repair.
        with self.assertRaises(ValueError) as caught:
            buffer.apply({'op': 'repair_chunk', 'producer': 'east',
                          'id': 1, 'index': 1,
                          'data': b64(chunk_pattern(0))})
        self.assertEqual(str(caught.exception),
                         'attachment chunk conflict')
        # Ack can cross the repaired position.
        self.assertEqual(buffer.apply({'op': 'ack', 'through': 1}),
                         {'acked': 1})

    def test_repair_parameter_rules_match_put(self):
        buffer = self.make()
        buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                      'id': 1, 'time': 1, 'bytes': 2 * CHUNK + 100})
        buffer.apply({'op': 'put_attachment', 'producer': 'east', 'id': 1,
                      'index': 0, 'data': b64(chunk_pattern(0))})
        # Invalid id / index / data framing keep the upload validation
        # errors rather than the eligibility error.
        with self.assertRaises(ValueError) as caught:
            buffer.apply({'op': 'repair_chunk', 'producer': 'east',
                          'id': 0, 'index': 0, 'data': b64(b'x')})
        self.assertEqual(str(caught.exception), 'invalid attachment id')
        for bad_index in (-1, 3, '0', True):
            with self.assertRaises(ValueError) as caught:
                buffer.apply({'op': 'repair_chunk', 'producer': 'east',
                              'id': 1, 'index': bad_index,
                              'data': b64(chunk_pattern(0))})
            self.assertEqual(str(caught.exception),
                             'attachment chunk out of range')
        with self.assertRaises(ValueError):
            buffer.apply({'op': 'repair_chunk', 'producer': 'east',
                          'id': 1, 'index': 0, 'data': '!!!not-b64!!!'})
        with self.assertRaises(ValueError) as caught:
            buffer.apply({'op': 'repair_chunk', 'producer': 'east',
                          'id': 1, 'index': 0,
                          'data': b64(chunk_pattern(0)[:-1])})
        self.assertEqual(str(caught.exception), 'invalid attachment chunk')
        # Unknown reservation is an eligibility failure for repair.
        with self.assertRaises(ValueError) as caught:
            buffer.apply({'op': 'repair_chunk', 'producer': 'east',
                          'id': 99, 'index': 0,
                          'data': b64(chunk_pattern(0))})
        self.assertEqual(str(caught.exception),
                         'attachment repair unavailable')
        # A not-yet-confirmed index (chunk 1 exists in the declared range
        # but was never uploaded) is ineligible even with valid bytes.
        with self.assertRaises(ValueError) as caught:
            buffer.apply({'op': 'repair_chunk', 'producer': 'east',
                          'id': 1, 'index': 1,
                          'data': b64(chunk_pattern(1))})
        self.assertEqual(str(caught.exception),
                         'attachment repair unavailable')

    def test_put_retry_never_repairs_corrupt_protected_chunk(self):
        path, buffer = self._corrupt_mid_attachment(name='putretry',
                                                   index=0)
        original = chunk_pattern(0)
        # Faithful put retry is answered from the credential, not the
        # corrupt disk value, and does not restore the file.
        self.assertEqual(
            buffer.apply({'op': 'put_attachment', 'producer': 'east',
                          'id': 1, 'index': 0, 'data': b64(original)}),
            {'stored': 0})
        self.assert_corrupt(
            buffer.apply, {'op': 'read_attachment', 'seq': 1,
                           'offset': 0, 'length': 4})
        # Different bytes still conflict.
        with self.assertRaises(ValueError) as caught:
            buffer.apply({'op': 'put_attachment', 'producer': 'east',
                          'id': 1, 'index': 0,
                          'data': b64(chunk_pattern(1))})
        self.assertEqual(str(caught.exception),
                         'attachment chunk conflict')
        # The dedicated repair restores it.
        self.assertEqual(
            buffer.apply({'op': 'repair_chunk', 'producer': 'east',
                          'id': 1, 'index': 0, 'data': b64(original)}),
            {'repaired': 0})
        read = buffer.apply({'op': 'read_attachment', 'seq': 1,
                             'offset': 0, 'length': CHUNK})
        self.assertEqual(base64.b64decode(read['data']), original)

    def test_repair_works_while_pending_slot_references(self):
        # A credentialed confirmed chunk of a reservation still sitting in
        # the pending queue (not yet published) is repairable.
        buffer = self.make(name='pending')
        buffer.apply({'op': 'begin_attachment', 'producer': 'east',
                      'id': 1, 'time': 10, 'bytes': CHUNK})
        buffer.apply({'op': 'put_attachment', 'producer': 'east', 'id': 1,
                      'index': 0, 'data': b64(chunk_pattern(0))})
        corrupt_file(buffer.state_dir, self.attachment(buffer)['order'], 0)
        self.assertEqual(
            buffer.apply({'op': 'repair_chunk', 'producer': 'east',
                          'id': 1, 'index': 0,
                          'data': b64(chunk_pattern(0))}),
            {'repaired': 0})
        # Cancel still releases the reservation afterwards.
        self.assertEqual(
            buffer.apply({'op': 'cancel_attachment', 'producer': 'east',
                          'id': 1}), {'canceled': 1})
        with self.assertRaises(ValueError) as caught:
            buffer.apply({'op': 'repair_chunk', 'producer': 'east',
                          'id': 1, 'index': 0,
                          'data': b64(chunk_pattern(0))})
        self.assertEqual(str(caught.exception),
                         'attachment repair unavailable')

    def test_repair_rejected_after_last_report_reference_closes(self):
        path = self.path('close')
        buffer = self.make(name='close')
        self.upload_full(buffer, size=4 * CHUNK)
        self.publish(buffer)  # seq 1 stays in the online window
        buffer.apply({'op': 'open_report'})  # report id 1 also references it
        # Ack and publish four events so seq 1 rolls out of the online
        # window; the open report keeps the attachment alive.
        buffer.apply({'op': 'ack', 'through': 1})
        for n, t in enumerate(range(5, 9)):
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': t,
                          'value': 'v%d' % n})
            buffer.apply({'op': 'watermark', 'producer': 'east',
                          'time': t})
            buffer.apply({'op': 'watermark', 'producer': 'west',
                          'time': t})
            drained = buffer.apply({'op': 'drain'})
            buffer.apply({'op': 'ack',
                          'through': drained['events'][-1]['seq']})
        self.assertNotIn(1, buffer.replay)
        self.assertIn(('east', 1), buffer.attachments)
        # While the report is open the attachment is still repairable.
        corrupt_file(path, self.attachment(buffer)['order'], 1)
        self.assertEqual(
            buffer.apply({'op': 'repair_chunk', 'producer': 'east',
                          'id': 1, 'index': 1,
                          'data': b64(chunk_pattern(1))}),
            {'repaired': 1})
        # Closing the report drops the last reference.
        self.assertEqual(buffer.apply({'op': 'close_report',
                                      'report_id': 1}), {'closed': 1})
        self.assertEqual(buffer.attachments, {})
        self.assertFalse(
            any(name.startswith('holdback.att-')
                for name in os.listdir(path)))
        with self.assertRaises(ValueError) as caught:
            buffer.apply({'op': 'repair_chunk', 'producer': 'east',
                          'id': 1, 'index': 1,
                          'data': b64(chunk_pattern(1))})
        self.assertEqual(str(caught.exception),
                         'attachment repair unavailable')

    def test_repair_rejected_after_eviction_without_report(self):
        path = self.path('evict')
        buffer = self.make(name='evict')
        self.upload_full(buffer, size=CHUNK)
        self.publish(buffer)  # seq 1
        buffer.apply({'op': 'ack', 'through': 1})
        # Fill and drain four more events so seq 1 rolls out of the window.
        for n, t in enumerate(range(5, 9)):
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': t,
                          'value': 'v%d' % n})
            buffer.apply({'op': 'watermark', 'producer': 'east',
                          'time': t})
            buffer.apply({'op': 'watermark', 'producer': 'west',
                          'time': t})
            drained = buffer.apply({'op': 'drain'})
            buffer.apply({'op': 'ack',
                          'through': drained['events'][-1]['seq']})
        self.assertNotIn(1, buffer.replay)
        self.assertEqual(buffer.attachments, {})
        with self.assertRaises(ValueError) as caught:
            buffer.apply({'op': 'repair_chunk', 'producer': 'east',
                          'id': 1, 'index': 0,
                          'data': b64(chunk_pattern(0))})
        self.assertEqual(str(caught.exception),
                         'attachment repair unavailable')


class UpgradeMixedTests(RepairBase):
    """Pre-upgrade journals contain attach_put records without ``cred``
    and snapshots list bare chunk indices; those blocks keep the old
    disk-trusting behaviour and must never gain a credential via
    repair."""

    def _write_legacy_journal(self, path, mixed):
        size = 4 * CHUNK
        with open(os.path.join(path, 'holdback.att-0'), 'wb') as handle:
            for index in range(4):
                handle.write(chunk_pattern(index))
        records = [
            {'kind': 'attachment_mode', 'enabled': True},
            {'kind': 'attach_begin', 'producer': 'east', 'id': 1,
             'time': 4, 'bytes': size, 'order': 0},
        ]
        for index in range(4):
            record = {'kind': 'attach_put', 'producer': 'east', 'id': 1,
                      'index': index}
            if mixed and index >= 2:
                record['cred'] = hashlib.sha256(
                    chunk_pattern(index)).hexdigest()
            records.append(record)
        records += [
            {'kind': 'attach_commit', 'producer': 'east', 'id': 1},
            {'kind': 'watermark', 'producer': 'east', 'time': 4},
            {'kind': 'watermark', 'producer': 'west', 'time': 4},
            {'kind': 'drain', 'frontier': 4, 'events': [
                {'seq': 1, 'time': 4, 'producer': 'east',
                 'attachment': 1, 'bytes': size, 'order': 0}]},
            {'kind': 'open_report', 'id': 1, 'first': 1, 'last': 1},
        ]
        with open(os.path.join(path, 'holdback.log'), 'wb') as handle:
            for record in records:
                handle.write(json.dumps(record, separators=(',', ':'))
                             .encode('utf-8') + b'\n')

    def test_pure_legacy_chunks_keep_old_behavior_and_repair_refused(self):
        path = self.path('legacy')
        self._write_legacy_journal(path, mixed=False)
        buffer = self.reopen(path)
        self.assertEqual(self.attachment(buffer)['creds'], {})
        corrupt_file(path, 0, 1)
        # Old read behaviour: the current disk bytes are returned.
        result = buffer.apply({'op': 'read_attachment', 'seq': 1,
                               'offset': CHUNK + 12345, 'length': 1})
        self.assertEqual(base64.b64decode(result['data']),
                         bytes([1 ^ 0x5A]))
        # Old confirmation behaviour: the ack advances without verification.
        self.assertEqual(buffer.apply({'op': 'ack', 'through': 1}),
                         {'acked': 1})
        # Repair cannot fabricate a credential for a legacy chunk.
        with self.assertRaises(ValueError) as caught:
            buffer.apply({'op': 'repair_chunk', 'producer': 'east',
                          'id': 1, 'index': 1,
                          'data': b64(chunk_pattern(1))})
        self.assertEqual(str(caught.exception),
                         'attachment repair unavailable')
        self.assertEqual(self.attachment(buffer)['creds'], {})

    def test_mixed_attachment_classes_coexist(self):
        path = self.path('mixed')
        self._write_legacy_journal(path, mixed=True)
        buffer = self.reopen(path)
        attachment = self.attachment(buffer)
        self.assertEqual(set(attachment['creds']), {2, 3})
        corrupt_file(path, 0, 1)  # legacy chunk
        corrupt_file(path, 0, 2)  # protected chunk
        # Legacy chunk still served from current disk bytes.
        result = buffer.apply({'op': 'read_attachment', 'seq': 1,
                               'offset': CHUNK + 12345, 'length': 1,
                               'report_id': 1})
        self.assertEqual(base64.b64decode(result['data']),
                         bytes([1 ^ 0x5A]))
        # Intact protected chunk reads original.
        result = buffer.apply({'op': 'read_attachment', 'seq': 1,
                               'offset': 3 * CHUNK, 'length': 4})
        self.assertEqual(base64.b64decode(result['data']),
                         chunk_pattern(3)[:4])
        # Corrupt protected chunk is gated everywhere.
        self.assert_corrupt(
            buffer.apply, {'op': 'read_attachment', 'seq': 1,
                           'offset': 2 * CHUNK, 'length': 8})
        self.assert_corrupt(
            buffer.apply, {'op': 'read_attachment', 'seq': 1,
                           'report_id': 1, 'offset': 2 * CHUNK,
                           'length': 8})
        self.assert_corrupt(buffer.apply, {'op': 'ack', 'through': 1})
        self.assertEqual(buffer.acked_through, 0)
        # Legacy repair refused without credential creation.
        with self.assertRaises(ValueError) as caught:
            buffer.apply({'op': 'repair_chunk', 'producer': 'east',
                          'id': 1, 'index': 1,
                          'data': b64(chunk_pattern(1))})
        self.assertEqual(str(caught.exception),
                         'attachment repair unavailable')
        self.assertNotIn(1, attachment['creds'])
        # Forged protected repair conflicts; correct repair restores.
        with self.assertRaises(ValueError) as caught:
            buffer.apply({'op': 'repair_chunk', 'producer': 'east',
                          'id': 1, 'index': 2,
                          'data': b64(chunk_pattern(3))})
        self.assertEqual(str(caught.exception),
                         'attachment chunk conflict')
        self.assertEqual(
            buffer.apply({'op': 'repair_chunk', 'producer': 'east',
                          'id': 1, 'index': 2,
                          'data': b64(chunk_pattern(2))}),
            {'repaired': 2})
        self.assertEqual(
            buffer.apply({'op': 'read_attachment', 'seq': 1,
                          'report_id': 1, 'offset': 2 * CHUNK,
                          'length': CHUNK}),
            # compare via decoded below
            {'data': b64(chunk_pattern(2))})
        # The ack gate now passes (legacy chunk 1 is not credentialed).
        self.assertEqual(buffer.apply({'op': 'ack', 'through': 1}),
                         {'acked': 1})
        # Compaction and reopen preserve the class split.
        buffer.storage.compact()
        buffer.close()
        self.buffers.remove(buffer)
        reopened = self.reopen(path)
        self.assertEqual(set(self.attachment(reopened)['creds']), {2, 3})
        result = reopened.apply({'op': 'read_attachment', 'seq': 1,
                                'report_id': 1,
                                'offset': 2 * CHUNK, 'length': 16})
        self.assertEqual(base64.b64decode(result['data']),
                         chunk_pattern(2)[:16])
        with self.assertRaises(ValueError) as caught:
            reopened.apply({'op': 'repair_chunk', 'producer': 'east',
                           'id': 1, 'index': 0,
                           'data': b64(chunk_pattern(0))})
        self.assertEqual(str(caught.exception),
                         'attachment repair unavailable')


class TcpRepairTests(RepairBase):
    def test_tcp_repair_protocol_and_error_documents(self):
        buffer = self.make(name='tcp-repair')
        port = self.start_server(buffer)
        client = self.connect(port)
        client.send('begin_attachment', producer='east', id=1,
                    time=4, bytes=CHUNK + 10)
        self.assertEqual(
            client.send('put_attachment', producer='east', id=1, index=0,
                        data=b64(chunk_pattern(0))), {'stored': 0})
        self.assertEqual(
            client.send('put_attachment', producer='east', id=1, index=1,
                        data=b64(chunk_pattern(1, 10))), {'stored': 1})
        self.assertEqual(
            client.send('commit_attachment', producer='east', id=1),
            {'committed': 1})
        client.send('watermark', producer='east', time=4)
        client.send('watermark', producer='west', time=4)
        drained = client.send('drain')
        self.assertEqual(drained['events'][0]['seq'], 1)
        client.send('open_report')
        corrupt_file(buffer.state_dir, self.attachment(buffer)['order'], 0)
        # Exact error documents over the wire.
        self.assertEqual(
            client.send('read_attachment', seq=1, offset=0, length=16),
            {'error': 'attachment corrupt'})
        self.assertEqual(
            client.send('ack', through=1),
            {'error': 'attachment corrupt'})
        self.assertEqual(
            client.send('repair_chunk', producer='east', id=1, index=0,
                        data=b64(chunk_pattern(1))),
            {'error': 'attachment chunk conflict'})
        # A full 256 KiB repair frame is accepted past the 2 KiB cap.
        reply = client.send('repair_chunk', producer='east', id=1, index=0,
                             data=b64(chunk_pattern(0)))
        self.assertEqual(reply, {'repaired': 0})
        read = client.send('read_attachment', seq=1, report_id=1,
                           offset=0, length=CHUNK)
        self.assertEqual(base64.b64decode(read['data']),
                         chunk_pattern(0))
        # The op is unknown on a directory that never enabled attachments.
        plain = self.make(name='plain', attachments=False)
        plain_port = self.start_server(plain)
        plain_client = self.connect(plain_port)
        self.assertEqual(
            plain_client.send('repair_chunk', producer='east', id=1,
                              index=0, data=b64(b'x')),
            {'error': 'unknown operation'})


class SubprocessAcceptanceTests(RepairBase):
    def test_acceptance_corrupt_repair_wchar_kill_evict_report(self):
        if not sys.platform.startswith('linux'):
            self.skipTest('/proc wchar accounting is Linux-only')
        path = self.path('accept')
        budget = self.budget()
        port = free_port()
        proc = self.spawn_server(path, port, extra=('--attachments',))
        client = self.connect(port)

        # Capacity and replay capacity are both 4; occupy the whole 8 MiB
        # quota with one attachment and open a report.
        self.assertEqual(
            client.send('begin_attachment', producer='east', id=1,
                         time=4, bytes=QUOTA), {'id': 1})
        self.assertEqual(
            client.send('offer', producer='west', time=4, value='w'),
            {'queued': 2})
        for index in range(32):
            self.assertEqual(
                client.send('put_attachment', producer='east', id=1,
                             index=index,
                             data=b64(chunk_pattern(index))),
                {'stored': index})
        self.assertEqual(client.send('commit_attachment',
                                     producer='east', id=1),
                         {'committed': 1})
        client.send('watermark', producer='east', time=4)
        client.send('watermark', producer='west', time=4)
        drained = client.send('drain')
        self.assertEqual([event['seq'] for event in drained['events']],
                         [1, 2])
        self.assertEqual(client.send('open_report'),
                         {'report_id': 1, 'first': 1, 'last': 2})
        self.assertLessEqual(directory_bytes(path), budget)

        # Same-length corruption of one middle chunk.
        corrupt_file(path, 0, MID)

        # Reads that do not touch the damaged block succeed.
        read = client.send('read_attachment', seq=1, offset=0,
                           length=CHUNK)
        self.assertEqual(base64.b64decode(read['data']),
                         chunk_pattern(0))
        read = client.send('read_attachment', seq=1,
                           offset=31 * CHUNK, length=CHUNK)
        self.assertEqual(base64.b64decode(read['data']),
                         chunk_pattern(31))
        read = client.send('read_attachment', seq=1,
                           offset=MID * CHUNK - 4096, length=4096)
        self.assertEqual(base64.b64decode(read['data']),
                         bytes([MID - 1]) * 4096)
        # Touching the block yields the exact error and no data.
        self.assertEqual(
            client.send('read_attachment', seq=1,
                        offset=MID * CHUNK, length=100),
            {'error': 'attachment corrupt'})
        self.assertEqual(
            client.send('read_attachment', seq=1, report_id=1,
                        offset=MID * CHUNK + 10, length=10),
            {'error': 'attachment corrupt'})
        # The crossing ack is refused and progress does not move.
        self.assertEqual(client.send('ack', through=1),
                         {'error': 'attachment corrupt'})
        self.assertEqual(client.send('ack', through=0), {'acked': 0})
        self.assertEqual(client.send('ack', through=2),
                         {'error': 'attachment corrupt'})
        # Forged repair data is rejected.
        self.assertEqual(
            client.send('repair_chunk', producer='east', id=1,
                        index=MID, data=b64(chunk_pattern(MID + 1))),
            {'error': 'attachment chunk conflict'})
        self.assertEqual(
            client.send('read_attachment', seq=1,
                        offset=MID * CHUNK, length=1),
            {'error': 'attachment corrupt'})

        # One correct repair request; the server process's cumulative
        # /proc wchar increment for this request must stay at 1 MiB.
        before_wchar = server_wchar(proc.pid)
        reply = client.send('repair_chunk', producer='east', id=1,
                            index=MID, data=b64(chunk_pattern(MID)))
        after_wchar = server_wchar(proc.pid)
        wchar_delta = after_wchar - before_wchar
        self.assertEqual(reply, {'repaired': MID})
        self.assertGreaterEqual(wchar_delta, CHUNK)
        self.assertLessEqual(wchar_delta, 1024 * 1024,
                             'repair wrote %d wchar bytes' % wchar_delta)
        self.assertLessEqual(directory_bytes(path), budget)
        read = client.send('read_attachment', seq=1,
                           offset=MID * CHUNK, length=CHUNK)
        self.assertEqual(base64.b64decode(read['data']),
                         chunk_pattern(MID))
        # Intact-block same-content requests repeat successfully.
        self.assertEqual(
            client.send('repair_chunk', producer='east', id=1,
                        index=MID, data=b64(chunk_pattern(MID))),
            {'repaired': MID})
        client.close()
        self.clients.remove(client)

        # Hard exit right after the successful repair; reopen without the
        # --attachments switch (the durable marker keeps the mode).
        proc.kill()
        proc.wait(timeout=10)
        self.procs.remove(proc)
        port2 = free_port()
        proc2 = self.spawn_server(path, port2)
        reopened = self.connect(port2)
        read = reopened.send('read_attachment', seq=1, report_id=1,
                             offset=MID * CHUNK, length=CHUNK)
        self.assertEqual(base64.b64decode(read['data']),
                         chunk_pattern(MID))
        self.assertEqual(reopened.send('ack', through=1), {'acked': 1})
        self.assertEqual(reopened.send('ack', through=2), {'acked': 2})

        # Let the online window evict seq 1 with four new published,
        # acked events (window capacity 4).
        for n, t in enumerate(range(5, 9)):
            self.assertEqual(
                reopened.send('offer', producer='east', time=t,
                              value='v%d' % n), {'queued': 1})
            reopened.send('watermark', producer='east', time=t)
            reopened.send('watermark', producer='west', time=t)
            drained = reopened.send('drain')
            self.assertEqual([e['seq'] for e in drained['events']],
                             [n + 3])
            last = drained['events'][-1]['seq']
            self.assertEqual(reopened.send('ack', through=last),
                             {'acked': last})
        window = reopened.send('replay', after=2, limit=128)
        self.assertEqual([event['seq'] for event in window['events']],
                         [3, 4, 5, 6])
        report_page = reopened.send('read_report', report_id=1,
                                    after=0, limit=128)
        self.assertTrue(any(event.get('attachment') == 1
                           for event in report_page['events']))

        # Corrupt the same chunk again; repair while the original report is
        # the last reference; every byte still reads through that report.
        corrupt_file(path, 0, MID)
        self.assertEqual(
            reopened.send('read_attachment', seq=1, report_id=1,
                          offset=MID * CHUNK + 7, length=7),
            {'error': 'attachment corrupt'})
        self.assertEqual(
            reopened.send('repair_chunk', producer='east', id=1,
                          index=MID, data=b64(chunk_pattern(MID))),
            {'repaired': MID})
        whole = b''
        for index in range(32):
            piece = reopened.send('read_attachment', seq=1, report_id=1,
                                  offset=index * CHUNK, length=CHUNK)
            self.assertNotIn('error', piece)
            whole += base64.b64decode(piece['data'])
        self.assertEqual(
            whole, b''.join(chunk_pattern(index) for index in range(32)))
        self.assertLessEqual(directory_bytes(path), budget)

        # Closing the report drops the last reference; repair is refused.
        self.assertEqual(reopened.send('close_report', report_id=1),
                         {'closed': 1})
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if not any(name.startswith('holdback.att-')
                       for name in os.listdir(path)):
                break
            time.sleep(0.02)
        self.assertFalse(any(name.startswith('holdback.att-')
                             for name in os.listdir(path)))
        self.assertEqual(
            reopened.send('repair_chunk', producer='east', id=1,
                           index=MID, data=b64(chunk_pattern(MID))),
            {'error': 'attachment repair unavailable'})
        reopened.close()
        self.clients.remove(reopened)

    def test_repair_kill_before_reply_accepts_original_retry(self):
        path = self.path('midkill')
        port = free_port()
        proc = self.spawn_server(path, port, extra=('--attachments',))
        client = self.connect(port)
        client.send('begin_attachment', producer='east', id=1,
                    time=4, bytes=CHUNK)
        client.send('put_attachment', producer='east', id=1, index=0,
                    data=b64(chunk_pattern(0)))
        client.send('commit_attachment', producer='east', id=1)
        client.send('watermark', producer='east', time=4)
        client.send('watermark', producer='west', time=4)
        client.send('drain')
        client.send('open_report')
        client.close()
        self.clients.remove(client)
        corrupt_file(path, 0, 0)

        # Fire the original repair and kill the process before reading the
        # reply; either the full write landed or corruption persists and
        # the same original retry is accepted after reopen.
        raw = socket.create_connection(('127.0.0.1', port), timeout=5)
        frame = json.dumps({'op': 'repair_chunk', 'producer': 'east',
                            'id': 1, 'index': 0,
                            'data': b64(chunk_pattern(0))}).encode() + b'\n'
        raw.sendall(frame)
        proc.kill()
        proc.wait(timeout=10)
        self.procs.remove(proc)
        raw.close()

        port2 = free_port()
        self.spawn_server(path, port2)
        reopened = self.connect(port2)
        read = reopened.send('read_attachment', seq=1, report_id=1,
                             offset=0, length=CHUNK)
        if 'error' in read:
            self.assertEqual(read, {'error': 'attachment corrupt'})
            repaired = reopened.send('repair_chunk', producer='east',
                                     id=1, index=0,
                                     data=b64(chunk_pattern(0)))
            self.assertEqual(repaired, {'repaired': 0})
            read = reopened.send('read_attachment', seq=1, report_id=1,
                                 offset=0, length=CHUNK)
        self.assertEqual(base64.b64decode(read['data']),
                         chunk_pattern(0))


if __name__ == '__main__':
    unittest.main()
