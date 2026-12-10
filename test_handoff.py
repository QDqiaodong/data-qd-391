import json
import os
import shutil
import socket
import tempfile
import time
import unittest
from threading import Thread

from holdback import Holdback, Server


def free_port():
    with socket.socket() as probe:
        probe.bind(('127.0.0.1', 0))
        return probe.getsockname()[1]


def directory_bytes(path):
    return sum(os.path.getsize(os.path.join(path, name))
               for name in os.listdir(path)
               if os.path.isfile(os.path.join(path, name)))


class Instance:
    """A Holdback process analogue: one buffer behind one TCP server."""

    def __init__(self, case, name, port, standby=False, producers=('east',),
                 capacity=4, replay=4):
        self.case = case
        self.path = case.path(name)
        self.port = port
        self.producers = producers
        self.capacity = capacity
        self.replay = replay
        self.standby = standby
        self.buffer = None
        self.server = None
        self.thread = None

    def start(self):
        self.buffer = Holdback(self.producers, capacity=self.capacity,
                               state_dir=self.path,
                               replay_capacity=self.replay,
                               standby=self.standby)
        self.case.buffers.append(self.buffer)
        self.server = Server(self.port, self.buffer)
        self.port = self.server.server_address[1]
        self.thread = Thread(target=self.server.serve_forever,
                             kwargs={'poll_interval': .02})
        self.thread.start()
        return self

    def stop(self):
        if self.server is not None:
            self.server.shutdown()
            self.server.server_close()
            self.thread.join()
            self.server = None
        if self.buffer is not None:
            self.buffer.close()
            self.case.buffers.remove(self.buffer)
            self.buffer = None


class Client:
    def __init__(self, port):
        self.conn = socket.create_connection(('127.0.0.1', port), timeout=5)
        self.io = self.conn.makefile('rwb')

    def send(self, op, **payload):
        self.io.write(json.dumps({'op': op, **payload}).encode() + b'\n')
        self.io.flush()
        return json.loads(self.io.readline())

    def send_timed(self, op, **payload):
        started = time.monotonic()
        reply = self.send(op, **payload)
        return reply, time.monotonic() - started

    def close(self):
        self.conn.close()


class HandoffCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.buffers = []
        self.clients = []

    def tearDown(self):
        for client in self.clients:
            client.close()
        for buffer in self.buffers:
            buffer.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def path(self, name='state'):
        path = os.path.join(self.tmp, name)
        os.makedirs(path, exist_ok=True)
        return path

    def make(self, producers=('east', 'west'), capacity=4, replay=4,
             name='state', standby=False):
        buffer = Holdback(producers, capacity=capacity,
                          state_dir=self.path(name), replay_capacity=replay,
                          standby=standby)
        self.buffers.append(buffer)
        return buffer

    def connect(self, port):
        client = Client(port)
        self.clients.append(client)
        return client

    # -------------------------------------------------------------- serials
    def test_serial_offer_idempotence(self):
        buffer = self.make()
        request = {'op': 'offer', 'producer': 'east', 'time': 5,
                   'value': 'a', 'serial': 7}
        self.assertEqual(buffer.apply(request), {'queued': 1})
        # A faithful retry returns the original receipt and never re-queues.
        self.assertEqual(buffer.apply(dict(request)), {'queued': 1})
        self.assertEqual(len(buffer.queue), 1)
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': 5,
                          'value': 'b', 'serial': 7})
        self.assertEqual(str(error.exception), 'offer serial conflict')
        with self.assertRaises(ValueError):
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': 6,
                          'value': 'a', 'serial': 7})
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': 1,
                          'value': 'z', 'serial': 6})
        self.assertEqual(str(error.exception), 'stale offer serial')
        # A larger serial submits the next event normally.
        self.assertEqual(
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': 6,
                          'value': 'b', 'serial': 8}), {'queued': 2})
        # Only the last serial is remembered: 7 is now stale, not replayed.
        with self.assertRaises(ValueError) as error:
            buffer.apply(dict(request))
        self.assertEqual(str(error.exception), 'stale offer serial')
        # Serials are tracked per producer.
        self.assertEqual(
            buffer.apply({'op': 'offer', 'producer': 'west', 'time': 6,
                          'value': 'w', 'serial': 1}), {'queued': 3})

    def test_serial_validation(self):
        buffer = self.make()
        for bad in (0, -1, 2**63, '1', True, 1.5):
            with self.assertRaises(ValueError) as error:
                buffer.apply({'op': 'offer', 'producer': 'east', 'time': 1,
                              'value': 'x', 'serial': bad})
            self.assertEqual(str(error.exception), 'invalid offer serial')
        self.assertEqual(buffer.queue, [])
        self.assertEqual(
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': 1,
                          'value': 'x', 'serial': 2**63 - 1}), {'queued': 1})

    def test_serial_checks_precede_watermark_and_capacity(self):
        buffer = self.make()
        buffer.apply({'op': 'offer', 'producer': 'east', 'time': 1,
                      'value': 'x', 'serial': 3})
        for n in range(2, 5):
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': n,
                          'value': 'u%d' % n})
        # The queue is now full; serial retries and conflicts are still
        # answered before the capacity check.
        self.assertEqual(
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': 1,
                          'value': 'x', 'serial': 3}), {'queued': 1})
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': 1,
                          'value': 'y', 'serial': 3})
        self.assertEqual(str(error.exception), 'offer serial conflict')
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': 9,
                          'value': 'y', 'serial': 2})
        self.assertEqual(str(error.exception), 'stale offer serial')
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': 9,
                          'value': 'y', 'serial': 4})
        self.assertEqual(str(error.exception), 'holdback queue full')
        # Publish everything; the watermarked event keeps its receipt.
        for producer in ('east', 'west'):
            buffer.apply({'op': 'watermark', 'producer': producer, 'time': 4})
        drained = buffer.apply({'op': 'drain'})
        self.assertEqual(len(drained['events']), 4)
        self.assertEqual(
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': 1,
                          'value': 'x', 'serial': 3}), {'queued': 1})
        with self.assertRaises(ValueError):
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': 1,
                          'value': 'z', 'serial': 3})

    def test_failed_offer_does_not_consume_serial(self):
        buffer = self.make(capacity=2)
        buffer.apply({'op': 'offer', 'producer': 'east', 'time': 1,
                      'value': 'a', 'serial': 1})
        buffer.apply({'op': 'offer', 'producer': 'east', 'time': 2,
                      'value': 'filler'})
        with self.assertRaises(ValueError):
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': 3,
                          'value': 'b', 'serial': 2})
        for producer in ('east', 'west'):
            buffer.apply({'op': 'watermark', 'producer': producer, 'time': 2})
        buffer.apply({'op': 'drain'})
        # The failed attempt left serial 2 usable.
        self.assertEqual(
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': 3,
                          'value': 'b', 'serial': 2}), {'queued': 1})
        # An unnumbered offer does not clear the retry entitlement.
        buffer.apply({'op': 'offer', 'producer': 'east', 'time': 4,
                      'value': 'c'})
        self.assertEqual(
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': 3,
                          'value': 'b', 'serial': 2}), {'queued': 1})

    def test_serial_survives_restart_and_compaction(self):
        path = self.path('serial')
        buffer = self.make(name='serial')
        buffer.apply({'op': 'offer', 'producer': 'east', 'time': 1,
                      'value': 's', 'serial': 9})
        for producer in ('east', 'west'):
            buffer.apply({'op': 'watermark', 'producer': producer, 'time': 1})
        buffer.apply({'op': 'drain'})
        buffer.storage.compact()
        buffer.close()
        self.buffers.remove(buffer)

        reopened = Holdback(('east', 'west'), capacity=4, state_dir=path,
                            replay_capacity=4)
        self.buffers.append(reopened)
        self.assertEqual(
            reopened.apply({'op': 'offer', 'producer': 'east', 'time': 1,
                            'value': 's', 'serial': 9}), {'queued': 1})
        with self.assertRaises(ValueError) as error:
            reopened.apply({'op': 'offer', 'producer': 'east', 'time': 1,
                            'value': 't', 'serial': 9})
        self.assertEqual(str(error.exception), 'offer serial conflict')
        with self.assertRaises(ValueError) as error:
            reopened.apply({'op': 'offer', 'producer': 'east', 'time': 2,
                            'value': 't', 'serial': 8})
        self.assertEqual(str(error.exception), 'stale offer serial')

    # --------------------------------------------------------- standby gate
    def test_standby_rejects_traffic_until_promoted(self):
        standby = self.make(standby=True)
        for message in (
                {'op': 'offer', 'producer': 'east', 'time': 1, 'value': 'a'},
                {'op': 'watermark', 'producer': 'east', 'time': 1},
                {'op': 'drain'},
                {'op': 'ack', 'through': 0},
                {'op': 'replay', 'after': 0, 'limit': 1},
                {'op': 'open_report'},
                {'op': 'suspend', 'producer': 'east', 'generation': 0},
                {'op': 'promote'},
                {'op': 'prepare_handoff', 'port': 7701}):
            with self.assertRaises(ValueError) as error:
                standby.apply(message)
            self.assertEqual(str(error.exception), 'standby inactive')
        self.assertEqual(standby.apply({'op': 'handoff_status'}),
                         {'ready': False})

    def test_prepare_handoff_registration(self):
        buffer = self.make()
        self.assertEqual(buffer.apply({'op': 'handoff_status'}),
                         {'ready': False})
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'promote'})
        self.assertEqual(str(error.exception), 'standby not current')
        for bad in (0, 65536, '7700', True, 1.5):
            with self.assertRaises(ValueError):
                buffer.apply({'op': 'prepare_handoff', 'port': bad})
        # A registered but unreachable standby is not ready.
        port = free_port()
        self.assertEqual(buffer.apply({'op': 'prepare_handoff', 'port': port}),
                         {'preparing': True})
        self.assertEqual(buffer.apply({'op': 'handoff_status'}),
                         {'ready': False})
        with self.assertRaises(ValueError) as error:
            buffer.apply({'op': 'promote'})
        self.assertEqual(str(error.exception), 'standby not current')
        # The same target may be retried; a different one is rejected.
        self.assertEqual(buffer.apply({'op': 'prepare_handoff', 'port': port}),
                         {'preparing': True})
        with self.assertRaises(ValueError):
            buffer.apply({'op': 'prepare_handoff',
                          'port': free_port()})

    # ------------------------------------------------------------- handoff
    def test_handoff_of_an_idle_instance(self):
        primary = Instance(self, 'idle-main', free_port(),
                           producers=('east', 'west')).start()
        standby = Instance(self, 'idle-copy', free_port(),
                           producers=('east', 'west'), standby=True).start()
        try:
            client = self.connect(primary.port)
            self.assertEqual(client.send('prepare_handoff',
                                         port=standby.port),
                             {'preparing': True})
            self.assertEqual(client.send('handoff_status'), {'ready': True})
            self.assertEqual(client.send('promote'), {'active': True})
            self.assertEqual(client.send('promote'), {'active': True})
            # The original connection now proxies to the promoted standby.
            self.assertEqual(
                client.send('offer', producer='east', time=1, value='a'),
                {'queued': 1})
            direct = self.connect(standby.port)
            self.assertEqual(
                direct.send('offer', producer='west', time=2, value='b'),
                {'queued': 2})
            self.assertEqual(client.send('watermark', producer='east',
                                         time=2), {'watermark': 2})
            self.assertEqual(client.send('watermark', producer='west',
                                         time=2), {'watermark': 2})
            drained = direct.send('drain')
            self.assertEqual([event['value'] for event in drained['events']],
                             ['a', 'b'])
        finally:
            primary.stop()
            standby.stop()

    def test_acceptance_handoff_scenario(self):
        primary = Instance(self, 'main', free_port()).start()
        standby = Instance(self, 'copy', free_port(), standby=True).start()
        client = self.connect(primary.port)
        try:
            # The standby refuses service until it takes over.
            probe = self.connect(standby.port)
            for message in ({'op': 'offer', 'producer': 'east', 'time': 1,
                             'value': 'early'},
                            {'op': 'watermark', 'producer': 'east',
                             'time': 1},
                            {'op': 'drain'}):
                self.assertEqual(probe.send(**message),
                                 {'error': 'standby inactive'})
            probe.close()
            self.clients.remove(probe)

            # Register the standby and let it catch up with the prefix.
            self.assertEqual(client.send('prepare_handoff',
                                         port=standby.port),
                             {'preparing': True})
            self.assertEqual(client.send('handoff_status'), {'ready': True})

            # Rolling traffic: publishes, acks and a membership dance, all
            # replicated to the standby.  An investigation report stays open.
            top = self.roll(client, 0, 3)
            opened = client.send('open_report')
            self.assertEqual(opened['report_id'], 1)
            self.assertEqual((opened['first'], opened['last']),
                             (top - 3, top))
            self.assertEqual(client.send('suspend', producer='east',
                                         generation=0), {'generation': 1})
            self.assertEqual(client.send('resume', producer='east',
                                         generation=1, time=11),
                             {'generation': 2})
            top = self.roll(client, 12, 2)

            # The standby drops out; the original connection keeps full
            # service within the two second budget while the journal
            # compacts and the standby cannot be promoted.
            standby.stop()
            self.assertEqual(client.send('handoff_status'), {'ready': False})
            self.assertEqual(client.send('promote'),
                             {'error': 'standby not current'})
            slowest = 0.0
            base = 20
            while True:
                for n in range(4):
                    reply, elapsed = client.send_timed(
                        'offer', producer='east', time=base + n,
                        value='v%d-%s' % (base + n, 'x' * 100))
                    slowest = max(slowest, elapsed)
                    self.assertEqual(reply, {'queued': n + 1})
                reply, elapsed = client.send_timed(
                    'watermark', producer='east', time=base + 3)
                slowest = max(slowest, elapsed)
                self.assertEqual(reply, {'watermark': base + 3})
                drained, elapsed = client.send_timed('drain')
                slowest = max(slowest, elapsed)
                self.assertEqual(len(drained['events']), 4)
                top = drained['events'][-1]['seq']
                reply, elapsed = client.send_timed('ack', through=top)
                slowest = max(slowest, elapsed)
                self.assertEqual(reply, {'acked': top})
                base += 4
                with open(os.path.join(primary.path, 'holdback.log'),
                          'rb') as journal:
                    first = json.loads(journal.readline())
                if first.get('kind') == 'snapshot':
                    break
            self.assertLess(slowest, 2.0)
            self.assertEqual(client.send('promote'),
                             {'error': 'standby not current'})

            # The standby returns and catches up despite the compaction.
            standby.start()
            deadline = time.monotonic() + 10
            while True:
                status = client.send('handoff_status')
                if status == {'ready': True}:
                    break
                self.assertLess(time.monotonic(), deadline)
                time.sleep(0.05)

            # Leave two serial-numbered pending events at one event time and
            # advance the watermark to it, then switch over.
            watermark = base - 1
            self.assertEqual(
                client.send('offer', producer='east', time=watermark + 1,
                            value='s10', serial=10), {'queued': 1})
            self.assertEqual(
                client.send('offer', producer='east', time=watermark + 1,
                            value='s20', serial=20), {'queued': 2})
            self.assertEqual(
                client.send('watermark', producer='east',
                            time=watermark + 1),
                {'watermark': watermark + 1})
            self.assertEqual(client.send('handoff_status'), {'ready': True})
            self.assertEqual(client.send('promote'), {'active': True})
            self.assertEqual(client.send('promote'), {'active': True})

            # The original connection still accepts writes (now proxied);
            # serial retries return the original receipts.
            self.assertEqual(
                client.send('offer', producer='east', time=watermark + 2,
                            value='late'), {'queued': 3})
            self.assertEqual(
                client.send('offer', producer='east', time=watermark + 1,
                            value='s20', serial=20), {'queued': 2})
            self.assertEqual(
                client.send('offer', producer='east', time=watermark + 1,
                            value='changed', serial=20),
                {'error': 'offer serial conflict'})
            self.assertEqual(
                client.send('offer', producer='east', time=watermark + 1,
                            value='s10', serial=10),
                {'error': 'stale offer serial'})

            # Directly connected to the standby, only the two same-time
            # events publish, in arrival order; the original connection
            # observes the same queue and sequence numbers.
            direct = self.connect(standby.port)
            drained = direct.send('drain')
            self.assertEqual(drained['frontier'], watermark + 1)
            self.assertEqual(
                [(event['seq'], event['time'], event['value'])
                 for event in drained['events']],
                [(top + 1, watermark + 1, 's10'),
                 (top + 2, watermark + 1, 's20')])
            self.assertEqual(client.send('drain'),
                             {'frontier': watermark + 1, 'events': []})
            page = client.send('replay', after=0, limit=128)
            if 'error' in page:
                page = client.send('replay', after=page['first'] - 1,
                                   limit=128)
            self.assertEqual(page['last'], top + 2)
            self.assertEqual([event['seq'] for event in page['events']][-2:],
                             [top + 1, top + 2])
            self.assertEqual(client.send('ack', through=top + 2),
                             {'acked': top + 2})
            direct.close()
            self.clients.remove(direct)

            # Retire the original instance and its state directory, then
            # reopen the standby: it serves independently with the pending
            # order, publish and ack progress, membership and open report.
            primary.stop()
            shutil.rmtree(primary.path)
            standby.stop()
            standby.start()
            direct = self.connect(standby.port)
            self.assertEqual(direct.send('watermark', producer='east',
                                         time=watermark),
                             {'error': 'watermark regressed'})
            self.assertEqual(direct.send('watermark', producer='east',
                                         time=watermark + 2),
                             {'watermark': watermark + 2})
            drained = direct.send('drain')
            self.assertEqual(
                [(event['seq'], event['time'], event['value'])
                 for event in drained['events']],
                [(top + 3, watermark + 2, 'late')])
            self.assertEqual(direct.send('ack', through=0),
                             {'acked': top + 2})
            report = direct.send('read_report', report_id=1,
                                 after=opened['first'] - 1, limit=128)
            self.assertEqual((report['first'], report['last']),
                             (opened['first'], opened['last']))
            self.assertEqual([event['seq'] for event in report['events']],
                             list(range(opened['first'],
                                        opened['last'] + 1)))
            self.assertEqual(direct.send('suspend', producer='east',
                                         generation=2), {'generation': 3})
        finally:
            primary.stop()
            standby.stop()

    def roll(self, client, base, rounds):
        """Publish and acknowledge ``rounds`` four-event batches."""
        top = 0
        for n in range(rounds):
            start = base + n * 4
            for offset in range(4):
                self.assertEqual(
                    client.send('offer', producer='east', time=start + offset,
                                value='v%d' % (start + offset)),
                    {'queued': offset + 1})
            self.assertEqual(
                client.send('watermark', producer='east', time=start + 3),
                {'watermark': start + 3})
            drained = client.send('drain')
            self.assertEqual(len(drained['events']), 4)
            top = drained['events'][-1]['seq']
            self.assertEqual(client.send('ack', through=top), {'acked': top})
        return top


if __name__ == '__main__':
    unittest.main()
