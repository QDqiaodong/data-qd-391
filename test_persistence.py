import json
import os
import shutil
import socket
import tempfile
import unittest
from threading import Thread

from holdback import Holdback, Server


def directory_bytes(path):
    return sum(os.path.getsize(os.path.join(path, name))
               for name in os.listdir(path)
               if os.path.isfile(os.path.join(path, name)))


class HoldbackCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.buffers = []

    def tearDown(self):
        for buffer in self.buffers:
            buffer.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def path(self, name='state'):
        path = os.path.join(self.tmp, name)
        os.makedirs(path, exist_ok=True)
        return path

    def make(self, producers=('east', 'west'), capacity=4, replay=4,
             name='state'):
        buffer = Holdback(producers, capacity=capacity,
                          state_dir=self.path(name),
                          replay_capacity=replay)
        self.buffers.append(buffer)
        return buffer

    def reopen(self, path, producers=('east', 'west'), capacity=4, replay=4):
        buffer = Holdback(producers, capacity=capacity, state_dir=path,
                          replay_capacity=replay)
        self.buffers.append(buffer)
        return buffer

    def budget(self, capacity=4, replay=4):
        return 256 * 1024 + 4096 * (capacity + 2 * replay)

    # ------------------------------------------------------------ validation
    def test_constructor_validation(self):
        with self.assertRaises(ValueError):
            Holdback(['a'], state_dir=self.path('x'))
        with self.assertRaises(ValueError):
            Holdback(['a'], replay_capacity=4)
        with self.assertRaises(ValueError):
            Holdback(['a'], capacity=0, state_dir=self.path('b'),
                     replay_capacity=4)
        with self.assertRaises(ValueError):
            Holdback(['a'], capacity=5, state_dir=self.path('c'),
                     replay_capacity=4)
        with self.assertRaises(ValueError):
            Holdback(['a'], capacity=4, state_dir=self.path('d'),
                     replay_capacity=129)
        with self.assertRaises(ValueError):
            Holdback([], capacity=4, state_dir=self.path('e'),
                     replay_capacity=4)
        with self.assertRaises(ValueError):
            Holdback(['a', 'a'], state_dir=self.path('f'),
                     replay_capacity=4)
        with self.assertRaises(ValueError):
            Holdback([''], state_dir=self.path('g'), replay_capacity=4)
        with self.assertRaises(ValueError):
            Holdback(['é' * 65], state_dir=self.path('h'),
                     replay_capacity=4)
        with self.assertRaises(ValueError):
            Holdback(tuple('p%d' % n for n in range(129)),
                     state_dir=self.path('i'), replay_capacity=128)
        long_name = 'x' * 64
        many = tuple('p%03d' % n for n in range(127)) + (long_name,)
        self.buffers.append(
            Holdback(many, state_dir=self.path('j'), replay_capacity=128))

    def test_memory_mode_unchanged(self):
        buffer = Holdback(('east', 'west'), capacity=4)
        buffer.apply({'op': 'offer', 'producer': 'east', 'time': 1,
                      'value': 'a'})
        buffer.apply({'op': 'watermark', 'producer': 'east', 'time': 2})
        result = buffer.apply({'op': 'drain'})
        self.assertEqual(result, {'frontier': -1, 'events': []})
        self.assertNotIn('seq', buffer.apply({'op': 'watermark',
                                              'producer': 'west',
                                              'time': 2}))
        result = buffer.apply({'op': 'drain'})
        self.assertEqual(result['frontier'], 2)
        self.assertEqual(set(result['events'][0]), {'time', 'producer',
                                                    'value'})

    # ------------------------------------------------------------- acceptance
    def test_acceptance_scenario_with_crash_and_report(self):
        path = self.path('main')
        buffer = self.make(name='main')

        # Fill the online replay window with four published events so that
        # later groups genuinely have to evict acked prefix events.
        for n in range(4):
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': n,
                          'value': 'seed%d' % n})
        for producer in ('east', 'west'):
            buffer.apply({'op': 'watermark', 'producer': producer, 'time': 3})
        seeded = buffer.apply({'op': 'drain'})
        self.assertEqual([event['seq'] for event in seeded['events']],
                         [1, 2, 3, 4])
        buffer.apply({'op': 'ack', 'through': 1})

        # The pending queue initially holds the time-10 and time-14 events;
        # the three-event time-12 group is assembled around the membership
        # dance below, while the active watermark eventually allows through 14.
        for producer, time, value in (
                ('east', 10, 'a'), ('east', 12, 'b'),
                ('west', 14, 'd')):
            buffer.apply({'op': 'offer', 'producer': producer,
                          'time': time, 'value': value})
        # east's watermark stops at 11 so further time-12 events remain
        # enqueueable; east is then suspended for the membership dance.
        buffer.apply({'op': 'watermark', 'producer': 'east', 'time': 11})
        buffer.apply({'op': 'watermark', 'producer': 'west', 'time': 11})
        self.assertEqual(
            buffer.apply({'op': 'suspend', 'producer': 'east',
                          'generation': 0}), {'generation': 1})

        # The investigation report freezes the currently replayable content;
        # opening it must not change drain eligibility.
        opened = buffer.apply({'op': 'open_report'})
        self.assertEqual(opened, {'report_id': 1, 'first': 1, 'last': 4})

        # Replay full with only the earliest acked: only time 10 fits (one
        # eviction frees one slot), the time-12 group waits and the frontier
        # closes at 11, one before the blocked group's time.
        first = buffer.apply({'op': 'drain'})
        self.assertEqual(first['frontier'], 11)
        self.assertEqual([(event['seq'], event['time'])
                          for event in first['events']], [(5, 10)])
        live = buffer.apply({'op': 'replay', 'after': 0, 'limit': 128})
        self.assertEqual((live['first'], live['last']), (2, 5))

        # west demonstrates that resume is bounded by the closed frontier:
        # resuming below 11 is rejected, resuming at 11 works.
        self.assertEqual(
            buffer.apply({'op': 'suspend', 'producer': 'west',
                          'generation': 1}), {'generation': 2})
        with self.assertRaises(ValueError):
            buffer.apply({'op': 'resume', 'producer': 'west',
                          'generation': 2, 'time': 10})
        self.assertEqual(
            buffer.apply({'op': 'resume', 'producer': 'west',
                          'generation': 2, 'time': 11}),
            {'generation': 3})
        # east resumes at the closed frontier, then two more time-12 events
        # join the one already queued to form a three-event same-time group.
        self.assertEqual(
            buffer.apply({'op': 'resume', 'producer': 'east',
                          'generation': 3, 'time': 11}),
            {'generation': 4})
        buffer.apply({'op': 'offer', 'producer': 'west', 'time': 12,
                      'value': 'c'})
        buffer.apply({'op': 'offer', 'producer': 'east', 'time': 12,
                      'value': 'e'})
        # The active watermark permits the 12 group but the time-14 event
        # must wait for a later drain cycle.
        buffer.apply({'op': 'watermark', 'producer': 'east', 'time': 12})
        buffer.apply({'op': 'watermark', 'producer': 'west', 'time': 12})

        # More old events are acked (including the just-published time 10),
        # freeing exactly the three slots the time-12 group needs.
        buffer.apply({'op': 'ack', 'through': 5})
        lost = buffer.apply({'op': 'drain'})
        self.assertEqual([event['time'] for event in lost['events']],
                         [12, 12, 12])
        self.assertEqual([event['seq'] for event in lost['events']],
                         [6, 7, 8])
        self.assertEqual(lost['frontier'], 13)
        buffer.close()

        reopened = self.reopen(path)
        # The lost publish is re-readable in original sequence/arrival order.
        # Restart rebuilds the bounded replay window, which now holds 5..8.
        page = reopened.apply({'op': 'replay', 'after': 5, 'limit': 128})
        self.assertEqual(page['first'], 5)
        self.assertEqual(page['last'], 8)
        self.assertEqual([(event['seq'], event['time'], event['producer'])
                          for event in page['events']],
                         [(6, 12, 'east'), (7, 12, 'east'),
                          (8, 12, 'west')])
        # Re-acknowledging an earlier, smaller legal prefix returns progress.
        self.assertEqual(reopened.apply({'op': 'ack', 'through': 1}),
                         {'acked': 5})
        reopened.apply({'op': 'ack', 'through': 8})
        for producer in ('east', 'west'):
            reopened.apply({'op': 'watermark', 'producer': producer,
                            'time': 14})

        # The previously pending time-14 event can now be published.
        again = reopened.apply({'op': 'drain'})
        self.assertEqual(again['frontier'], 14)
        self.assertEqual([(event['seq'], event['time'])
                          for event in again['events']], [(9, 14)])

        # The always-open report still pages through its original four
        # events, while the live replay window has lost the old sequences.
        report_page = reopened.apply({
            'op': 'read_report', 'report_id': 1,
            'after': 0, 'limit': 2})
        self.assertEqual(report_page['first'], 1)
        self.assertEqual(report_page['last'], 4)
        self.assertEqual([event['seq'] for event in report_page['events']],
                         [1, 2])
        report_page = reopened.apply({
            'op': 'read_report', 'report_id': 1,
            'after': 2, 'limit': 128})
        self.assertEqual([event['seq'] for event in report_page['events']],
                         [3, 4])
        # Publishing time 14 needs one more slot, so the still-acked earliest
        # sequence is evicted; the retained window no longer covers the start.
        self.assertEqual(
            reopened.apply({'op': 'replay', 'after': 0, 'limit': 128}),
            {'first': 6, 'last': 9, 'error': 'replay gap'})

        # Keep rolling publishes and acks; the report stays readable and the
        # directory stays within the budget the whole time.
        for round_no in range(6):
            base = 20 + round_no * 4
            # Acknowledge everything published so far, otherwise the full
            # replay window cannot make room for the four-event same-time
            # group offered below.
            reopened.apply({'op': 'ack', 'through': reopened.next_seq - 1})
            for offset in range(4):
                reopened.apply({'op': 'offer', 'producer': 'east',
                                'time': base + offset,
                                'value': 'v%d' % (round_no * 4 + offset)})
            for producer in ('east', 'west'):
                reopened.apply({'op': 'watermark', 'producer': producer,
                                'time': base + 3})
            drained = reopened.apply({'op': 'drain'})
            self.assertEqual(len(drained['events']), 4)
            top = drained['events'][-1]['seq']
            reopened.apply({'op': 'ack', 'through': top})
            read = reopened.apply({
                'op': 'read_report', 'report_id': 1,
                'after': 0, 'limit': 128})
            self.assertEqual([event['seq'] for event in read['events']],
                             [1, 2, 3, 4])
            self.assertLessEqual(directory_bytes(path), self.budget())

        self.assertEqual(
            reopened.apply({'op': 'close_report', 'report_id': 1}),
            {'closed': 1})
        with self.assertRaises(ValueError):
            reopened.apply({'op': 'read_report', 'report_id': 1,
                            'after': 0, 'limit': 10})
        with self.assertRaises(ValueError):
            reopened.apply({'op': 'close_report', 'report_id': 1})
        self.assertLessEqual(directory_bytes(path), self.budget())

    # -------------------------------------------------------------- replay
    def test_replay_paging_gap_and_validation(self):
        buffer = self.make()
        for n in range(4):
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': n,
                          'value': str(n)})
        buffer.apply({'op': 'watermark', 'producer': 'east', 'time': 3})
        buffer.apply({'op': 'watermark', 'producer': 'west', 'time': 3})
        buffer.apply({'op': 'drain'})
        self.assertEqual(
            buffer.apply({'op': 'replay', 'after': 0, 'limit': 2}),
            {'first': 1, 'last': 4,
             'events': [{'seq': 1, 'time': 0, 'producer': 'east',
                         'value': '0'},
                        {'seq': 2, 'time': 1, 'producer': 'east',
                         'value': '1'}]})
        self.assertEqual(
            buffer.apply({'op': 'replay', 'after': 3, 'limit': 2})['events'],
            [{'seq': 4, 'time': 3, 'producer': 'east', 'value': '3'}])
        buffer.apply({'op': 'ack', 'through': 2})
        # Two drains: the second batch needs evictions that only the first
        # batch's acks make possible.
        for n in range(4, 6):
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': n,
                          'value': str(n)})
        buffer.apply({'op': 'watermark', 'producer': 'east', 'time': 5})
        buffer.apply({'op': 'watermark', 'producer': 'west', 'time': 5})
        buffer.apply({'op': 'drain'})
        buffer.apply({'op': 'ack', 'through': 4})
        for n in range(6, 8):
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': n,
                          'value': str(n)})
        buffer.apply({'op': 'watermark', 'producer': 'east', 'time': 7})
        buffer.apply({'op': 'watermark', 'producer': 'west', 'time': 7})
        buffer.apply({'op': 'drain'})
        window = buffer.apply({'op': 'replay', 'after': 2, 'limit': 128})
        self.assertEqual(window['first'], 5)
        self.assertEqual(window['last'], 8)
        self.assertEqual(
            buffer.apply({'op': 'replay', 'after': 1, 'limit': 10}),
            {'first': 5, 'last': 8, 'error': 'replay gap'})
        for bad in ({'after': -1, 'limit': 10},
                    {'after': 0, 'limit': 0},
                    {'after': 0, 'limit': 129},
                    {'after': 9, 'limit': 10},
                    {'after': '1', 'limit': 10}):
            with self.assertRaises(ValueError):
                buffer.apply({'op': 'replay', **bad})

    def test_ack_validation_and_idempotence(self):
        buffer = self.make()
        self.assertEqual(buffer.apply({'op': 'ack', 'through': 0}),
                         {'acked': 0})
        for bad in (-1, 1, '1', True):
            with self.assertRaises(ValueError):
                buffer.apply({'op': 'ack', 'through': bad})
        buffer.apply({'op': 'offer', 'producer': 'east', 'time': 1,
                      'value': 'x'})
        buffer.apply({'op': 'watermark', 'producer': 'east', 'time': 1})
        buffer.apply({'op': 'watermark', 'producer': 'west', 'time': 1})
        buffer.apply({'op': 'drain'})
        self.assertEqual(buffer.apply({'op': 'ack', 'through': 1}),
                         {'acked': 1})
        self.assertEqual(buffer.apply({'op': 'ack', 'through': 1}),
                         {'acked': 1})
        with self.assertRaises(ValueError):
            buffer.apply({'op': 'ack', 'through': 2})

    def test_eviction_needs_acked_events(self):
        buffer = self.make()
        for n in range(4):
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': n,
                          'value': str(n)})
        buffer.apply({'op': 'watermark', 'producer': 'east', 'time': 3})
        buffer.apply({'op': 'watermark', 'producer': 'west', 'time': 3})
        buffer.apply({'op': 'drain'})
        # Nothing acked: a two-event group cannot evict and is blocked.
        buffer.apply({'op': 'offer', 'producer': 'east', 'time': 5,
                      'value': 'e'})
        buffer.apply({'op': 'offer', 'producer': 'west', 'time': 5,
                      'value': 'w'})
        buffer.apply({'op': 'watermark', 'producer': 'east', 'time': 6})
        buffer.apply({'op': 'watermark', 'producer': 'west', 'time': 6})
        blocked = buffer.apply({'op': 'drain'})
        self.assertEqual(blocked['events'], [])
        self.assertEqual(blocked['frontier'], 4)
        buffer.apply({'op': 'ack', 'through': 2})
        released = buffer.apply({'op': 'drain'})
        self.assertEqual([event['seq'] for event in released['events']],
                         [5, 6])
        self.assertEqual(released['frontier'], 6)

    def test_eviction_removes_only_necessary_earliest_acked(self):
        buffer = self.make()
        for n in range(4):
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': n,
                          'value': str(n)})
        buffer.apply({'op': 'watermark', 'producer': 'east', 'time': 3})
        buffer.apply({'op': 'watermark', 'producer': 'west', 'time': 3})
        buffer.apply({'op': 'drain'})
        # Ack seq 1 and 2, leaving 3,4 unacked. A one-event group needs one
        # slot: only the single earliest acked event is evicted.
        buffer.apply({'op': 'ack', 'through': 2})
        buffer.apply({'op': 'offer', 'producer': 'east', 'time': 4,
                      'value': 'next'})
        buffer.apply({'op': 'watermark', 'producer': 'east', 'time': 4})
        buffer.apply({'op': 'watermark', 'producer': 'west', 'time': 4})
        result = buffer.apply({'op': 'drain'})
        self.assertEqual([event['seq'] for event in result['events']], [5])
        self.assertEqual(sorted(buffer.replay), [2, 3, 4, 5])

    def test_all_suspended_keeps_frontier_and_restores(self):
        path = self.path('suspended')
        buffer = self.make(name='suspended')
        buffer.apply({'op': 'watermark', 'producer': 'east', 'time': 5})
        buffer.apply({'op': 'suspend', 'producer': 'east', 'generation': 0})
        buffer.apply({'op': 'suspend', 'producer': 'west', 'generation': 1})
        self.assertEqual(buffer.apply({'op': 'drain'}),
                         {'frontier': -1, 'events': []})
        buffer.close()
        reopened = self.reopen(path)
        self.assertEqual(reopened.frontier, -1)
        self.assertEqual(reopened.suspended, {'east', 'west'})
        self.assertEqual(reopened.generation, 2)

    # ------------------------------------------------------------- reports
    def test_report_lifecycle(self):
        buffer = self.make()
        for n in range(3):
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': n,
                          'value': str(n)})
        buffer.apply({'op': 'watermark', 'producer': 'east', 'time': 2})
        buffer.apply({'op': 'watermark', 'producer': 'west', 'time': 2})
        buffer.apply({'op': 'drain'})
        opened = buffer.apply({'op': 'open_report'})
        self.assertEqual(opened, {'report_id': 1, 'first': 1, 'last': 3})
        with self.assertRaises(ValueError):
            buffer.apply({'op': 'open_report'})
        with self.assertRaises(ValueError):
            buffer.apply({'op': 'read_report', 'report_id': 9,
                          'after': 0, 'limit': 10})
        frozen = buffer.apply({'op': 'read_report', 'report_id': 1,
                               'after': 0, 'limit': 128})
        self.assertEqual(len(frozen['events']), 3)
        # Evict everything from the live window; the frozen report survives.
        buffer.apply({'op': 'ack', 'through': 3})
        for n in range(3, 7):
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': n,
                          'value': str(n)})
        buffer.apply({'op': 'watermark', 'producer': 'east', 'time': 6})
        buffer.apply({'op': 'watermark', 'producer': 'west', 'time': 6})
        buffer.apply({'op': 'drain'})
        live = buffer.apply({'op': 'replay', 'after': 0, 'limit': 128})
        self.assertEqual(live['first'], 4)
        self.assertEqual(
            [event['seq'] for event in
             buffer.apply({'op': 'read_report', 'report_id': 1,
                           'after': 0, 'limit': 128})['events']],
            [1, 2, 3])
        gap = buffer.apply({'op': 'read_report', 'report_id': 1,
                            'after': 0, 'limit': 10})
        # No gap: the report itself still retains seq 1..3.
        self.assertNotIn('error', gap)
        self.assertEqual(buffer.apply({'op': 'close_report',
                                       'report_id': 1}), {'closed': 1})
        with self.assertRaises(ValueError):
            buffer.apply({'op': 'read_report', 'report_id': 1,
                          'after': 0, 'limit': 10})
        # A new report can be opened after the previous one is closed.
        second = buffer.apply({'op': 'open_report'})
        self.assertEqual(second['report_id'], 2)

    def test_report_gap_rule(self):
        buffer = self.make()
        buffer.apply({'op': 'offer', 'producer': 'east', 'time': 0,
                      'value': 'a'})
        buffer.apply({'op': 'watermark', 'producer': 'east', 'time': 0})
        buffer.apply({'op': 'watermark', 'producer': 'west', 'time': 0})
        buffer.apply({'op': 'drain'})
        buffer.apply({'op': 'open_report'})
        self.assertEqual(
            buffer.apply({'op': 'read_report', 'report_id': 1,
                          'after': 0, 'limit': 10})['events'][0]['seq'], 1)
        self.assertEqual(
            buffer.apply({'op': 'read_report', 'report_id': 1,
                          'after': 1, 'limit': 10})['events'], [])

    # ------------------------------------------------------------ restart
    def test_restart_restores_everything(self):
        path = self.path('restart')
        buffer = self.make(name='restart')
        buffer.apply({'op': 'watermark', 'producer': 'east', 'time': 5})
        buffer.apply({'op': 'suspend', 'producer': 'west',
                      'generation': 0})
        buffer.apply({'op': 'offer', 'producer': 'east', 'time': 6,
                      'value': 'first'})
        buffer.apply({'op': 'offer', 'producer': 'east', 'time': 6,
                      'value': 'second'})
        buffer.apply({'op': 'offer', 'producer': 'east', 'time': 8,
                      'value': 'third'})
        buffer.apply({'op': 'open_report'})
        buffer.apply({'op': 'drain'})
        buffer.close()

        reopened = self.reopen(path)
        self.assertEqual(reopened.watermarks, {'east': 5, 'west': -1})
        self.assertEqual(reopened.suspended, {'west'})
        self.assertEqual(reopened.generation, 1)
        self.assertEqual(reopened.frontier, 5)
        self.assertEqual(
            [(item[0], item[2], item[3]) for item in reopened.queue],
            [(6, 'east', 'first'), (6, 'east', 'second'),
             (8, 'east', 'third')])
        self.assertEqual(reopened.replay, {})
        self.assertEqual(reopened.acked_through, 0)
        self.assertIn(1, reopened.reports)
        self.assertFalse(reopened.reports[1]['closed'])
        # Arrival order keeps tie ordering after restart.
        self.assertEqual(
            reopened.apply({'op': 'resume', 'producer': 'west',
                            'generation': 1, 'time': 5}),
            {'generation': 2})
        reopened.apply({'op': 'watermark', 'producer': 'east', 'time': 8})
        reopened.apply({'op': 'watermark', 'producer': 'west', 'time': 8})
        drained = reopened.apply({'op': 'drain'})
        self.assertEqual([event['value'] for event in drained['events']],
                         ['first', 'second', 'third'])
        self.assertEqual(
            [(event['seq'], event['time']) for event in drained['events']],
            [(1, 6), (2, 6), (3, 8)])

    def test_restart_configuration_mismatch(self):
        path = self.path('cfg')
        buffer = self.make(name='cfg')
        buffer.apply({'op': 'watermark', 'producer': 'east', 'time': 1})
        buffer.storage.compact()
        buffer.close()
        with self.assertRaises(ValueError):
            Holdback(('east', 'north'), capacity=4, state_dir=path,
                     replay_capacity=4).close()
        with self.assertRaises(ValueError):
            Holdback(('east', 'west'), capacity=3, state_dir=path,
                     replay_capacity=4).close()
        with self.assertRaises(ValueError):
            Holdback(('east', 'west'), capacity=4, state_dir=path,
                     replay_capacity=8).close()

    def test_torn_tail_is_ignored(self):
        path = self.path('torn')
        buffer = self.make(name='torn')
        buffer.apply({'op': 'watermark', 'producer': 'east', 'time': 7})
        buffer.close()
        log = os.path.join(path, 'holdback.log')
        with open(log, 'ab') as handle:
            handle.write(b'{"kind":"watermark","producer":"east","time":')
        reopened = self.reopen(path)
        self.assertEqual(reopened.watermarks['east'], 7)

    def test_budget_holds_under_compaction(self):
        path = self.path('budget')
        buffer = self.make(name='budget')
        for n in range(120):
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': n,
                          'value': 'x' * 128})
            for producer in ('east', 'west'):
                buffer.apply({'op': 'watermark', 'producer': producer,
                              'time': n})
            drained = buffer.apply({'op': 'drain'})
            if drained['events']:
                buffer.apply({'op': 'ack',
                              'through': drained['events'][-1]['seq']})
            self.assertLessEqual(directory_bytes(path), self.budget())
        self.assertLessEqual(directory_bytes(path), self.budget())

    def test_long_journal_compacts_and_restores_bounded_window(self):
        path = self.path('long')
        buffer = self.make(name='long')
        compactions = 0
        original = buffer.storage.compact

        def counted():
            nonlocal compactions
            compactions += 1
            return original()

        buffer.storage.compact = counted
        for n in range(300):
            buffer.apply({'op': 'offer', 'producer': 'east', 'time': n,
                          'value': 'v%03d' % n})
            for producer in ('east', 'west'):
                buffer.apply({'op': 'watermark', 'producer': producer,
                              'time': n})
            drained = buffer.apply({'op': 'drain'})
            buffer.apply({'op': 'ack',
                          'through': drained['events'][-1]['seq']})
            self.assertLessEqual(directory_bytes(path), self.budget())
        self.assertGreater(compactions, 0)
        buffer.close()

        reopened = self.reopen(path)
        window = reopened.apply({'op': 'replay', 'after': 296,
                                 'limit': 128})
        self.assertEqual((window['first'], window['last']), (297, 300))
        self.assertEqual([event['seq'] for event in window['events']],
                         [297, 298, 299, 300])
        self.assertEqual(reopened.frontier, 299)
        self.assertEqual(reopened.acked_through, 300)
        self.assertEqual(reopened.queue, [])
        # The journal must remain a single regular log plus no temp files.
        self.assertEqual(sorted(os.listdir(path)), ['holdback.log'])
        self.assertLessEqual(directory_bytes(path), self.budget())

    # ----------------------------------------------------------------- TCP
    def test_persistent_protocol_over_tcp(self):
        path = self.path('tcp')
        buffer = self.make(name='tcp')
        with Server(0, buffer) as server:
            thread = Thread(target=server.serve_forever,
                            kwargs={'poll_interval': .02})
            thread.start()
            try:
                with socket.create_connection(server.server_address,
                                              timeout=3) as conn, \
                        conn.makefile('rwb') as io:
                    def send(op, **payload):
                        io.write(json.dumps({'op': op, **payload})
                                 .encode() + b'\n')
                        io.flush()
                        return json.loads(io.readline())

                    self.assertEqual(
                        send('offer', producer='east', time=1, value='z'),
                        {'queued': 1})
                    self.assertEqual(
                        send('watermark', producer='east', time=2),
                        {'watermark': 2})
                    self.assertEqual(
                        send('watermark', producer='west', time=2),
                        {'watermark': 2})
                    drained = send('drain')
                    self.assertEqual(drained['events'][0]['seq'], 1)
                    self.assertEqual(send('ack', through=1), {'acked': 1})
                    self.assertEqual(
                        send('replay', after=0, limit=10)['last'], 1)
                    report = send('open_report')
                    self.assertEqual(report['report_id'], 1)
                    self.assertEqual(
                        send('read_report', report_id=1, after=0,
                             limit=10)['events'][0]['seq'], 1)
                    self.assertEqual(send('close_report', report_id=1),
                                     {'closed': 1})
            finally:
                server.shutdown()
                thread.join()


if __name__ == '__main__':
    unittest.main()
