import unittest

from demo import connected, scenario


class HoldbackTests(unittest.TestCase):
    def test_repair_and_resume_on_existing_session(self):
        with connected() as send:
            scenario(send)

    def test_queue_full_rejects_without_losing_old_events(self):
        with connected() as send:
            for n in range(4):
                self.assertEqual(send('offer', producer='east', time=n, value=str(n)), {'queued': n + 1})
            self.assertEqual(send('offer', producer='east', time=5, value='excess'), {'error': 'holdback queue full'})
            for producer in ('east', 'west'):
                send('watermark', producer=producer, time=4)
            self.assertEqual([event['value'] for event in send('drain')['events']], ['0', '1', '2', '3'])
            self.assertEqual(send('offer', producer='east', time=5, value='retry'), {'queued': 1})

    def test_stale_update_leaves_producer_active(self):
        with connected() as send:
            send('watermark', producer='east', time=40)
            self.assertIn('error', send('suspend', producer='west', generation=1))
            self.assertEqual(send('drain')['frontier'], -1)
            self.assertEqual(send('watermark', producer='west', time=2), {'watermark': 2})
            self.assertIn('error', send('watermark', producer='west', time=1))
            self.assertEqual(send('drain')['frontier'], 2)
