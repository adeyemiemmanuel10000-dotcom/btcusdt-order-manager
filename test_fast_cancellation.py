"""Broker-free tests for paced pending cancellation, including late fills."""
import os
import time
import unittest
from threading import Event, Lock
from unittest.mock import patch
import basket_cleanup as cleanup
import fast_submission as fast

INSTRUMENT = 'EURUSD'

class Broker:
    def __init__(self, count=30, positions=0, latency=.03):
        self.lock = Lock()
        self.pending = {str(i+1) for i in range(count)}
        self.positions = {str(100+i) for i in range(positions)}
        self.starts = []
        self.inflight = self.max_inflight = 0
        self.latency = latency
        self.on_cancel = None
        self.fail_ticket = None
        self.other = False
        self.fail_snapshot = False
        self.leave_ack_pending = False

    def snapshot(self):
        time.sleep(.007)
        with self.lock:
            if self.fail_snapshot:
                raise RuntimeError('unavailable')
            return {'orders': [{'order_id':t, 'instrument':'XAUUSD' if self.other else INSTRUMENT}
                               for t in sorted(self.pending, key=int)],
                    'positions': [{'position_id':t, 'instrument':INSTRUMENT}
                                  for t in sorted(self.positions)],
                    'account_state': {'equity':'1000'}}

    def write(self, method, path, gate=lambda:None):
        assert method == 'DELETE'
        gate()
        kind, ticket = path.split('/')[-2:]
        with self.lock:
            self.starts.append((time.monotonic(),kind,ticket))
            self.inflight += 1
            self.max_inflight = max(self.max_inflight, self.inflight)
            if kind=='orders' and self.on_cancel:
                self.on_cancel(ticket, self)
        time.sleep(self.latency)
        with self.lock:
            self.inflight -= 1
            if ticket == self.fail_ticket:
                return {'state':'UNKNOWN_RECONCILE'}
            if not self.leave_ack_pending:
                (self.pending if kind=='orders' else self.positions).discard(ticket)
        return {'state':'ACK_ONLY'}

    def run(self, stop=None, interval=.022, rounds=60, callback=lambda **kw:None):
        return cleanup.settle_fast(self.snapshot, self.write, self.write,
                                   '/root', INSTRUMENT, stop or Event(), lambda s:None,
                                   update=callback, sleep=lambda _:time.sleep(.012),
                                   interval=interval, rounds=rounds)

class CancellationTests(unittest.TestCase):
    def test_30_pending_paced_and_verified_no_duplicates(self):
        b = Broker()
        metrics={}
        final = b.run(callback=metrics.update)
        self.assertEqual(final['orders'],[])
        self.assertEqual(len(b.starts),30)
        self.assertEqual(len({t for _,_,t in b.starts}),30)
        self.assertLessEqual(b.max_inflight,fast.MAX_IN_FLIGHT)
        timestamps=[s[0] for s in b.starts]
        self.assertTrue(all(y-x>=.020 for x,y in zip(timestamps,timestamps[1:])))
        self.assertEqual(metrics['cancellation_acknowledged'],30)
        self.assertGreaterEqual(metrics['cancellation_verified_seconds'],metrics['cancellation_seconds'])
        self.assertLess(metrics['cancellation_seconds'],1.2)

    def test_cancel_only_leaves_existing_positions(self):
        b=Broker(count=5,positions=2)
        final=b.run()
        self.assertEqual(len(final['positions']),2)
        self.assertEqual(final['orders'],[])
        self.assertTrue(all(kind=='orders' for _,kind,_ in b.starts))

    def test_basket_exit_position_first_and_late_position(self):
        b=Broker(count=6,positions=1)
        stop=Event();stop.set()
        def late_fill(ticket, broker):
            if ticket=='1':
                broker.positions.add('200')
                broker.pending.discard('2')
        b.on_cancel=late_fill
        final=b.run(stop=stop, interval=.16)
        kinds=[(k,t) for _,k,t in b.starts]
        self.assertEqual(kinds[0],('positions','100'))
        self.assertIn(('positions','200'),kinds)
        self.assertLess(kinds.index(('positions','200')), kinds.index(('orders','3')))
        self.assertNotIn(('orders','2'),kinds)
        self.assertFalse(final['orders'] or final['positions'])

    def test_ambiguous_cancel_not_retried(self):
        b=Broker(count=30,latency=.01);b.fail_ticket='1'
        with self.assertRaisesRegex(ValueError,'uncertain'):
            b.run(interval=.08)
        tickets=[t for _,_,t in b.starts]
        self.assertEqual(tickets.count('1'),1)
        self.assertLess(len(tickets),30)

    def test_unrelated_or_unavailable_monitor_halts(self):
        for attr in ('other','fail_snapshot'):
            with self.subTest(attr=attr):
                b=Broker(count=30)
                b.on_cancel=lambda ticket,broker:setattr(broker,attr,True)
                with self.assertRaises(ValueError):
                    b.run(interval=.12)
                self.assertLess(len(b.starts),30)

    def test_ack_not_confirmation_and_no_retry(self):
        b=Broker(count=2);b.leave_ack_pending=True
        with self.assertRaisesRegex(ValueError,'Unresolved'):
            b.run(rounds=5)
        self.assertEqual(len(b.starts),2)

    def test_mode_independently_configurable(self):
        with patch.dict(os.environ,{},clear=True):
            self.assertTrue(cleanup.fast_enabled('demo'))
            self.assertFalse(cleanup.fast_enabled('live'))
            os.environ['TOM_LIVE_CANCELLATION_MODE']='fast'
            self.assertTrue(cleanup.fast_enabled('live'))
            os.environ['TOM_DEMO_CANCELLATION_MODE']='legacy'
            self.assertFalse(cleanup.fast_enabled('demo'))

if __name__=='__main__':unittest.main()
