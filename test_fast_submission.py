"""Broker-free tests for dispatch pacing, guards, schedule and fallback."""
import os
import time
import unittest
from threading import Event, Lock
from unittest.mock import patch, Mock
import fast_submission as fast
from order_schedule import ScheduleAborted

ACK={'state':'ACK_ONLY'}
class FastSubmissionTest(unittest.TestCase):
    def run_batch(self, count=30, send_hook=None, monitor_hook=None, timing=None,
                  interval=fast.INTERVAL, latency=.10, stop=None, cancel=None):
        stop=stop if stop is not None else Event()
        cancel=cancel if cancel is not None else Event()
        sends=[]; records=[]; reasons=[]; reads=[]; flight=0; peak=0; lock=Lock()
        rows=[{'side':'buy' if i%2==0 else 'sell','index':i} for i in range(count)]
        def snapshot():
            reads.append(time.monotonic())
            if monitor_hook: monitor_hook(len(reads))
            return {}
        def send(row,gate,scheduled):
            nonlocal flight,peak
            gate()
            if scheduled: scheduled.before_submit(stop,cancel)
            with lock:
                sends.append((row['index'],time.monotonic()))
                flight+=1;peak=max(peak,flight)
            try:
                time.sleep(latency)
                return send_hook(row) if send_hook else ACK
            finally:
                with lock: flight-=1
        fast.dispatch(rows, snapshot=snapshot,validate=lambda *_:None, send=send,
                      record=lambda rows,t:records.append((rows,t)),update=lambda **kw:reasons.append(kw),
                      stop=stop,cancel=cancel,timing=timing,interval=interval)
        return sends,records,reasons,reads,peak

    def test_thirty_orders_at_real_pacing(self):
        sends,records,reasons,reads,peak=self.run_batch(latency=.13)
        self.assertEqual(len(sends),30)
        self.assertEqual(len(records[-1][0]),30)
        self.assertEqual({i for i,t in sends},set(range(30)))
        times=sorted(t for _,t in sends)
        self.assertTrue(all(b-a>=.265 for a,b in zip(times,times[1:])))
        self.assertTrue(all(times[i+4]-times[i]>=1.0 for i in range(len(times)-4)))
        elapsed=records[-1][1]
        print('MOCK 30 ORDER SUBMISSION SECONDS:',elapsed,flush=True)
        self.assertGreaterEqual(elapsed,7.9)
        self.assertLess(elapsed,9.5)
        self.assertLessEqual(peak,2)
        self.assertGreater(len(reads),2)

    def test_bounded_parallel_slow_responses(self):
        sends,records,_,_,peak=self.run_batch(count=8,interval=.03,latency=.07)
        self.assertEqual(len(sends),8)
        self.assertEqual(peak,2)
        self.assertEqual(len(records[-1][0]),8)

    def test_rate_limit_stops_new_submissions_no_retry(self):
        sends,records,reasons,_,peak=self.run_batch(count=30,interval=.03,latency=.05,
            send_hook=lambda row: {'state':'HTTP_ERROR_RECONCILE','http':429} if row['index']==1 else ACK)
        self.assertLessEqual(len(sends),3)
        self.assertEqual(len({i for i,t in sends}),len(sends))
        self.assertTrue(any(r.get('http')==429 for r in records[-1][0]))
        self.assertTrue(any('paused' in str(r) for r in reasons))

    def test_rejection_continues_but_unknown_stops(self):
        sends,records,_,_,_=self.run_batch(count=5,interval=.01,latency=.02,
            send_hook=lambda row: {'state':'HTTP_ERROR_RECONCILE','http':400} if row['index']==0 else ACK)
        self.assertEqual(len(sends),5)
        sends,records,_,_,_=self.run_batch(count=30,interval=.01,latency=.03,
            send_hook=lambda row: {'state':'UNKNOWN_RECONCILE'} if row['index']==0 else ACK)
        self.assertEqual(len(sends),1)

    def test_basket_stop_and_cancel_block_new_pending_writes(self):
        for control in ('stop','cancel'):
            stop,cancel=Event(),Event()
            signal=stop if control=='stop' else cancel
            sends,_,_,_,_=self.run_batch(count=30,interval=.03,latency=.11,
                monitor_hook=lambda n: signal.set() if n==3 else None, stop=stop,cancel=cancel)
            self.assertLessEqual(len(sends),2)

    def test_monitor_error_halts_placement(self):
        def monitor(n):
            if n==3: raise RuntimeError('snapshot unavailable')
        sends,_,reasons,_,_=self.run_batch(count=30,interval=.03,latency=.11,monitor_hook=monitor)
        self.assertLessEqual(len(sends),2)
        self.assertTrue(any('monitoring unavailable' in str(r) for r in reasons))

    def test_schedule_first_request_claim_only_once(self):
        timing=Mock(dispatched=False,started_monotonic=0)
        def claim(*_):
            timing.dispatched=True
            timing.started_monotonic=time.monotonic()
        timing.before_submit.side_effect=claim
        sends,_,_,_,_=self.run_batch(count=6,interval=.01,latency=.01,timing=timing)
        self.assertEqual(len(sends),6); timing.before_submit.assert_called_once()
        timing=Mock(dispatched=False)
        timing.before_submit.side_effect=ScheduleAborted
        with self.assertRaises(ScheduleAborted):
            self.run_batch(count=30,interval=.01,latency=.01,timing=timing)
        timing.before_submit.assert_called_once()

    def test_fallback_and_staged_default(self):
        with patch.dict(os.environ,{},clear=True):
            self.assertTrue(fast.enabled('demo')); self.assertFalse(fast.enabled('live'))
            os.environ['TOM_SUBMISSION_MODE']='legacy'
            self.assertFalse(fast.enabled('demo')); self.assertFalse(fast.enabled('live'))
            os.environ['TOM_LIVE_SUBMISSION_MODE']='fast'
            self.assertFalse(fast.enabled('demo')); self.assertTrue(fast.enabled('live'))

if __name__=='__main__': unittest.main()
