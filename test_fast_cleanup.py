"""Broker-free tests for cancellation rate and position-first sequencing."""
import os
import time
import unittest
from threading import Event, Lock
from unittest.mock import patch, Mock
from pathlib import Path
from tempfile import TemporaryDirectory
import fast_cleanup
from fast_submission import SubmissionAborted

ACK={'state':'ACK_ONLY'}
class Broker:
    def __init__(self,n=30,positions=(),late_fill=False,late_stop=None,fail=None):
        self.lock=Lock()
        self.pending={str(i) for i in range(1,n+1)}
        self.positions=set(positions)
        self.writes=[]
        self.starts=[]
        self.active=0;self.peak=0;self.late_fill=late_fill;self.late_stop=late_stop;self.fail=fail
    def snapshot(self):
        with self.lock:
            return {'orders':[{'instrument':'EURUSD','order_id':x} for x in sorted(self.pending,key=int)],
                    'positions':[{'instrument':'EURUSD','position_id':x} for x in sorted(self.positions)],
                    'account_state':{'equity':'1000'}}
    def cancel(self,path,gate):
        gate()
        ticket=path.rsplit('/',1)[1]
        with self.lock:
            self.starts.append(time.monotonic())
            self.writes.append(('order',ticket))
            self.active+=1;self.peak=max(self.peak,self.active)
            if self.late_fill:
                self.positions.add('9001');self.late_fill=False
                if self.late_stop: self.late_stop.set()
            failed=self.fail==ticket
            if not failed: self.pending.discard(ticket)
        time.sleep(.10)
        with self.lock: self.active-=1
        return {'state':'HTTP_ERROR_RECONCILE','http':429} if failed else ACK
    def write(self,method,path):
        assert method=='DELETE' and '/positions/' in path
        ticket=path.rsplit('/',1)[1]
        with self.lock:
            self.writes.append(('position',ticket));self.positions.discard(ticket)
        return ACK

class FastCleanupTest(unittest.TestCase):
    def settle(self,b,stop,*,interval=fast_cleanup.INTERVAL):
        metrics=[]
        s=fast_cleanup.settle_fast(b.snapshot,b.write,b.cancel,'/root','EURUSD',stop,
              lambda _:None,update=lambda **kw:metrics.append(kw),interval=interval,sleep=lambda _:None)
        return s,metrics

    def test_thirty_cancels_real_time_no_duplicates(self):
        b=Broker();s,metrics=self.settle(b,Event())
        self.assertEqual(len(b.writes),30)
        self.assertEqual(len(set(b.writes)),30)
        self.assertEqual(s['orders'],[])
        self.assertLessEqual(b.peak,2)
        starts=sorted(b.starts)
        self.assertTrue(all(starts[i+4]-starts[i]>=1.0 for i in range(26)))
        elapsed=metrics[-1]['cancellation_seconds']
        print('MOCK 30 CANCELLATIONS SECONDS:',elapsed,flush=True)
        self.assertGreaterEqual(elapsed,7.9);self.assertLess(elapsed,9.5)

    def test_position_first_and_dont_close_during_cancel_only(self):
        b=Broker(n=4,positions=['100','101']);stop=Event();stop.set()
        s,_=self.settle(b,stop,interval=.02)
        self.assertEqual([x[0] for x in b.writes[:2]],['position','position'])
        self.assertEqual([x[0] for x in b.writes[2:]],['order']*4)
        self.assertEqual(s['positions'],[])
        b=Broker(n=4,positions=['100']);s,_=self.settle(b,Event(),interval=.02)
        self.assertEqual([x[0] for x in b.writes],['order']*4)
        self.assertEqual(len(s['positions']),1)

    def test_late_fill_pauses_new_pending_deletes_until_position_closed(self):
        for initially_stopped in (True,False):
            stop=Event()
            if initially_stopped: stop.set()
            b=Broker(n=6,late_fill=True,late_stop=stop)
            s,_=self.settle(b,stop,interval=.16)
            self.assertEqual(b.writes[0][0],'order')
            self.assertEqual(b.writes[1],('position','9001'))
            self.assertEqual(len(b.writes),7)
            self.assertEqual(s['positions'],[])
            self.assertEqual(s['orders'],[])

    def test_rate_limit_blocks_future_writes_no_retry(self):
        b=Broker(n=20,fail='1')
        with self.assertRaisesRegex(ValueError,'uncertain'):
            self.settle(b,Event(),interval=.15)
        self.assertEqual(b.writes,[('order','1')])
        self.assertIn('1',b.pending)

    def test_unrelated_positions_prevent_all_writes(self):
        b=Broker(n=5)
        def snapshot():
            s=b.snapshot()
            s['positions']=[{'instrument':'OTHER','position_id':'1'}]
            return s
        with self.assertRaisesRegex(ValueError,'Unrelated'):
            fast_cleanup.settle_fast(snapshot,b.write,b.cancel,'/root','EURUSD',Event(),lambda _:None)
        self.assertEqual(b.writes,[])

    def test_staged_default(self):
        with patch.dict(os.environ,{},clear=True):
            self.assertTrue(fast_cleanup.enabled('demo'))
            self.assertFalse(fast_cleanup.enabled('live'))
            os.environ['TOM_LIVE_CANCEL_MODE']='fast'
            self.assertTrue(fast_cleanup.enabled('live'))

class TransportTest(unittest.TestCase):
    def test_cancel_guard_never_sends_after_abort_and_accepts_set_stop(self):
        # Existing tests supply dependency mocks only on local environment.
        from test_demo_sniper_multi import demo,live_engine
        import main_v3
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
        with TemporaryDirectory() as tmp, patch.object(main_v3,'log',Path(tmp)/'demo.jsonl'),patch.object(live_engine,'journal',Path(tmp)/'live.jsonl'),patch('urllib.request.build_opener') as opener:
            response=Mock(status=200);response.read.return_value=b'{"operation_id":"123"}'
            opener.return_value.open.return_value.__enter__.return_value=response
            x=('123','mock-key',Ed25519PrivateKey.generate(),'https://example.invalid')
            for mod in (demo,live_engine):
                with patch.object(mod,'stop',Event()),patch.object(mod,'cancel',Event()):
                    mod.stop.set();mod.cancel.set()
                    path='/v1/trading/accounts/123/orders/456'
                    with self.assertRaises(SubmissionAborted):
                        mod.cancel_pending_fast(x,path,Mock(side_effect=SubmissionAborted))
                    before=opener.call_count
                    out=mod.cancel_pending_fast(x,path,lambda:None)
                    self.assertEqual(out['state'],'ACK_ONLY')
                    self.assertEqual(opener.call_count,before+1)
                    req=opener.return_value.open.call_args.args[0]
                    self.assertEqual(req.get_method(),'DELETE')
                    self.assertTrue(req.full_url.endswith('/orders/456'))
                    with self.assertRaises(ValueError):
                        mod.cancel_pending_fast(x,'/v1/trading/accounts/123/positions/456',lambda:None)
if __name__=='__main__':unittest.main()
