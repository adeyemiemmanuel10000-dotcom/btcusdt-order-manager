"""Both engines: use actual plan, dispatch and state updates with a fake broker."""
import os
import time
import unittest
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Lock
from unittest.mock import patch, Mock
from decimal import Decimal
from test_demo_sniper_multi import market, config
import fast_submission as fast
import main_v7 as demo
import main_v8 as app
import live_engine as live
import main_v3

class FastEngineIntegration(unittest.TestCase):
    def test_both_engine_paths_30_orders_and_existing_cleanup(self):
        for account,mod,model in [('demo',demo,demo.Config),('live',live,app.LivePlace)]:
            for scheduled in (False,True):
                with self.subTest(account=account,scheduled=scheduled), ExitStack() as stack:
                    tmp=stack.enter_context(TemporaryDirectory())
                    stack.enter_context(patch.dict(os.environ,{'TOM_DEMO_SUBMISSION_MODE':'fast','TOM_LIVE_SUBMISSION_MODE':'fast','ENABLE_LIVE_TRADING':'YES'}))
                    c=model(**config(count=15,lot_mode='sniper',sniper_level=1,confirm=True))
                    empty={'orders':[],'positions':[],'account_state':{'equity':'1000'}}
                    stack.enter_context(patch.object(mod,'state',{'status':'IDLE'}))
                    stack.enter_context(patch.object(mod,'file',Path(tmp)/'marker.json'))
                    stack.enter_context(patch.object(mod,'stop',Event()))
                    stack.enter_context(patch.object(mod,'cancel',Event()))
                    stack.enter_context(patch.object(mod,'connect',return_value=('123',None,None,None)))
                    stack.enter_context(patch.object(mod,'snap',return_value=empty))
                    stack.enter_context(patch.object(mod,'cancellation_fast',return_value=False))
                    settle=stack.enter_context(patch.object(mod,'settle',return_value=empty))
                    m=market(c.instrument)
                    if account=='demo':
                        rows=app.preview_rows(c,m['quote'],m['conditions'])
                        plan=[dict(instrument=c.instrument,side='buy' if r['side']=='Buy Stop' else 'sell',type='stop',price=r['price'],volume=r['volume']) for r in rows]
                        stack.enter_context(patch.object(mod,'selected_plan',return_value=(m['quote'],plan)))
                    else:
                        stack.enter_context(patch.object(mod,'inspect',return_value=m))
                    writes=[]; guard=Lock()
                    def fake_write(x,method,path,data=None,timing=None,*,before_send=None):
                        assert method=='POST' and before_send is not None
                        before_send()
                        if timing: timing.before_submit(mod.stop,mod.cancel)
                        with guard:
                            writes.append(data)
                            if len(writes)==30: mod.stop.set()
                        return {'state':'ACK_ONLY'}
                    stack.enter_context(patch.object(mod,'write',side_effect=fake_write))
                    dispatch=fast.dispatch
                    stack.enter_context(patch.object(fast,'dispatch',side_effect=lambda *a,**k:dispatch(*a,**k,interval=.01)))
                    timing=None
                    if scheduled:
                        timing=Mock(dispatched=False,started_monotonic=0)
                        def claim(*_):
                            timing.dispatched=True
                            timing.started_monotonic=time.monotonic()
                        timing.before_submit.side_effect=claim
                    mod.worker(c,timing)
                    self.assertEqual(len(writes),30)
                    self.assertEqual(sum(r['side']=='buy' for r in writes),15)
                    self.assertEqual(sum(r['side']=='sell' for r in writes),15)
                    self.assertEqual({r['volume'] for r in writes},{'0.10'})
                    self.assertEqual(mod.state['acknowledged'],30)
                    self.assertEqual(mod.state['status'],'RECONCILE')
                    settle.assert_called_once()
                    if timing: timing.before_submit.assert_called_once()

    def test_transport_gate_aborts_before_http_on_both_paths(self):
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
        with TemporaryDirectory() as tmp, patch.dict(os.environ,{'ENABLE_LIVE_TRADING':'YES'}), patch.object(main_v3,'log',Path(tmp)/'demo.jsonl'), patch.object(live,'journal',Path(tmp)/'live.jsonl'), patch('urllib.request.build_opener',side_effect=AssertionError('NO HTTP ALLOWED')) as opener:
            x=('123','mock-key',Ed25519PrivateKey.generate(),'https://example.invalid')
            for mod in (demo,live):
                with self.assertRaises(fast.SubmissionAborted):
                    mod.write(x,'POST','/orders',{},before_send=Mock(side_effect=fast.SubmissionAborted))
            opener.assert_not_called()
            self.assertIn('NOT_SUBMITTED',(Path(tmp)/'demo.jsonl').read_text())
            self.assertIn('NOT_SUBMITTED',(Path(tmp)/'live.jsonl').read_text())

if __name__=='__main__': unittest.main()
