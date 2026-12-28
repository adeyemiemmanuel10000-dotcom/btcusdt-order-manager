"""Both account engines use the real cancellation scheduler with fake I/O."""
import os
import time
import unittest
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Lock
from unittest.mock import patch
from test_demo_sniper_multi import market, config
import main_v7 as demo
import main_v8 as app
import live_engine as live
import fast_submission as fast
import basket_cleanup as cleanup


class FastCancellationIntegration(unittest.TestCase):
    def test_worker_cancellation_both_accounts(self):
        for account,mod,model in [('demo',demo,demo.Config), ('live',live,app.LivePlace)]:
            with self.subTest(account=account), ExitStack() as stack:
                temp=stack.enter_context(TemporaryDirectory())
                stack.enter_context(patch.dict(os.environ,{
                    'TOM_DEMO_SUBMISSION_MODE':'fast', 'TOM_LIVE_SUBMISSION_MODE':'fast',
                    'TOM_DEMO_CANCELLATION_MODE':'fast', 'TOM_LIVE_CANCELLATION_MODE':'fast',
                    'ENABLE_LIVE_TRADING':'YES'
                }))
                c=model(**config(count=15,lot_mode='sniper',sniper_level=1,confirm=True))
                for attr,obj in [('state',{'status':'IDLE'}),('file',Path(temp)/'marker.json'),
                                 ('stop',Event()),('cancel',Event())]:
                    stack.enter_context(patch.object(mod,attr,obj))
                stack.enter_context(patch.object(mod,'connect',return_value=('123',None,None,None)))
                mutex=Lock()
                pending={}
                placed=[]; cancelled=[]
                def snapshot(*a,**k):
                    with mutex:
                        return {'orders':list(pending.values()),'positions':[],
                                'account_state':{'equity':'1000'}}
                def fake_write(x,method,path,data=None,timing=None,*,before_send=None):
                    self.assertIsNotNone(before_send)
                    before_send()
                    with mutex:
                        if method=='POST':
                            t=str(len(placed)+1)
                            placed.append(t)
                            pending[t]={'instrument':c.instrument,'order_id':t}
                            if len(placed)==30:
                                mod.cancel.set()
                        else:
                            self.assertEqual(method,'DELETE')
                            self.assertIn('/orders/',path)
                            t=path.rsplit('/',1)[1]
                            self.assertIn(t,pending)
                            self.assertNotIn(t,cancelled)
                            cancelled.append(t)
                            del pending[t]
                    return {'state':'ACK_ONLY'}
                stack.enter_context(patch.object(mod,'snap',side_effect=snapshot))
                stack.enter_context(patch.object(mod,'write',side_effect=fake_write))
                m=market(c.instrument)
                if account=='demo':
                    rows=app.preview_rows(c,m['quote'],m['conditions'])
                    plan=[dict(instrument=c.instrument,side='buy' if r['side']=='Buy Stop' else 'sell',
                               type='stop',price=r['price'],volume=r['volume']) for r in rows]
                    stack.enter_context(patch.object(mod,'selected_plan',return_value=(m['quote'],plan)))
                else:
                    stack.enter_context(patch.object(mod,'inspect',return_value=m))
                dispatch=fast.dispatch
                stack.enter_context(patch.object(fast,'dispatch',side_effect=lambda *a,**k:dispatch(*a,**k,interval=.01)))
                settle=cleanup.settle_fast
                stack.enter_context(patch.object(mod,'settle_fast',side_effect=lambda *a,**k:settle(*a,**k,interval=.012,sleep=lambda _:time.sleep(.01))))
                mod.worker(c)
                self.assertEqual(len(placed),30)
                self.assertEqual(len(cancelled),30)
                self.assertEqual(pending,{})
                self.assertEqual(mod.state['cancellation_acknowledged'],30)
                self.assertEqual(mod.state['status'],'RECONCILE')
                self.assertEqual(mod.status()['cancellation_mode'],'fast')

if __name__=='__main__':unittest.main()
