"""Scheduling regression tests: all broker operations mocked or forbidden."""
import os
import unittest
from datetime import datetime, timezone, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from unittest.mock import patch, Mock
from contextlib import ExitStack

from test_demo_sniper_multi import market, config
import main_v8 as app
import main_v7 as demo
import live_engine as live
import order_schedule as sched
from fastapi.testclient import TestClient
from fastapi import HTTPException

AUTH = {'Authorization':'Basic dGVzdDp0ZXN0', 'Origin':'https://testserver'}

class ScheduleTest(unittest.TestCase):
    def setUp(self):
        self.stack=ExitStack()
        self.addCleanup(self.stack.close)
        self.tmp=self.stack.enter_context(TemporaryDirectory())
        self.stack.enter_context(patch.dict(os.environ,{'APP_DATA_DIR':self.tmp,
            'APP_USERNAME':'test','APP_PASSWORD':'test','APP_ORIGIN':'https://testserver',
            'ENABLE_LIVE_TRADING':'YES','TOM_DEMO_SUBMISSION_MODE':'legacy','TOM_LIVE_SUBMISSION_MODE':'legacy'}))
        for module in (demo,live):
            self.stack.enter_context(patch.object(module,'state',{'status':'IDLE'}))
            self.stack.enter_context(patch.object(module,'file',Path(self.tmp)/(module.__name__+'.json')))
            self.stack.enter_context(patch.object(module,'stop',Event()))
            self.stack.enter_context(patch.object(module,'cancel',Event()))
        self.stack.enter_context(patch.object(live,'folder',Path(self.tmp)))
        self.stack.enter_context(patch.object(demo,'raw_write',side_effect=AssertionError('Real orders forbidden')))
        self.stack.enter_context(patch.object(live,'connect',side_effect=AssertionError('Real live connection forbidden')))
        self.stack.enter_context(patch.object(demo,'connect',side_effect=AssertionError('Real demo connection forbidden')))
        self.clock=2000000000.
        self.stack.enter_context(patch.object(sched,'now',side_effect=lambda:self.clock))
        self.sleeps=[]
        self.stack.enter_context(patch.object(sched.time,'sleep',side_effect=self.advance))
    def advance(self,seconds):
        self.sleeps.append(seconds)
        self.clock+=seconds
    def dt(self,seconds=30):
        return datetime.fromtimestamp(self.clock+seconds,timezone.utc)
    def make(self,account='demo',seconds=30,**kw):
        model=demo.Config if account=='demo' else app.LivePlace
        return sched.create(account,model(**config(confirm=True,**kw)),self.dt(seconds))['schedule']
    def timing_for(self,account='demo',**kw):
        r=self.make(account,**kw)
        self.assertTrue(sched.change(account,r['id'],'SCHEDULED','PREPARING'))
        return sched.Timing(account,r['id'],r['due'])

    def test_utc_wat_equivalence_and_whole_seconds(self):
        model=demo.Config(**config(confirm=True))
        d=self.dt().astimezone(timezone(timedelta(hours=1)))
        self.assertEqual(sched.create('demo',model,d)['schedule']['due'],self.clock+30)
        for bad in [self.dt(-1),self.dt(2),self.dt().replace(tzinfo=None),self.dt().replace(microsecond=1)]:
            with self.assertRaises(HTTPException) as err: sched.create('live',model,bad)
            self.assertEqual(err.exception.status_code,422)

    def test_single_schedule_and_account_isolation(self):
        a=self.make('demo',lot_mode='sniper',sniper_level=7)
        b=self.make('live',lot_mode='normal',multiplier=2)
        with self.assertRaises(HTTPException): self.make('demo')
        self.assertNotEqual(a['id'],b['id'])
        self.assertEqual(sched.read('demo')['config']['sniper_level'],7)
        self.assertEqual(sched.read('live')['config']['multiplier'],2)
        sched.cancel_schedule('demo',a['id'])
        self.assertEqual(sched.read('demo')['status'],'CANCELLED')
        self.assertEqual(sched.read('live')['status'],'SCHEDULED')

    def test_claim_only_once_and_dispatch_not_early(self):
        a=self.make()
        start=Mock()
        starters={'demo':(demo.Config,start)}
        sched.tick(starters); start.assert_not_called()
        self.clock=a['due']-5
        sched.tick(starters); sched.tick(starters); start.assert_called_once()
        c=start.call_args.args[0]; timing=start.call_args.kwargs['timing']
        self.assertEqual(c.count,4)
        timing.before_quote(Event(),Event())
        self.assertGreaterEqual(self.clock,a['due']-2)
        timing.before_submit(Event(),Event())
        self.assertGreaterEqual(self.clock,a['due'])
        self.assertLess(self.clock,a['due']+.01)
        self.assertEqual(sched.read('demo')['status'],'DISPATCHED')
        with self.assertRaises(sched.ScheduleAborted):
            timing.before_submit(Event(),Event())
        with self.assertRaises(HTTPException):
            sched.cancel_schedule('demo',a['id'])

    def test_cancel_during_preparation_and_missed_window(self):
        timing=self.timing_for()
        sched.cancel_schedule('demo',timing.id)
        with self.assertRaises(sched.ScheduleAborted): timing.before_submit(Event(),Event())
        self.assertFalse(timing.dispatched)
        timing=self.timing_for()
        self.clock=timing.due+sched.LATE_SECONDS+1
        with self.assertRaises(sched.ScheduleAborted): timing.before_submit(Event(),Event())
        self.assertEqual(sched.read('demo')['status'],'MISSED')

    def test_recovery_never_replays_an_interrupted_or_missed_schedule(self):
        timing=self.timing_for('demo')
        b=self.make('live')
        self.clock=b['due']+1
        sched.recover()
        self.assertEqual(sched.read('demo')['status'],'INTERRUPTED')
        self.assertEqual(sched.read('live')['status'],'MISSED')
        start=Mock()
        sched.tick({'demo':(demo.Config,start),'live':(app.LivePlace,start)})
        start.assert_not_called()

    def test_start_failure_does_not_retry(self):
        a=self.make()
        self.clock=a['due']-5
        start=Mock(side_effect=HTTPException(409,'Busy'))
        for _ in range(2): sched.tick({'demo':(demo.Config,start)})
        start.assert_called_once()
        self.assertEqual(sched.read('demo')['status'],'FAILED')

    def test_existing_routes_and_protected_schedule_routes(self):
        # Lifespan starts the actual scheduler against a temporary volume.
        with TestClient(app.app,base_url='https://testserver') as client:
            self.assertEqual(client.get('/schedule/demo').status_code,401)
            self.assertEqual(client.get('/schedule-ui.js').status_code,401)
            body={'execute_at':self.dt().isoformat(),'config':config(lot_mode='sniper',sniper_level=2,count=20),'confirm':True}
            self.assertEqual(client.post('/schedule/demo',json=body,headers={'Authorization':AUTH['Authorization']}).status_code,403)
            for account in ('demo','live'):
                self.assertIn('Schedule Order',client.get('/'+account,headers=AUTH).text)
                self.assertEqual(client.post('/schedule/'+account,json={**body,'confirm':False},headers=AUTH).status_code,400)
                r=client.post('/schedule/'+account,json=body,headers=AUTH)
                self.assertEqual(r.status_code,200,r.text)
                job=r.json()['schedule']
                self.assertEqual(job['config']['sniper_level'],2)
                self.assertEqual(job['config']['count'],20)
                self.assertEqual(client.post('/schedule/'+account+'/cancel',json={'id':job['id']},headers=AUTH).status_code,200)
            self.assertEqual(client.get('/schedule-ui.js',headers=AUTH).status_code,200)

    def test_engine_workers_use_saved_config_and_existing_order_plans(self):
        for account,module,model in [('demo',demo,demo.Config),('live',live,app.LivePlace)]:
            timing=self.timing_for(account,lot_mode='sniper',sniper_level=3,count=20)
            c=model.model_validate(sched.read(account)['config'])
            d=market(c.instrument)
            empty={'orders':[],'positions':[],'account_state':{'equity':'1000'}}
            writes=[]
            def fake_write(x,method,path,data=None,timing=None):
                if timing:
                    timing.before_submit(module.stop,module.cancel)
                writes.append((self.clock,data))
                if len(writes)==2*c.count: module.stop.set()
                return {'state':'ACK_ONLY'}
            with ExitStack() as stack:
                stack.enter_context(patch.object(module,'connect',return_value=('test',None,None,None)))
                stack.enter_context(patch.object(module,'snap',return_value=empty))
                stack.enter_context(patch.object(module,'write',side_effect=fake_write))
                stack.enter_context(patch.object(module,'settle',return_value=empty))
                stack.enter_context(patch.object(module,'cancellation_fast',return_value=False))
                if account=='demo':
                    rows=app.preview_rows(c,d['quote'],d['conditions'])
                    stack.enter_context(patch.object(module,'selected_plan',return_value=(d['quote'],[{
                        'instrument':c.instrument,'side':'buy' if r['side']=='Buy Stop' else 'sell',
                        'type':'stop','price':r['price'],'volume':r['volume']} for r in rows])))
                else: stack.enter_context(patch.object(module,'inspect',return_value=d))
                module.worker(c,timing)
            self.assertEqual(len(writes),40)
            self.assertEqual(sum(r['side']=='buy' for _,r in writes),20)
            self.assertEqual(sum(r['side']=='sell' for _,r in writes),20)
            self.assertGreaterEqual(min(t for t,_ in writes),timing.due)
            self.assertEqual({r['volume'] for _,r in writes},{'0.30'})
            self.assertEqual(sched.read(account)['status'],'DISPATCHED')
            self.assertEqual(module.status()['status'],'RECONCILE')

    def test_no_broker_write_when_first_submit_cancelled(self):
        timing=self.timing_for()
        sched.cancel_schedule('demo',timing.id)
        with patch.object(demo,'pace'), self.assertRaises(sched.ScheduleAborted):
            demo.write(('test',None,None,None),'POST','/orders',{},timing=timing)
        demo.raw_write.assert_not_called()

if __name__=='__main__': unittest.main()
