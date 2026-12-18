"""No network, no actual order placement. Test the restored interfaces and shared cleanup."""
import os,sys,types,unittest
from decimal import Decimal
from threading import Event
from unittest.mock import patch
try:
    import websocket
except ImportError:
    sys.modules['websocket']=types.SimpleNamespace(create_connection=lambda *a,**kw: (_ for _ in ()).throw(AssertionError('Network forbidden')))
from fastapi.testclient import TestClient
import main_v8 as v8
import main_v7 as demo
import live_engine
from basket_cleanup import settle
from lot_sizing import calculate_lot

def market(symbol):
    digits,bid,ask=(5,'1.10000','1.10010') if symbol=='EURUSD' else (2,'2000.00','2000.10')
    return {'quote':{'instrument':symbol,'bid':bid,'ask':ask},'conditions':{'instrument':symbol,'point_digits':digits,'volume_min':'0.01','volume_max':'200','volume_step':'0.01'}}

def config(symbol='EURUSD',**kw):
    d=dict(instrument=symbol,distance='0.001',spacing='0.0001',count=4,sl='10',tp='15')
    d.update(kw); return d

class RestoreTest(unittest.TestCase):
    def test_normal_and_all_sniper_levels_both_accounts(self):
        self.assertEqual([calculate_lot(i,'normal',2) for i in range(4)],[Decimal('.02')]*2+[Decimal('.04')]*2)
        d=market('EURUSD')
        for level in range(1,21):
            c=demo.Config(**config(lot_mode='sniper',sniper_level=level,multiplier=4))
            live=v8.LivePlace(**config(lot_mode='sniper',sniper_level=level,multiplier=4))
            for rows in [v8.preview_rows(c,d['quote'],d['conditions']),live_engine.plan(live,d['quote'],d['conditions'])]:
                self.assertEqual(len(rows),8)
                self.assertEqual({Decimal(r['volume']) for r in rows},{Decimal('.10')*level})
    def test_volume_and_symbol_validation(self):
        d=market('EURUSD'); c=demo.Config(**config(lot_mode='sniper',sniper_level=2))
        with self.assertRaises(ValueError):v8.preview_rows(c,market('XAUUSD')['quote'],d['conditions'])
        d['conditions']['volume_max']='0.10'
        with self.assertRaises(ValueError):v8.preview_rows(c,d['quote'],d['conditions'])
    def test_readonly_previews_and_route_layouts(self):
        with patch.dict(os.environ,{'APP_USERNAME':'test','APP_PASSWORD':'test','APP_ORIGIN':'https://testserver'}), patch.object(v8,'inspect_instrument',side_effect=lambda c,*a,**k:market(c.instrument)) as inspect, patch.object(demo,'write',side_effect=AssertionError('No Demo trades')) as dw,patch.object(live_engine,'write',side_effect=AssertionError('No Live trades')) as lw:
            client=TestClient(v8.app,base_url='https://testserver',headers={'Origin':'https://testserver','Authorization':'Basic dGVzdDp0ZXN0'})
            a=client.post('/preview',json=config(lot_mode='sniper',sniper_level=4))
            b=client.post('/v8/live-preview',json=config('XAUUSD',account='live',lot_mode='sniper',sniper_level=7,distance='1',spacing='0.25',sl='5',tp='25'))
            self.assertEqual(a.status_code,200,a.text); self.assertEqual(b.status_code,200,b.text)
            self.assertEqual(a.json()['orders'][0]['volume'],'0.40'); self.assertEqual(b.json()['rows'][0]['volume'],'0.70')
            self.assertEqual([x.args[0].account for x in inspect.call_args_list],['demo','live'])
            for path in ['/demo','/live']:
                page=client.get(path);self.assertEqual(page.status_code,200)
                for control in ['id="lot_mode"','id="sniper_level"','id="selectedTabs"','id="previewSelected"','id="instrument"']:
                    self.assertIn(control,page.text)
            self.assertEqual(client.post('/preview',json=config(sniper_level=21)).status_code,422)
            dw.assert_not_called();lw.assert_not_called()
    def test_wait_for_position_confirmation_then_cancel_late_fill(self):
        stop=Event();stop.set();order={'instrument':'EURUSD','order_id':'1'};p1={'instrument':'EURUSD','position_id':'2'};p2={'instrument':'EURUSD','position_id':'3'};p3={'instrument':'EURUSD','position_id':'4'}
        def s(positions=(),orders=()):return {'positions':list(positions),'orders':list(orders)}
        snapshots=[s([p1,p2],[order]),s([p1,p2],[order]),s([p1,p2],[order]),s([p2],[order]),s([],[order]),s([p3],[]),s([p3],[])]+[s()]*5
        writes=[]
        result=settle(iter(snapshots).__next__,lambda method,path:(writes.append(path) or {'state':'ACK_ONLY'}),'/root','EURUSD',stop,lambda s:None,sleep=lambda _:None)
        self.assertEqual(writes,['/root/positions/2','/root/positions/3','/root/orders/1','/root/positions/4']);self.assertEqual(result,s())
    def test_pending_not_cancelled_while_position_ack_unsettled(self):
        stop=Event();stop.set();s={'positions':[{'instrument':'EURUSD','position_id':'2'}],'orders':[{'instrument':'EURUSD','order_id':'1'}]};writes=[]
        with self.assertRaises(ValueError):settle(lambda:s,lambda method,path:(writes.append(path) or {'state':'ACK_ONLY'}),'/root','EURUSD',stop,lambda s:None,sleep=lambda _:None,rounds=5)
        self.assertEqual(writes,['/root/positions/2'])
    def test_cancel_only_keeps_positions(self):
        stop=Event();pos=[{'instrument':'EURUSD','position_id':'2'}];pending={'positions':pos,'orders':[{'instrument':'EURUSD','order_id':'1'}]};out={'positions':pos,'orders':[]};writes=[]
        result=settle(iter([pending]+[out]*5).__next__,lambda method,path:(writes.append(path) or {'state':'ACK_ONLY'}),'/root','EURUSD',stop,lambda s:None,sleep=lambda _:None)
        self.assertEqual(writes,['/root/orders/1']);self.assertEqual(result,out)

if __name__=='__main__':unittest.main()
