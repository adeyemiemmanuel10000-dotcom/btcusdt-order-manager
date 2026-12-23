"""No broker connections: check all new batch count limits and existing sizing."""
import os
import unittest
from decimal import Decimal
from unittest.mock import patch
from pydantic import ValidationError
from fastapi.testclient import TestClient

from test_demo_sniper_multi import market, config
import main_v7 as demo
import main_v8 as app
import live_engine as live
from lot_sizing import calculate_lot


class OrderLimitTest(unittest.TestCase):
    def test_both_modes_preserve_sizing_and_20_orders_per_side(self):
        d=market('EURUSD')
        for mode in ('normal','sniper'):
            for model in (demo.Config,app.LivePlace):
                c=model(**config(count=20,lot_mode=mode,sniper_level=2))
                rows=app.preview_rows(c,d['quote'],d['conditions'])
                self.assertEqual(len(rows),40)
                for side in ('Buy Stop','Sell Stop'):
                    volumes=[Decimal(r['volume']) for r in rows if r['side']==side]
                    self.assertEqual(len(volumes),20)
                    expected=[Decimal('.01')*2**(i//2) if mode=='normal' else Decimal('.20') for i in range(20)]
                    self.assertEqual(volumes,expected)
                self.assertEqual(len(live.plan(c,d['quote'],d['conditions'])),40)
        for mode in ('normal','sniper'):
            with self.assertRaises(ValueError): calculate_lot(20,mode)
        d['conditions']['volume_max']='5'
        with self.assertRaises(ValueError):
            app.preview_rows(demo.Config(**config(count=20)),d['quote'],d['conditions'])

    def test_count_boundaries(self):
        for model in (demo.Config,app.LivePlace):
            for count in (1,10,11,20):
                self.assertEqual(model(**config(count=count)).count,count)
            for count in (0,21,1.5):
                with self.assertRaises(ValidationError):model(**config(count=count))

    def test_preview_and_manual_placement_routes(self):
        with patch.dict(os.environ,{'APP_USERNAME':'test','APP_PASSWORD':'test','APP_ORIGIN':'https://testserver'}), \
             patch.object(app,'inspect_instrument',side_effect=lambda c,*a,**k:market(c.instrument)), \
             patch.object(demo,'start',return_value={'status':'STARTING'}) as demo_start, \
             patch.object(live,'start',return_value={'status':'STARTING'}) as live_start:
            client=TestClient(app.app,base_url='https://testserver',headers={'Origin':'https://testserver','Authorization':'Basic dGVzdDp0ZXN0'})
            for account,preview_path,place_path,starter in [
                ('demo','/preview','/place',demo_start),('live','/v8/live-preview','/v8/live-place',live_start)]:
                payload=config(count=20,lot_mode='sniper',confirm=True)
                page=client.get('/'+account)
                self.assertIn('Orders per side (1–20)',page.text)
                self.assertIn('id="count" type="number" min="1" max="20"',page.text)
                self.assertIn('id="scheduleTime" type="text" inputmode="numeric"',page.text)
                p=client.post(preview_path,json=payload)
                self.assertEqual(p.status_code,200,p.text)
                self.assertEqual(len(p.json()['orders' if account=='demo' else 'rows']),40)
                r=client.post(place_path,json=payload)
                self.assertEqual(r.status_code,200,r.text)
                self.assertEqual(starter.call_args.args[0].count,20)
                self.assertEqual(client.post(place_path,json={**payload,'count':21}).status_code,422)
                starter.assert_called_once()

if __name__=='__main__': unittest.main()
