"""Offline Demo regression tests: no broker network or trading writes."""
import os
import sys
import types
import unittest
from unittest.mock import patch
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

# Offline CI may not have websocket-client. All quotes are mocked below.
try:
    import websocket
except ImportError:
    sys.modules["websocket"] = types.SimpleNamespace(create_connection=lambda *a, **k: (_ for _ in ()).throw(AssertionError("Network forbidden")))
from fastapi.testclient import TestClient
import main_v8
import main_v7 as demo

def config(symbol="EURUSD", **kwargs):
    return dict(instrument=symbol, distance="0.001", spacing="0.0001", count=4, sl="10", tp="15", **kwargs)

def market(symbol):
    digits, bid, ask = (5,"1.10000","1.10010") if symbol=="EURUSD" else (2,"2000.00","2000.10")
    return {"quote":{"instrument":symbol,"bid":bid,"ask":ask}, "conditions":{"instrument":symbol,"point_digits":digits,"volume_min":"0.01","volume_max":"200","volume_step":"0.01"}}

class DemoTests(unittest.TestCase):
    def test_fixed_sniper_every_level_both_sides(self):
        d=market("EURUSD")
        for level in range(1,21):
            c=demo.Config(**config(lot_mode="sniper",sniper_level=level,multiplier=4))
            rows=demo.plan(c,d["quote"],d["conditions"])
            self.assertEqual(len(rows),8)
            self.assertEqual({Decimal(r["volume"]) for r in rows},{Decimal(".10")*level})
            self.assertEqual({r["side"] for r in rows},{"buy","sell"})
    def test_normal_unchanged(self):
        c=demo.Config(**config(multiplier=2))
        d=market("EURUSD")
        self.assertEqual([r["volume"] for r in demo.plan(c,d["quote"],d["conditions"])],["0.02"]*4+["0.04"]*4)
    def test_mismatched_symbol_and_unsupported_volume(self):
        c=demo.Config(**config(lot_mode="sniper",sniper_level=2))
        d=market("EURUSD")
        with self.assertRaises(ValueError): demo.plan(c,market("XAUUSD")["quote"],d["conditions"])
        d["conditions"]["volume_max"]="0.10"
        with self.assertRaises(ValueError): demo.plan(c,d["quote"],d["conditions"])
    def test_preview_two_independent_symbols_never_writes(self):
        with patch.dict(os.environ,{"APP_USERNAME":"test","APP_PASSWORD":"test","APP_ORIGIN":"https://testserver"}), patch.object(main_v8,"inspect_instrument",side_effect=lambda c,*a,**k: market(c.instrument)) as inspect, patch.object(demo,"write",side_effect=AssertionError("No trade writes")) as write:
            client=TestClient(main_v8.app,base_url="https://testserver",headers={"Origin":"https://testserver","Authorization":"Basic dGVzdDp0ZXN0"})
            a=client.post("/preview",json=config(lot_mode="sniper",sniper_level=4))
            b=client.post("/preview",json=dict(instrument="XAUUSD",mode="manual",buy_start="2002",sell_start="1998",spacing="0.25",count=2,sl="5",tp="25",lot_mode="normal",multiplier=2))
            self.assertEqual(a.status_code,200,a.text); self.assertEqual(b.status_code,200,b.text)
            self.assertEqual(a.json()["orders"][0]["volume"],"0.40")
            self.assertEqual(b.json()["orders"][0]["volume"],"0.02")
            self.assertEqual(b.json()["orders"][0]["price"],"2002.00")
            self.assertEqual((a.json()["sl"],b.json()["sl"]),("10","5"))
            self.assertTrue(all(call.args[0].account=="demo" for call in inspect.call_args_list))
            self.assertEqual(client.get("/demo").status_code,200)
            self.assertEqual(client.post("/preview",json=config(sniper_level=21)).status_code,422)
            write.assert_not_called()
    def test_position_first_exit_on_selected_symbol(self):
        c=demo.Config(**config(lot_mode="sniper"))
        d=market("EURUSD"); rows=demo.plan(c,d["quote"],d["conditions"])
        empty={"orders":[],"positions":[],"account_state":{"equity":"100"}}
        positioned={"orders":[{"instrument":"EURUSD","order_id":"11"}],"positions":[{"instrument":"EURUSD","position_id":"22"}],"account_state":{"equity":"116"}}
        with TemporaryDirectory() as tmp, patch.object(demo,"file",Path(tmp)/"active.json"),patch.object(demo,"connect",return_value=("demo",None,None,None)),patch.object(demo,"selected_plan",return_value=(d["quote"],rows)),patch.object(demo,"snap",side_effect=[empty,positioned,positioned,dict(positioned,positions=[])]+[empty]*7),patch.object(demo,"write",return_value={"state":"ACK_ONLY"}) as write,patch.object(demo.time,"sleep"):
            demo.stop.clear();demo.cancel.clear();demo.state.clear()
            demo.worker(c)
            self.assertTrue(write.call_args_list[0].args[2].endswith("/positions/22"))
            self.assertTrue(write.call_args_list[1].args[2].endswith("/orders/11"))
            self.assertTrue(all(call.args[1]=="DELETE" for call in write.call_args_list))
            demo.stop.clear();demo.cancel.clear();demo.state.clear();demo.state.update(status="IDLE")

if __name__=="__main__": unittest.main()
