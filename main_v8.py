"""V8 phase 1: existing demo engine plus isolated read-only live diagnostics."""
import re
from threading import Lock
from fastapi import HTTPException, Request
from fastapi.responses import HTMLResponse
from pathlib import Path
import main_v7 as demo
import trader_diagnostic as t
app = demo.app
live_lock = Lock()

@app.get('/v8', response_class=HTMLResponse)
def v8_home():
    return Path(__file__).with_name('index_v8.html').read_text(encoding='utf8')

@app.post('/v8/check-live')
def check_live(req: Request):
    demo.guard(req)
    if not live_lock.acquire(False):
        raise HTTPException(409, 'Check already running')
    try:
        a=t.required_env('EXN_LIVE_ACCOUNT_ID')
        if not re.fullmatch(r'[1-9][0-9]*',a) or int(a)>2**64-1 or a==t.required_env('EXN_ACCOUNT_ID'):
            raise ValueError('Invalid or duplicate account ID')
        k=t.required_env('EXN_LIVE_API_KEY')
        p=t.load_signing_key(t.required_env('EXN_LIVE_PRIVATE_KEY'))
        h=t.base_url(t.required_env('EXN_LIVE_DISCOVERY_BASE_URL'))
        d=t.get_json(h,'/v1/trading/access-point?account_id='+a,k,p)
        h=t.base_url(d['access_point'])
        account=t.get_json(h,'/v1/configuration/accounts/'+a+'/account',k,p)
        if account.get('is_demo') is not False:
            raise ValueError('Account type not verified as live')
        s=demo.snap((a,k,p,h))
        return {'account_type':'live','account_suffix':a[-4:],'pending':len(s['orders']),'positions':len(s['positions']),'trading_enabled':False}
    except Exception:
        raise HTTPException(502,'Live read-only check failed; verify credentials, account type and gateway') from None
    finally:
        live_lock.release()

from typing import Literal
from pydantic import BaseModel, Field
from urllib.parse import quote
import json
import websocket

class Selection(BaseModel):
    account: Literal['demo','live']
    instrument: str = Field(default='BTCUSDT', pattern=r'^[A-Za-z0-9_.-]{1,40}$')

# Read-only connections; never route these requests to the V7 write engine.
connections = {}
def selected_connection(mode):
    if mode == 'demo':
        return demo.connect()
    if mode in connections:
        return connections[mode]
    a=t.required_env('EXN_LIVE_ACCOUNT_ID')
    if not re.fullmatch(r'[1-9][0-9]*',a) or int(a)>2**64-1 or a==t.required_env('EXN_ACCOUNT_ID'):
        raise ValueError('Invalid account')
    k=t.required_env('EXN_LIVE_API_KEY'); p=t.load_signing_key(t.required_env('EXN_LIVE_PRIVATE_KEY'))
    h=t.base_url(t.required_env('EXN_LIVE_DISCOVERY_BASE_URL'))
    demo.pace('configuration', .6)
    h=t.base_url(t.get_json(h,'/v1/trading/access-point?account_id='+a,k,p)['access_point'])
    demo.pace('configuration', .6)
    if t.get_json(h,'/v1/configuration/accounts/'+a+'/account',k,p).get('is_demo') is not False:
        raise ValueError('Live account not verified')
    connections[mode]=(a,k,p,h)
    return connections[mode]

@app.post('/v8/instruments')
def instruments(c:Selection,req:Request):
    demo.guard(req)
    with live_lock:
        try:
            a,k,p,h=selected_connection(c.account)
            demo.pace('configuration', .6)
            data=t.get_json(h,f'/v1/configuration/accounts/{a}/instruments',k,p)
            return {'account':c.account,'instruments_response':data,'trading_enabled':False}
        except Exception:
            raise HTTPException(502,'Instrument list unavailable') from None

@app.post('/v8/inspect')
def inspect_instrument(c:Selection,req:Request):
    demo.guard(req)
    with live_lock:
        try:
            a,k,p,h=selected_connection(c.account)
            demo.pace('configuration', .6)
            conditions=t.get_json(h,f'/v1/configuration/accounts/{a}/instruments/{quote(c.instrument,safe="")}/conditions',k,p)
            path=f'/v1/server-events/accounts/{a}/ws/ticks'
            w=websocket.create_connection(h.replace('https://','wss://',1)+path,header=t.signed_get_headers(k,p,path),timeout=5)
            try:
                w.send(json.dumps({'id':'v8','subscribe':{'event':'ticks','instruments':[c.instrument]}}))
                tick=None
                for _ in range(10):
                    r=json.loads(w.recv())
                    if r.get('instrument')==c.instrument and 'bid' in r and 'ask' in r:
                        tick={k:r[k] for k in ('instrument','bid','ask','timestamp') if k in r}; break
            finally:
                w.close()
            return {'account':c.account,'instrument':c.instrument,'conditions':conditions,'quote':tick,'trading_enabled':False}
        except Exception:
            raise HTTPException(502,'Instrument inspection failed; check symbol and market availability') from None

# Preserve V7 routes and authentication; replace only the landing page.
@app.get('/demo', response_class=HTMLResponse)
def demo_page():
    return demo.home().replace('<h2>','<a href="/">← Switch account</a><h2>',1)

@app.get('/live', response_class=HTMLResponse)
def live_page():
    return Path(__file__).with_name('index_live.html').read_text(encoding='utf8')

def account_home():
    return Path(__file__).with_name('index_v8.html').read_text(encoding='utf8')

for route in app.routes:
    if getattr(route,'path',None)=='/' and 'GET' in getattr(route,'methods',set()):
        route.dependant.call=account_home
