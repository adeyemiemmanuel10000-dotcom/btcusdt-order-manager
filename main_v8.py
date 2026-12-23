from lot_sizing import MAX_ORDERS_PER_SIDE, Multiplier, calculate_lot, validate_volumes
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
def inspect_instrument(c:Selection,req:Request, internal:bool=False):
    demo.guard(req) if req is not None else None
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


# Phase 4: indicative calculations only; no order-writing calls.
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR

class LivePreview(Selection):
    multiplier: Multiplier = 1
    lot_mode: Literal['normal','sniper'] = 'normal'
    sniper_level: int = Field(default=1, ge=1, le=20, strict=True)
    account: Literal['live'] = 'live'
    mode: Literal['auto','manual'] = 'auto'
    distance: Decimal | None = Field(default=None, gt=0, le=100000000)
    buy_start: Decimal | None = Field(default=None, gt=0, le=100000000)
    sell_start: Decimal | None = Field(default=None, gt=0, le=100000000)
    spacing: Decimal = Field(gt=0, le=100000000)
    count: int = Field(ge=1, le=MAX_ORDERS_PER_SIDE)
    sl: Decimal = Field(gt=0, le=10000)
    tp: Decimal = Field(gt=0, le=10000)

def preview_rows(c, quote_data, conditions):
    if not quote_data or quote_data.get('instrument') != c.instrument:
        raise ValueError('No matching quote available')
    if not isinstance(conditions, dict) or conditions.get('instrument') != c.instrument:
        raise ValueError('No matching trading conditions')
    digits = int(conditions['point_digits'])
    if not 0 <= digits <= 10:
        raise ValueError('Unsupported price precision')
    unit = Decimal(1).scaleb(-digits)
    bid, ask = (Decimal(str(quote_data[k])) for k in ('bid','ask'))
    if not bid.is_finite() or not ask.is_finite() or not 0 < bid <= ask:
        raise ValueError('Invalid quote')
    if c.spacing < unit:
        raise ValueError('Spacing must be at least one displayed price point')
    if c.mode == 'auto':
        if c.distance is None or c.distance < unit:
            raise ValueError('Enter distance of at least one displayed price point')
        buy, sell = ask+c.distance, bid-c.distance
    else:
        buy, sell = c.buy_start, c.sell_start
        if buy is None or sell is None or buy <= ask or sell >= bid:
            raise ValueError('Buy Stop must be above Ask and Sell Stop below Bid')
    rows=[]
    for i in range(c.count):
        volume=calculate_lot(i,c.lot_mode,c.multiplier,c.sniper_level)
        for side, price, rounding in [('Buy Stop',buy+i*c.spacing,ROUND_CEILING),('Sell Stop',sell-i*c.spacing,ROUND_FLOOR)]:
            price=price.quantize(unit,rounding=rounding)
            if price <= 0 or (side=='Buy Stop' and price<=ask) or (side=='Sell Stop' and price>=bid):
                raise ValueError('Invalid calculated entry price')
            rows.append({'side':side,'price':str(price),'volume':str(volume)})
    validate_volumes(rows, conditions)
    return rows

@app.post('/v8/live-preview')
def live_preview(c:LivePreview, req:Request):
    demo.guard(req)
    d=inspect_instrument(c,req)
    try:
        rows=preview_rows(c,d['quote'],d['conditions'])
    except (ValueError, ArithmeticError, KeyError, TypeError) as e:
        raise HTTPException(422,str(e) if isinstance(e,ValueError) else 'Cannot calculate preview: check quote, price precision and entry fields') from None
    return {'account':'live','instrument':c.instrument,'trading_enabled':False,'quote':d['quote'],'rows':rows,'total_volume':str(sum(Decimal(r['volume']) for r in rows)), 'sl':str(c.sl),'tp':str(c.tp)}

import live_engine as engine
class LivePlace(LivePreview):
    confirm: bool=False
@app.get('/v8/live-status')
def live_status(): return engine.status()
@app.post('/v8/live-place')
def live_place(c:LivePlace,req:Request):
    demo.guard(req); return engine.start(c)
@app.post('/v8/live-close')
def live_close(req:Request):
    demo.guard(req); return engine.command('close')
@app.post('/v8/live-cancel')
def live_cancel(req:Request):
    demo.guard(req); return engine.command('cancel')
@app.post('/v8/live-reconcile')
def live_reconcile(req:Request):
    demo.guard(req); return engine.reconcile()



# Additive schedule routes for both existing account engines.
import order_schedule
order_schedule.install(app, demo, engine, LivePlace)

@app.get("/schedule-ui.js")
def schedule_javascript():
    from fastapi.responses import Response
    return Response(Path(__file__).with_name("schedule_ui.js").read_text(encoding="utf8"), media_type="application/javascript")
