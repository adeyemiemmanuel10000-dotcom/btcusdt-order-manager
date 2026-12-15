from lot_sizing import Multiplier, lot_size, validate_volumes
from main_v3 import connect as discover, stream, write as raw_write, plan, Config as BaseConfig
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse
from pydantic import Field
from decimal import Decimal
from pathlib import Path
from threading import Thread, Lock, Event
import time, json, os, traceback, re
from typing import Literal
from fastapi import HTTPException
from main_v3 import plan as automatic_plan
import trader_diagnostic as t
app=FastAPI(title='Demo basket V7')
lock=Lock(); stop=Event(); cancel=Event()
file = Path(os.getenv("APP_DATA_DIR", str(Path(__file__).parent))) / "v4_active.json"
state={'status':'RECOVERY_REQUIRED' if file.exists() else 'IDLE'}
class Config(BaseConfig):
    instrument: str = Field(default='BTCUSDT', pattern=r'^[A-Za-z0-9_.-]{1,40}$')
    distance: Decimal|None = Field(default=None, gt=0, le=100000000)
    spacing: Decimal = Field(gt=0, le=100000000)
    mode:Literal["auto","manual"]="auto"
    buy_start:Decimal|None=None
    sell_start:Decimal|None=None
    sl:Decimal=Field(gt=0,le=10000)
    tp:Decimal=Field(gt=0,le=10000)

def instrument_data(c,x):
    from main_v8 import inspect_instrument, Selection
    return inspect_instrument(Selection(account='demo', instrument=c.instrument), None, internal=True)

def validated_plan(c,q,x,conditions):
    from main_v8 import preview_rows
    rows=preview_rows(c,q,conditions)
    return [dict(instrument=c.instrument,side='buy' if r['side']=='Buy Stop' else 'sell',type='stop',volume=r['volume'],price=r['price']) for r in rows]

def guard(req):
    if req.headers.get('origin') not in ('http://127.0.0.1:8003','http://localhost:8003'): raise HTTPException(403,'Local browser only')
# Single-process shared pacing; no automatic retry of trade writes.
connection_lock=Lock(); cached_connection=None; discovery_after=0
pace_lock=Lock(); next_request={}; global_next=0

def pace(kind, interval):
    global global_next
    with pace_lock:
        now=time.monotonic()
        target=max(now,global_next,next_request.get(kind,0))
        time.sleep(max(0,target-now))
        now=time.monotonic()
        next_request[kind]=now+interval
        global_next=now+.08

def connect():
    global cached_connection, discovery_after
    with connection_lock:
        if cached_connection is not None: return cached_connection
        if time.monotonic()<discovery_after:
            raise RuntimeError('Discovery cooldown active')
        try:
            cached_connection=discover()
            return cached_connection
        except Exception:
            discovery_after=time.monotonic()+60
            raise

def write(x,method,path,data=None):
    pace('trade_write',.52)
    return raw_write(x,method,path,data)

def snap(x):
    a,k,p,h=x
    pace("snapshot",.55)
    return t.get_json(h,f'/v1/trading/accounts/{a}/snapshot',k,p)
def update(**kw):
    with lock: state.update(kw)
def clean(s): return not s['orders'] and not s['positions']
def pnl(s,base): return Decimal(s['account_state']['equity'])-base
def check(s,base,c):
    if any(r.get('instrument') != c.instrument for r in s['orders']+s['positions']):
        raise ValueError('Unrelated instrument detected; manual intervention required')
    v=pnl(s,base); update(pnl=str(v),pending=len(s['orders']),positions=len(s['positions']))
    if v<=-c.sl or v>=c.tp: stop.set(); update(reason='Basket threshold reached')
    return v

def worker(c):
    try:
        update(stage='Connecting'); x=connect(); update(stage='Reading account'); s=snap(x)
        if not clean(s): raise ValueError('Account must have no orders or positions')
        base=Decimal(s['account_state']['equity']); update(stage='Reading quote',baseline=str(base)); d=instrument_data(c,x); q=d['quote']; update(stage='Planning orders'); rows=validated_plan(c,q,x,d['conditions'])
        estimate=None  # Cross-instrument margin requires broker currency conversion.
        if base<=0: raise ValueError('Account equity must be positive')
        update(estimated_margin=estimate,planned=len(rows))
        if file.exists(): raise ValueError('Unresolved previous batch')
        with file.open('x') as f: json.dump({'baseline':str(base),'sl':str(c.sl),'tp':str(c.tp),'instrument':c.instrument,'account_id':x[0]},f); f.flush(); os.fsync(f.fileno())
        update(status='PLACING',stage='Submitting orders',baseline=str(base),results=[],pnl='0')
        root=f'/v1/trading/accounts/{x[0]}'
        started=time.monotonic()
        for r in rows:
            check(snap(x),base,c)
            if stop.is_set() or cancel.is_set(): break
            out=write(x,'POST',root+'/orders',r)
            with lock:
                state['results'].append({**r,**out})
                state['submission_seconds']=round(time.monotonic()-started,3)
                state['acknowledged']=sum(v['state']=='ACK_ONLY' for v in state['results'])
                state['rejected']=sum(v['state']=='HTTP_ERROR_RECONCILE' and v.get('http') in (400,422) for v in state['results'])
                state['uncertain']=len(state['results'])-state['acknowledged']-state['rejected']
            if out['state']=='HTTP_ERROR_RECONCILE' and out.get('http') in (400, 422):
                update(reason='Order rejected; continuing remaining submissions')
                continue
            if out['state']!='ACK_ONLY':
                update(reason='Uncertain or systemic failure; further submissions paused. Monitoring existing trades.')
                if out.get('http')==429: time.sleep(2)
                break
        update(status='MONITORING',stage='Monitoring account')
        # Keep monitoring even if initial snapshots are empty: ACKs can arrive late.
        while True:
            try:
                s=snap(x); check(s,base,c)
            except Exception as e:
                update(status='MONITORING_DEGRADED',reason='Account monitoring unavailable; check Exness manually now. Retrying read only.')
                time.sleep(5 if 'HTTP 429' in str(e) else 2)
                continue
            if stop.is_set() or cancel.is_set():
                update(status='CLOSING' if stop.is_set() else 'CANCELLING')
                # Dedicated account only. Never touch a non-BTCUSDT instrument.
                for o in s['orders']:
                    if o.get('instrument')!=c.instrument: raise ValueError('Unrelated instrument detected; manual intervention required')
                    ticket=str(o['order_id']); out=write(x,'DELETE',root+'/orders/'+ticket)
                    if out['state']!='ACK_ONLY': raise ValueError('Cancellation uncertain; inspect terminal')
                if stop.is_set():
                    for p in s['positions']:
                        if p.get('instrument')!=c.instrument: raise ValueError('Unrelated instrument detected; manual intervention required')
                        out=write(x,'DELETE',root+'/positions/'+str(p['position_id']))
                        if out['state']!='ACK_ONLY': raise ValueError('Closure uncertain; inspect terminal')
                # Do not automatically reissue DELETEs or declare final settlement.
                update(status='VERIFYING'); time.sleep(2)
                for _ in range(5):
                    s=snap(x); check(s,base,c)
                    if s['orders'] or (stop.is_set() and s['positions']): break
                    time.sleep(1)
                if s['orders'] or (stop.is_set() and s['positions']): raise ValueError('Remaining or late orders/positions: inspect terminal immediately')
                if stop.is_set() or not s['positions']:
                    update(status='RECONCILE',reason='Check terminal and acknowledge before starting another batch'); return
                cancel.clear(); update(status='MONITORING',stage='Monitoring account')
            time.sleep(.5)
    except Exception as e:
        # Print stack locations without credentials or arbitrary exception text.
        traceback.print_tb(e.__traceback__)
        detail=type(e).__name__
        if isinstance(e, RuntimeError) and re.fullmatch(r'HTTP \d{3} - Exness error code: (?:\d{1,8}|Unavailable)',str(e)):
            detail=str(e)
        print('V7 worker failure:',detail,flush=True)
        update(status='RECOVERY_REQUIRED' if file.exists() else 'ERROR',reason=detail+' — check Exness and terminal immediately')

@app.get('/',response_class=HTMLResponse)
def home(): return Path(__file__).with_name('index_v7.html').read_text(encoding='utf8')
@app.get('/status')
def status():
    with lock: return json.loads(json.dumps(state))
@app.post('/preview')
def preview(c:Config,req:Request):
    guard(req)
    try:
        x=connect(); d=instrument_data(c,x); return {'quote':d['quote'],'orders':validated_plan(c,d['quote'],x,d['conditions']),'instrument':c.instrument,'point_digits':d['conditions']['point_digits']}
    except ValueError as e: raise HTTPException(400,str(e))
    except Exception: raise HTTPException(502,'Quote or connection failed')
@app.post('/place')
def place(c:Config,req:Request):
    guard(req)
    with lock:
        if state['status'] not in ('IDLE','ERROR') or file.exists(): raise HTTPException(409,'Existing batch or recovery required')
        if not c.confirm: raise HTTPException(400,'Confirmation required')
        stop.clear(); cancel.clear(); state.clear(); state.update(status='STARTING',instrument=c.instrument)
    Thread(target=worker,args=(c,),daemon=True).start(); return {'status':'STARTING'}
@app.post('/close')
def close(req:Request):
    guard(req); stop.set(); return {'requested':True}
@app.post('/cancel')
def cancel_all(req:Request):
    guard(req); cancel.set(); return {'requested':True}
@app.post('/reconcile')
def reconcile(req:Request):
    guard(req)
    with lock:
        if state['status'] not in ('RECONCILE','RECOVERY_REQUIRED','ERROR'): raise HTTPException(409,'Batch still running')
        if not clean(snap(connect())): raise HTTPException(409,'Account not empty; manually close/cancel first')
        file.unlink(missing_ok=True); state.clear(); state.update(status='IDLE')
    return {'status':'IDLE'}
# Cloud dashboard security
import secrets
from fastapi.responses import JSONResponse

@app.middleware("http")
async def dashboard_security(request, call_next):
    import base64

    username = os.getenv("APP_USERNAME")
    password = os.getenv("APP_PASSWORD")

    if not username or not password:
        return JSONResponse(
            {"detail": "Dashboard security not configured"},
            status_code=503
        )

    auth = request.headers.get("authorization", "")
    valid = False

    if auth.startswith("Basic "):
        try:
            supplied = base64.b64decode(
                auth[6:], validate=True
            )
            expected = f"{username}:{password}".encode()
            valid = secrets.compare_digest(supplied, expected)
        except Exception:
            pass

    if not valid:
        return JSONResponse(
            {"detail": "Login required"},
            status_code=401,
            headers={"WWW-Authenticate": 'Basic realm="Trading Dashboard"'}
        )

    response = await call_next(request)
    response.headers["Cache-Control"] = "no-store"
    return response


def guard(req):
    origin = os.getenv("APP_ORIGIN", "").rstrip("/")
    if not origin.startswith("https://"):
        raise HTTPException(503, "Secure domain not configured")

    if req.headers.get("origin") != origin:
        raise HTTPException(403, "Unauthorized origin")
)
    distance: Decimal = Field(gt=0, le=100000000)
    spacing: Decimal = Field(gt=0, le=100000000)
    mode:Literal["auto","manual"]="auto"
    buy_start:Decimal|None=None
    sell_start:Decimal|None=None
    sl:Decimal=Field(gt=0,le=10000)
    tp:Decimal=Field(gt=0,le=10000)

def plan(c,q):
    if c.mode=='auto': return automatic_plan(c,q)
    ask=Decimal(str(q['ask'])); bid=Decimal(str(q['bid']))
    if c.buy_start is None or c.sell_start is None: raise ValueError('Enter both manual prices')
    if c.buy_start<=ask or not 0<c.sell_start<bid: raise ValueError('Buy must exceed ask; sell must be below bid')
    from decimal import ROUND_HALF_UP
    rows=[]
    for i in range(c.count):
        for side,price in [('buy',c.buy_start+i*c.spacing),('sell',c.sell_start-i*c.spacing)]:
            price=price.quantize(Decimal('.01'),rounding=ROUND_HALF_UP)
            if price<=0 or (side=='buy' and price<=ask) or (side=='sell' and price>=bid): raise ValueError('Invalid manual stop price')
            rows.append(dict(instrument='BTCUSDT',side=side,type='stop',volume=str(lot_size(i,c.multiplier)),price=str(price)))
    return rows

def validated_plan(c,q,x):
    rows=plan(c,q)
    a,k,p,h=x
    pace("configuration",.6)
    conditions=t.get_json(h,f"/v1/configuration/accounts/{a}/instruments/BTCUSDT/conditions",k,p)
    validate_volumes(rows,conditions)
    return rows

def guard(req):
    if req.headers.get('origin') not in ('http://127.0.0.1:8003','http://localhost:8003'): raise HTTPException(403,'Local browser only')
# Single-process shared pacing; no automatic retry of trade writes.
connection_lock=Lock(); cached_connection=None; discovery_after=0
pace_lock=Lock(); next_request={}; global_next=0

def pace(kind, interval):
    global global_next
    with pace_lock:
        now=time.monotonic()
        target=max(now,global_next,next_request.get(kind,0))
        time.sleep(max(0,target-now))
        now=time.monotonic()
        next_request[kind]=now+interval
        global_next=now+.08

def connect():
    global cached_connection, discovery_after
    with connection_lock:
        if cached_connection is not None: return cached_connection
        if time.monotonic()<discovery_after:
            raise RuntimeError('Discovery cooldown active')
        try:
            cached_connection=discover()
            return cached_connection
        except Exception:
            discovery_after=time.monotonic()+60
            raise

def write(x,method,path,data=None):
    pace('trade_write',.52)
    return raw_write(x,method,path,data)

def snap(x):
    a,k,p,h=x
    pace("snapshot",.55)
    return t.get_json(h,f'/v1/trading/accounts/{a}/snapshot',k,p)
def update(**kw):
    with lock: state.update(kw)
def clean(s): return not s['orders'] and not s['positions']
def pnl(s,base): return Decimal(s['account_state']['equity'])-base
def check(s,base,c):
    v=pnl(s,base); update(pnl=str(v),pending=len(s['orders']),positions=len(s['positions']))
    if v<=-c.sl or v>=c.tp: stop.set(); update(reason='Basket threshold reached')
    return v

def worker(c):
    try:
        update(stage='Connecting'); x=connect(); update(stage='Reading account'); s=snap(x)
        if not clean(s): raise ValueError('Account must have no orders or positions')
        base=Decimal(s['account_state']['equity']); update(stage='Reading quote',baseline=str(base)); q=stream(x,'ticks','ticks'); update(stage='Planning orders'); rows=validated_plan(c,q,x)
        estimate=sum(Decimal(r['price'])*Decimal(r['volume']) for r in rows)*Decimal('.01')
        if base<=0: raise ValueError('Account equity must be positive')
        update(estimated_margin=str(estimate),planned=len(rows))
        if file.exists(): raise ValueError('Unresolved previous batch')
        with file.open('x') as f: json.dump({'baseline':str(base),'sl':str(c.sl),'tp':str(c.tp)},f); f.flush(); os.fsync(f.fileno())
        update(status='PLACING',stage='Submitting orders',baseline=str(base),results=[],pnl='0')
        root=f'/v1/trading/accounts/{x[0]}'
        started=time.monotonic()
        for r in rows:
            check(snap(x),base,c)
            if stop.is_set() or cancel.is_set(): break
            out=write(x,'POST',root+'/orders',r)
            with lock:
                state['results'].append({**r,**out})
                state['submission_seconds']=round(time.monotonic()-started,3)
                state['acknowledged']=sum(v['state']=='ACK_ONLY' for v in state['results'])
                state['rejected']=sum(v['state']=='HTTP_ERROR_RECONCILE' and v.get('http') in (400,422) for v in state['results'])
                state['uncertain']=len(state['results'])-state['acknowledged']-state['rejected']
            if out['state']=='HTTP_ERROR_RECONCILE' and out.get('http') in (400, 422):
                update(reason='Order rejected; continuing remaining submissions')
                continue
            if out['state']!='ACK_ONLY':
                update(reason='Uncertain or systemic failure; further submissions paused. Monitoring existing trades.')
                if out.get('http')==429: time.sleep(2)
                break
        update(status='MONITORING',stage='Monitoring account')
        # Keep monitoring even if initial snapshots are empty: ACKs can arrive late.
        while True:
            try:
                s=snap(x); check(s,base,c)
            except Exception as e:
                update(status='MONITORING_DEGRADED',reason='Account monitoring unavailable; check Exness manually now. Retrying read only.')
                time.sleep(5 if 'HTTP 429' in str(e) else 2)
                continue
            if stop.is_set() or cancel.is_set():
                update(status='CLOSING' if stop.is_set() else 'CANCELLING')
                # Dedicated account only. Never touch a non-BTCUSDT instrument.
                for o in s['orders']:
                    if o.get('instrument')!=c.instrument: raise ValueError('Unrelated instrument detected; manual intervention required')
                    ticket=str(o['order_id']); out=write(x,'DELETE',root+'/orders/'+ticket)
                    if out['state']!='ACK_ONLY': raise ValueError('Cancellation uncertain; inspect terminal')
                if stop.is_set():
                    for p in s['positions']:
                        if p.get('instrument')!=c.instrument: raise ValueError('Unrelated instrument detected; manual intervention required')
                        out=write(x,'DELETE',root+'/positions/'+str(p['position_id']))
                        if out['state']!='ACK_ONLY': raise ValueError('Closure uncertain; inspect terminal')
                # Do not automatically reissue DELETEs or declare final settlement.
                update(status='VERIFYING'); time.sleep(2)
                for _ in range(5):
                    s=snap(x); check(s,base,c)
                    if s['orders'] or (stop.is_set() and s['positions']): break
                    time.sleep(1)
                if s['orders'] or (stop.is_set() and s['positions']): raise ValueError('Remaining or late orders/positions: inspect terminal immediately')
                if stop.is_set() or not s['positions']:
                    update(status='RECONCILE',reason='Check terminal and acknowledge before starting another batch'); return
                cancel.clear(); update(status='MONITORING',stage='Monitoring account')
            time.sleep(.5)
    except Exception as e:
        # Print stack locations without credentials or arbitrary exception text.
        traceback.print_tb(e.__traceback__)
        detail=type(e).__name__
        if isinstance(e, RuntimeError) and re.fullmatch(r'HTTP \d{3} - Exness error code: (?:\d{1,8}|Unavailable)',str(e)):
            detail=str(e)
        print('V7 worker failure:',detail,flush=True)
        update(status='RECOVERY_REQUIRED' if file.exists() else 'ERROR',reason=detail+' — check Exness and terminal immediately')

@app.get('/',response_class=HTMLResponse)
def home(): return Path(__file__).with_name('index_v7.html').read_text(encoding='utf8')
@app.get('/status')
def status():
    with lock: return json.loads(json.dumps(state))
@app.post('/preview')
def preview(c:Config,req:Request):
    guard(req)
    try:
        x=connect(); q=stream(x,'ticks','ticks'); return {'quote':q,'orders':validated_plan(c,q,x)}
    except ValueError as e: raise HTTPException(400,str(e))
    except Exception: raise HTTPException(502,'Quote or connection failed')
@app.post('/place')
def place(c:Config,req:Request):
    guard(req)
    with lock:
        if state['status'] not in ('IDLE','ERROR') or file.exists(): raise HTTPException(409,'Existing batch or recovery required')
        if not c.confirm: raise HTTPException(400,'Confirmation required')
        stop.clear(); cancel.clear(); state.clear(); state.update(status='STARTING')
    Thread(target=worker,args=(c,),daemon=True).start(); return {'status':'STARTING'}
@app.post('/close')
def close(req:Request):
    guard(req); stop.set(); return {'requested':True}
@app.post('/cancel')
def cancel_all(req:Request):
    guard(req); cancel.set(); return {'requested':True}
@app.post('/reconcile')
def reconcile(req:Request):
    guard(req)
    with lock:
        if state['status'] not in ('RECONCILE','RECOVERY_REQUIRED','ERROR'): raise HTTPException(409,'Batch still running')
        if not clean(snap(connect())): raise HTTPException(409,'Account not empty; manually close/cancel first')
        file.unlink(missing_ok=True); state.clear(); state.update(status='IDLE')
    return {'status':'IDLE'}
# Cloud dashboard security
import secrets
from fastapi.responses import JSONResponse

@app.middleware("http")
async def dashboard_security(request, call_next):
    import base64

    username = os.getenv("APP_USERNAME")
    password = os.getenv("APP_PASSWORD")

    if not username or not password:
        return JSONResponse(
            {"detail": "Dashboard security not configured"},
            status_code=503
        )

    auth = request.headers.get("authorization", "")
    valid = False

    if auth.startswith("Basic "):
        try:
            supplied = base64.b64decode(
                auth[6:], validate=True
            )
            expected = f"{username}:{password}".encode()
            valid = secrets.compare_digest(supplied, expected)
        except Exception:
            pass

    if not valid:
        return JSONResponse(
            {"detail": "Login required"},
            status_code=401,
            headers={"WWW-Authenticate": 'Basic realm="Trading Dashboard"'}
        )

    response = await call_next(request)
    response.headers["Cache-Control"] = "no-store"
    return response


def guard(req):
    origin = os.getenv("APP_ORIGIN", "").rstrip("/")
    if not origin.startswith("https://"):
        raise HTTPException(503, "Secure domain not configured")

    if req.headers.get("origin") != origin:
        raise HTTPException(403, "Unauthorized origin")
