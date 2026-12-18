from lot_sizing import Multiplier, lot_size, validate_volumes
from main_v3 import connect as discover, write as raw_write, Config as BaseConfig
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse
from pydantic import Field
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
from pathlib import Path
from threading import Thread, Lock, Event
import time, json, os, traceback, re
from typing import Literal
from fastapi import HTTPException
import trader_diagnostic as t
app=FastAPI(title='Demo basket V7')
lock=Lock(); stop=Event(); cancel=Event()
file = Path(os.getenv("APP_DATA_DIR", str(Path(__file__).parent))) / "v4_active.json"
state={'status':'RECOVERY_REQUIRED' if file.exists() else 'IDLE'}
class Config(BaseConfig):
    instrument: str = Field(default="BTCUSDT", pattern=r"^[A-Za-z0-9_.-]{1,40}$")
    mode: Literal["auto","manual"] = "auto"
    lot_mode: Literal["normal","sniper"] = "normal"
    sniper_level: int = Field(default=1, ge=1, le=20, strict=True)
    distance: Decimal | None = Field(default=None, gt=0, le=100000000)
    spacing: Decimal = Field(gt=0, le=100000000)
    buy_start: Decimal | None = Field(default=None, gt=0, le=100000000)
    sell_start: Decimal | None = Field(default=None, gt=0, le=100000000)
    sl: Decimal = Field(gt=0, le=10000)
    tp: Decimal = Field(gt=0, le=10000)

def plan(c, q, conditions):
    if not q or q.get("instrument") != c.instrument:
        raise ValueError("No matching quote available")
    if not isinstance(conditions, dict) or conditions.get("instrument") != c.instrument:
        raise ValueError("No matching instrument conditions")
    if conditions.get("trade_mode") == "trading_disabled":
        raise ValueError("Trading disabled for instrument")
    digits = int(conditions["point_digits"])
    if not 0 <= digits <= 10:
        raise ValueError("Unsupported price precision")
    unit = Decimal(1).scaleb(-digits)
    bid, ask = (Decimal(str(q[k])) for k in ("bid", "ask"))
    if not bid.is_finite() or not ask.is_finite() or not 0 < bid <= ask:
        raise ValueError("Invalid quote")
    if c.spacing < unit:
        raise ValueError("Spacing must be at least one price point")
    if c.mode == "auto":
        if c.distance is None or c.distance < unit:
            raise ValueError("Distance must be at least one price point")
        buy, sell = ask+c.distance, bid-c.distance
    else:
        buy, sell = c.buy_start, c.sell_start
        if buy is None or sell is None or buy <= ask or not 0 < sell < bid:
            raise ValueError("Buy Stop must be above Ask and Sell Stop below Bid")
    rows = []
    for i in range(c.count):
        volume = Decimal("0.10") * c.sniper_level if c.lot_mode == "sniper" else lot_size(i,c.multiplier)
        for side,price,rounding in (("buy",buy+i*c.spacing,ROUND_CEILING),("sell",sell-i*c.spacing,ROUND_FLOOR)):
            price = price.quantize(unit,rounding=rounding)
            if price <= 0 or (side=="buy" and price<=ask) or (side=="sell" and price>=bid):
                raise ValueError("Invalid stop price")
            rows.append(dict(instrument=c.instrument,side=side,type="stop",volume=str(volume),price=str(price)))
    validate_volumes(rows,conditions)
    return rows

def selected_plan(c):
    # Existing read-only symbol discovery/quote path, explicitly demo only.
    from main_v8 import Selection, inspect_instrument
    d = inspect_instrument(Selection(account="demo",instrument=c.instrument),None,internal=True)
    return d["quote"], plan(c,d["quote"],d["conditions"])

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
        base=Decimal(s['account_state']['equity']); update(stage='Reading quote',baseline=str(base)); q,rows=selected_plan(c); update(stage='Planning orders')
        estimate=None  # Contract sizes and margins vary by instrument.
        if base<=0: raise ValueError('Account equity must be positive')
        update(estimated_margin=estimate,planned=len(rows),instrument=c.instrument)
        if file.exists(): raise ValueError('Unresolved previous batch')
        with file.open('x') as f: json.dump({'baseline':str(base),'sl':str(c.sl),'tp':str(c.tp),'instrument':c.instrument},f); f.flush(); os.fsync(f.fileno())
        update(status='PLACING',stage='Submitting orders',baseline=str(base),results=[],pnl='0')
        root=f'/v1/trading/accounts/{x[0]}'
        started=time.monotonic()
        for r in rows:
            snapshot=snap(x)
            if any(r.get('instrument') != c.instrument for r in snapshot['orders']+snapshot['positions']):
                raise ValueError('Unrelated instrument detected; manual intervention required')
            check(snapshot,base,c)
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
                # Prioritize open exposure, then cancel pending orders.
                attempted = set()
                quiet = 0
                for _ in range(60):
                    check(s,base,c)
                    if any(r.get('instrument') != c.instrument for r in s['orders']+s['positions']):
                        raise ValueError('Unrelated instrument detected; manual intervention required')
                    positions = [('positions',str(p['position_id'])) for p in s['positions']] if stop.is_set() else []
                    orders = [('orders',str(o['order_id'])) for o in s['orders']]
                    targets = positions + orders
                    fresh = [target for target in targets if target not in attempted]
                    if fresh:
                        quiet = 0
                        kind,ticket = fresh[0]
                        attempted.add((kind,ticket))
                        out = write(x,'DELETE',root+'/'+kind+'/'+ticket)
                        if out['state']!='ACK_ONLY':
                            raise ValueError('Exit write uncertain; inspect terminal immediately')
                    elif targets:
                        quiet = 0
                        time.sleep(.5)
                    else:
                        quiet += 1
                        if quiet >= 5: break
                        time.sleep(.5)
                    s = snap(x)
                else:
                    raise ValueError('Remaining exposure; inspect terminal immediately')
                update(status='VERIFYING')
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
        q,rows=selected_plan(c); return {'instrument':c.instrument,'quote':q,'orders':rows,'sl':str(c.sl),'tp':str(c.tp),'lot_mode':c.lot_mode}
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

