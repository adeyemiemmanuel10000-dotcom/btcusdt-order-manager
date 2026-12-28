from basket_cleanup import settle
import fast_submission as fast
import fast_cleanup
from order_schedule import ScheduleAborted
from lot_sizing import Multiplier, calculate_lot, validate_volumes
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
    distance: Decimal | None = Field(default=None, gt=0, le=100000000)
    spacing: Decimal = Field(gt=0, le=100000000)
    mode:Literal["auto","manual"]="auto"
    lot_mode: Literal["normal","sniper"] = "normal"
    sniper_level: int = Field(default=1, ge=1, le=20, strict=True)
    buy_start:Decimal|None=None
    sell_start:Decimal|None=None
    sl:Decimal=Field(gt=0,le=10000)
    tp:Decimal=Field(gt=0,le=10000)

def selected_plan(c):
    from main_v8 import Selection, inspect_instrument, preview_rows
    d=inspect_instrument(Selection(account='demo',instrument=c.instrument),None,internal=True)
    rows=preview_rows(c,d['quote'],d['conditions'])
    return d['quote'], [dict(instrument=c.instrument,side='buy' if r['side']=='Buy Stop' else 'sell',type='stop',price=r['price'],volume=r['volume']) for r in rows]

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

def write(x,method,path,data=None,timing=None,*,before_send=None):
    if before_send is not None:
        if timing: timing.wait_until_due(stop,cancel)
        def gate():
            before_send()
            if timing: timing.before_submit(stop,cancel)
            elif stop.is_set() or cancel.is_set(): raise fast.SubmissionAborted()
        return raw_write(x,method,path,data,before_send=gate,timeout=fast.WRITE_TIMEOUT)
    if timing: timing.wait_until_due(stop,cancel)
    pace('trade_write',.52)
    if timing: timing.before_submit(stop,cancel)
    return raw_write(x,method,path,data)

def cancel_pending_fast(x,path,gate):
    prefix=f'/v1/trading/accounts/{x[0]}/orders/'
    if not path.startswith(prefix) or not path[len(prefix):].isdigit():
        raise ValueError('Invalid pending cancellation target')
    return raw_write(x,'DELETE',path,before_send=gate,timeout=fast.WRITE_TIMEOUT)

def snap(x,*,timeout=20):
    a,k,p,h=x
    pace("snapshot",.55)
    return t.get_json(h,f'/v1/trading/accounts/{a}/snapshot',k,p,timeout=timeout)
def update(**kw):
    with lock: state.update(kw)
def clean(s): return not s['orders'] and not s['positions']
def pnl(s,base): return Decimal(s['account_state']['equity'])-base
def check(s,base,c):
    v=pnl(s,base); update(pnl=str(v),pending=len(s['orders']),positions=len(s['positions']))
    if v<=-c.sl or v>=c.tp: stop.set(); update(reason='Basket threshold reached')
    return v

def worker(c, timing=None):
    marker_created=False
    try:
        update(stage='Connecting'); x=connect(); update(stage='Reading account'); s=snap(x)
        if not clean(s): raise ValueError('Account must have no orders or positions')
        base=Decimal(s['account_state']['equity']); update(stage='Reading quote',baseline=str(base))
        if timing: timing.before_quote(stop,cancel)
        q,rows=selected_plan(c)
        estimate=None
        if base<=0: raise ValueError('Account equity must be positive')
        update(estimated_margin=estimate,planned=len(rows),instrument=c.instrument)
        if file.exists(): raise ValueError('Unresolved previous batch')
        with file.open('x') as f: json.dump({'baseline':str(base),'sl':str(c.sl),'tp':str(c.tp),'instrument':c.instrument,'account_id':x[0]},f); f.flush(); os.fsync(f.fileno())
        marker_created=True
        update(status='PLACING',stage='Submitting orders',baseline=str(base),results=[],pnl='0')
        root=f'/v1/trading/accounts/{x[0]}'
        if fast.enabled('demo'):
            def validate(snapshot, first):
                if any(r.get('instrument') != c.instrument for r in snapshot['orders']+snapshot['positions']):
                    raise ValueError('Unrelated instrument detected; manual intervention required')
                check(snapshot,base,c)
                if first and not clean(snapshot): raise ValueError('Account must still be empty')
            def record(results,seconds):
                update(results=results,submission_seconds=seconds,
                       acknowledged=sum(v['state']=='ACK_ONLY' for v in results),
                       rejected=sum(v['state']=='HTTP_ERROR_RECONCILE' and v.get('http') in (400,422) for v in results),
                       uncertain=sum(v['state']!='ACK_ONLY' and not (v['state']=='HTTP_ERROR_RECONCILE' and v.get('http') in (400,422)) for v in results))
            fast.dispatch(rows, snapshot=lambda: snap(x,timeout=fast.SNAPSHOT_TIMEOUT), validate=validate,
                          send=lambda r,gate,t: write(x,'POST',root+'/orders',r,timing=t,before_send=gate),
                          record=record,update=update,stop=stop,cancel=cancel,timing=timing)
        else:
            started=time.monotonic()
            for r in rows:
                snapshot=snap(x)
                if any(r.get('instrument') != c.instrument for r in snapshot['orders']+snapshot['positions']):
                    raise ValueError('Unrelated instrument detected; manual intervention required')
                check(snapshot,base,c)
                if timing and not timing.dispatched:
                    if not clean(snapshot): raise ValueError('Account must still be empty')
                    out=write(x,'POST',root+'/orders',r,timing=timing)
                    started=timing.started_monotonic
                else:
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
                update(status='VERIFYING')
                if fast_cleanup.enabled('demo'):
                    s=fast_cleanup.settle_fast(lambda: snap(x,timeout=fast.SNAPSHOT_TIMEOUT),
                         lambda method,path: write(x,method,path),
                         lambda path,gate: cancel_pending_fast(x,path,gate),
                         root, c.instrument, stop, lambda snapshot: check(snapshot,base,c),update=update)
                else:
                    s=settle(lambda: snap(x), lambda method,path: write(x,method,path),
                             root, c.instrument, stop, lambda snapshot: check(snapshot,base,c))
                if stop.is_set() or not s['positions']:
                    update(status='RECONCILE',reason='Check terminal and acknowledge before starting another batch'); return
                cancel.clear(); update(status='MONITORING',stage='Monitoring account')
            time.sleep(.5)
    except ScheduleAborted:
        if marker_created: file.unlink(missing_ok=True)
        with lock:
            state.clear(); state.update(status='IDLE',reason='Schedule ended before submission')
    except Exception as e:
        if timing and not timing.dispatched:
            timing.fail('Preparation failed; no scheduled order submitted')
            if marker_created: file.unlink(missing_ok=True)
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
    with lock: return {**json.loads(json.dumps(state)), 'submission_mode':'fast' if fast.enabled('demo') else 'legacy', 'cancellation_mode':'fast' if fast_cleanup.enabled('demo') else 'legacy'}
@app.post('/preview')
def preview(c:Config,req:Request):
    guard(req)
    try:
        q,rows=selected_plan(c); return {'quote':q,'orders':rows}
    except ValueError as e: raise HTTPException(400,str(e))
    except Exception: raise HTTPException(502,'Quote or connection failed')
@app.post('/place')
def place(c:Config,req:Request):
    guard(req)
    return start(c)

def start(c,timing=None):
    with lock:
        if state['status'] not in ('IDLE','ERROR') or file.exists(): raise HTTPException(409,'Existing batch or recovery required')
        if not c.confirm: raise HTTPException(400,'Confirmation required')
        stop.clear(); cancel.clear(); state.clear(); state.update(status='STARTING',instrument=c.instrument)
    Thread(target=worker,args=(c,timing) if timing else (c,),daemon=True).start(); return {'status':'STARTING'}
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
from fastapi.responses import JSONResponse, RedirectResponse
from starlette.concurrency import run_in_threadpool
import phone_auth
phone_auth.install(app)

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

    # The original password path is unchanged. Only exact phone login routes
    # are public, and passkey enrolment/revocation always requires Basic auth.
    if not valid and not phone_auth.basic_only(request):
        if phone_auth.public_route(request):
            valid = True
        else:
            valid = await run_in_threadpool(phone_auth.session_valid, request, username)

    if not valid:
        if phone_auth.mobile_destination(request):
            return RedirectResponse("/phone-login?next="+request.url.path, status_code=303,
                                    headers={"Cache-Control":"no-store"})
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



