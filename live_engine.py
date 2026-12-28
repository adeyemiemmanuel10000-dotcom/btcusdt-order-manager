from basket_cleanup import settle
import fast_submission as fast
import fast_cleanup
from order_schedule import ScheduleAborted
import os, time, json, re, traceback, uuid, urllib.request, urllib.error
from pathlib import Path
from decimal import Decimal
from threading import Lock, Event, Thread
import main_v7 as demo
import trader_diagnostic as t
from fastapi import HTTPException
from pydantic import BaseModel
lock=Lock(); journal_lock=Lock(); stop=Event(); cancel=Event()
folder=Path(os.getenv('APP_DATA_DIR','/data'))
file=folder/'v8_live_active.json'; journal=folder/'v8_live_journal.jsonl'
state={'status':'RECOVERY_REQUIRED' if file.exists() else 'IDLE'}
def enabled(): return os.getenv('ENABLE_LIVE_TRADING')=='YES'
def connect():
    from main_v8 import selected_connection, live_lock
    with live_lock: return selected_connection('live')
def inspect(c):
    from main_v8 import inspect_instrument
    return inspect_instrument(c, None, internal=True)
def plan(c,q,conditions):
    from main_v8 import preview_rows
    rows=preview_rows(c,q,conditions)
    lo=Decimal(str(conditions['volume_min'])); hi=Decimal(str(conditions['volume_max'])); step=Decimal(str(conditions['volume_step']))
    if not (0<lo<=hi and step>0): raise ValueError('Invalid volume conditions')
    for r in rows:
        vol=Decimal(r['volume'])
        if not lo<=vol<=hi or (vol-lo)%step: raise ValueError('Volume not supported by instrument')
    return [dict(instrument=c.instrument,side='buy' if r['side']=='Buy Stop' else 'sell',type='stop',price=r['price'],volume=r['volume']) for r in rows]
snap=demo.snap
def write(c,method,path,data=None,timing=None,*,before_send=None,cleanup=False):
    if cleanup:
        prefix=f'/v1/trading/accounts/{c[0]}/orders/'
        if method!='DELETE' or timing or before_send is None or not path.startswith(prefix) or not path[len(prefix):].isdigit():
            raise ValueError('Invalid pending cancellation target')
    if timing: timing.wait_until_due(stop,cancel)
    if before_send is None: demo.pace('trade_write',.52)
    if timing and before_send is None:
        if not enabled(): raise ValueError('Live execution locked')
        timing.before_submit(stop,cancel)
    a,k,p,h=c; body=json.dumps(data,separators=(',',':')).encode() if data is not None else b''
    i='live-'+uuid.uuid4().hex; ts=int(t.time.time()*1000)
    payload=json.dumps(dict(api_key=k,idempotency_key=i,timestamp=ts,sign_version=1,method=method,path=path,body_hash=t.b64url(t.hashlib.sha256(body).digest())),separators=(',',':')).encode()
    headers={'EXN-API-KEY':k,'EXN-IDEMPOTENCY-KEY':i,'EXN-TIMESTAMP':str(ts),'EXN-SIGN-VERSION':'1','EXN-DATA':t.b64url(payload),'EXN-SIGN':t.b64url(p.sign(payload)),'Content-Type':'application/json'}
    def record(x):
        with journal_lock, journal.open('a',encoding='utf8') as f: f.write(json.dumps(x)+'\n'); f.flush(); os.fsync(f.fileno())
    record({'reference':i,'method':method,'data':data,'state':'SUBMITTING'})
    if before_send is not None:
        try:
            if not cleanup and not enabled(): raise fast.SubmissionAborted()
            before_send()
            if timing: timing.before_submit(stop,cancel)
            elif not cleanup and (stop.is_set() or cancel.is_set()): raise fast.SubmissionAborted()
        except Exception:
            record({'reference':i,'state':'NOT_SUBMITTED'}); raise
    try:
        q=urllib.request.Request(h+path,data=body if data is not None else None,headers=headers,method=method)
        with urllib.request.build_opener(t.NoRedirect).open(q,timeout=fast.WRITE_TIMEOUT if before_send is not None else 20) as res:
            r=json.loads(res.read() or b'{}'); out={'state':'ACK_ONLY','http':res.status,'operation':r.get('operation_id'),'reference':i}
    except urllib.error.HTTPError as e: out={'state':'HTTP_ERROR_RECONCILE','http':e.code,'reference':i}
    except Exception: out={'state':'UNKNOWN_RECONCILE','reference':i}
    record(out); return out

def cancel_pending_fast(x,path,gate):
    return write(x,'DELETE',path,before_send=gate,cleanup=True)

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
        d=inspect(c); update(stage='Planning orders'); rows=plan(c,d['quote'],d['conditions'])
        estimate=None
        if base<=0: raise ValueError('Account equity must be positive')
        update(planned=len(rows))
        if file.exists(): raise ValueError('Unresolved previous batch')
        with file.open('x') as f: json.dump({'baseline':str(base),'sl':str(c.sl),'tp':str(c.tp),'instrument':c.instrument,'account_id':x[0]},f); f.flush(); os.fsync(f.fileno())
        marker_created=True
        update(status='PLACING',stage='Submitting orders',baseline=str(base),results=[],pnl='0')
        root=f'/v1/trading/accounts/{x[0]}'
        if fast.enabled('live'):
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
                if fast_cleanup.enabled('live'):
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
        print('Live worker failure:',detail,flush=True)
        update(status='RECOVERY_REQUIRED' if file.exists() else 'ERROR',reason=detail+' — check Exness and terminal immediately')


def status():
    with lock: return {**json.loads(json.dumps(state)), 'enabled':enabled(), 'submission_mode':'fast' if fast.enabled('live') else 'legacy', 'cancellation_mode':'fast' if fast_cleanup.enabled('live') else 'legacy'}
def start(c,timing=None):
    if not enabled(): raise HTTPException(403,'Live execution locked')
    if not c.confirm: raise HTTPException(400,'Explicit confirmation required')
    with lock:
        if state['status'] not in ('IDLE','ERROR') or file.exists(): raise HTTPException(409,'Existing basket or recovery required')
        if not folder.is_dir(): raise HTTPException(503,'Persistent storage unavailable')
        stop.clear(); cancel.clear(); state.clear(); state.update(status='STARTING',instrument=c.instrument)
    Thread(target=worker,args=(c,timing) if timing else (c,),daemon=True).start()
    return {'status':'STARTING'}
def command(action):
    with lock:
        if state['status'] not in ('STARTING','PLACING','MONITORING','MONITORING_DEGRADED','CANCELLING','CLOSING','VERIFYING'): raise HTTPException(409,'No active worker; use Exness terminal if necessary')
        (stop if action=='close' else cancel).set()
    return {'status':'Requested'}
def reconcile():
    with lock:
        if state['status'] not in ('RECONCILE','RECOVERY_REQUIRED','ERROR'): raise HTTPException(409,'Basket still running')
        x=connect()
        if file.exists() and json.loads(file.read_text()).get('account_id')!=x[0]: raise HTTPException(409,'Recovery account mismatch')
        if not clean(snap(x)): raise HTTPException(409,'Account not empty; use Exness terminal first')
        file.unlink(missing_ok=True); state.clear(); state.update(status='IDLE')
    return {'status':'IDLE'}


