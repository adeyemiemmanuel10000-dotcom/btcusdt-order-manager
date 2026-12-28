from lot_sizing import MAX_ORDERS_PER_SIDE, Multiplier, lot_size, validate_volumes
from pathlib import Path
from decimal import Decimal, ROUND_HALF_UP
from threading import Lock
import json, uuid, urllib.request, urllib.error
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field
import trader_diagnostic as t
import websocket
app=FastAPI(title='BTCUSDT Demo V3')
lock=Lock()
journal_lock=Lock()
log=Path(__file__).with_name('demo_v3_journal.jsonl')

def connect():
    a=t.required_env('EXN_ACCOUNT_ID'); k=t.required_env('EXN_API_KEY'); p=t.load_signing_key(t.required_env('EXN_PRIVATE_KEY'))
    d=t.get_json(t.base_url(t.required_env('EXN_DISCOVERY_BASE_URL')), '/v1/trading/access-point?account_id='+a,k,p)
    h=t.base_url(d['access_point'])
    if t.get_json(h,'/v1/configuration/accounts/'+a+'/account',k,p).get('is_demo') is not True: raise ValueError('Demo account required')
    return a,k,p,h

def stream(c,kind,event):
    a,k,p,h=c; path=f'/v1/server-events/accounts/{a}/ws/{kind}'
    w=websocket.create_connection(h.replace('https://','wss://',1)+path,header=t.signed_get_headers(k,p,path),timeout=10)
    try:
        sub={'event':event}
        if kind=='ticks': sub['instruments']=['BTCUSDT']
        w.send(json.dumps({'id':'v3','subscribe':sub}))
        for _ in range(20):
            r=json.loads(w.recv())
            if kind=='ticks' and r.get('instrument')=='BTCUSDT' and 'bid' in r and 'ask' in r: return r
            if event=='account_state' and 'account_state' in r.get('payload',{}): return r['payload']['account_state']
        raise ValueError('No matching stream message')
    finally: w.close()

def write(c,method,path,data=None,*,before_send=None,timeout=20):
    a,k,p,h=c; body=json.dumps(data,separators=(',',':')).encode() if data is not None else b''
    i='demo-'+uuid.uuid4().hex; ts=int(t.time.time()*1000)
    payload=json.dumps(dict(api_key=k,idempotency_key=i,timestamp=ts,sign_version=1,method=method,path=path,body_hash=t.b64url(t.hashlib.sha256(body).digest())),separators=(',',':')).encode()
    headers={'EXN-API-KEY':k,'EXN-IDEMPOTENCY-KEY':i,'EXN-TIMESTAMP':str(ts),'EXN-SIGN-VERSION':'1','EXN-DATA':t.b64url(payload),'EXN-SIGN':t.b64url(p.sign(payload)),'Content-Type':'application/json'}
    def record(x):
        with journal_lock, log.open('a',encoding='utf8') as f: f.write(json.dumps(x)+'\n'); f.flush()
    record({'reference':i,'method':method,'data':data,'state':'SUBMITTING'})
    if before_send is not None:
        try: before_send()
        except Exception:
            record({'reference':i,'state':'NOT_SUBMITTED'}); raise
    try:
        q=urllib.request.Request(h+path,data=body if data is not None else None,headers=headers,method=method)
        with urllib.request.build_opener(t.NoRedirect).open(q,timeout=timeout) as res:
            r=json.loads(res.read() or b'{}'); out={'state':'ACK_ONLY','http':res.status,'operation':r.get('operation_id'),'reference':i}
    except urllib.error.HTTPError as e: out={'state':'HTTP_ERROR_RECONCILE','http':e.code,'reference':i}
    except Exception: out={'state':'UNKNOWN_RECONCILE','reference':i}
    record(out); return out

class Config(BaseModel):
    multiplier: Multiplier = 1
    distance: Decimal=Field(ge=10,le=10000)
    spacing: Decimal=Field(ge=Decimal('.01'),le=1000)
    count:int=Field(ge=1,le=MAX_ORDERS_PER_SIDE)
    confirm:bool=False
    reconciled:bool=False

def plan(c,q):
    rows=[]
    for i in range(c.count):
        v=lot_size(i,c.multiplier)
        for side,price in [('buy',Decimal(str(q['ask']))+c.distance+i*c.spacing),('sell',Decimal(str(q['bid']))-c.distance-i*c.spacing)]:
            price=price.quantize(Decimal('.01'),rounding=ROUND_HALF_UP)
            if price<=0: raise ValueError('Invalid price')
            rows.append(dict(instrument='BTCUSDT',side=side,type='stop',volume=str(v),price=str(price)))
    return rows

def guard(req):
    if req.headers.get('origin') not in ('http://127.0.0.1:8002','http://localhost:8002'): raise HTTPException(403,'Local browser only')

@app.get('/',response_class=HTMLResponse)
def home(): return Path(__file__).with_name('index_v3.html').read_text(encoding='utf8')
@app.post('/quote')
def quote(req:Request):
    guard(req)
    try: return stream(connect(),'ticks','ticks')
    except Exception: raise HTTPException(502,'Demo connection or quote failed')
@app.post('/preview')
def preview(c:Config,req:Request):
    guard(req)
    try:
        x=connect(); q=stream(x,'ticks','ticks'); rows=plan(c,q); return {'quote':q,'orders':rows}
    except Exception: raise HTTPException(502,'Preview failed')
@app.post('/place')
def place(c:Config,req:Request):
    guard(req)
    if not c.confirm or not c.reconciled: raise HTTPException(400,'Confirmation required')
    if not lock.acquire(False): raise HTTPException(409,'Request already running')
    try:
        x=connect(); q=stream(x,'ticks','ticks'); state=stream(x,'events','account_state'); rows=plan(c,q)
        free=Decimal(state['equity'])-Decimal(state['used_margin']); estimate=sum(Decimal(r['price'])*Decimal(r['volume']) for r in rows)*Decimal('.01')
        if free<=0 or estimate*2>free: raise HTTPException(400,'Conservative estimated margin check failed')
        results=[]
        for r in rows:
            out=write(x,'POST',f'/v1/trading/accounts/{x[0]}/orders',r); results.append({**r,**out})
            if out['state']!='ACK_ONLY': break
        return {'results':results,'planned':len(rows),'warning':'ACK is not final placement. Reconcile in terminal before retrying.'}
    except HTTPException: raise
    except Exception: raise HTTPException(502,'Failed; inspect terminal and journal before retrying')
    finally: lock.release()
class Cancel(BaseModel):
    ticket:str=Field(pattern=r'^[0-9]{1,24}$')
    confirm:bool=False
@app.post('/cancel')
def cancel(c:Cancel,req:Request):
    guard(req)
    if not c.confirm: raise HTTPException(400,'Confirmation required')
    if not lock.acquire(False): raise HTTPException(409,'Request already running')
    try:
        x=connect(); return write(x,'DELETE',f'/v1/trading/accounts/{x[0]}/orders/{c.ticket}')
    except Exception: raise HTTPException(502,'Cancellation outcome uncertain; check terminal')
    finally: lock.release()
