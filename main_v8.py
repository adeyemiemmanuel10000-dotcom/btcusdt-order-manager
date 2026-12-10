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
