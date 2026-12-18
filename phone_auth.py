"""Optional platform-passkey sign-in, separate from the TOM trading engine.

Existing HTTP Basic authentication remains the only way to enrol/revoke a
passkey. WebAuthn verification uses a maintained library and server-side
single-use challenges. Only public keys and hashed session tokens are stored.
"""
import hashlib
import json
import os
import secrets
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path
from threading import Lock
from urllib.parse import urlsplit

from fastapi import HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from webauthn import (generate_authentication_options, generate_registration_options,
                      options_to_json, verify_authentication_response, verify_registration_response)
from webauthn.helpers import base64url_to_bytes
from webauthn.helpers.structs import (AuthenticatorAttachment, AuthenticatorSelectionCriteria,
                                     PublicKeyCredentialDescriptor, ResidentKeyRequirement,
                                     UserVerificationRequirement)

SESSION_COOKIE = '__Host-tom_phone'
CHALLENGE_COOKIE = '__Host-tom_phone_challenge'
SESSION_AGE = 8 * 60 * 60
CHALLENGE_AGE = 180
MAX_CHALLENGES = 128
MAX_CREDENTIALS = 10
MAX_BODY = 64 * 1024
_challenges = {}
_challenge_lock = Lock()
PUBLIC = {('GET','/phone-login'), ('POST','/phone/login/options'),
          ('POST','/phone/login/verify'), ('POST','/phone/logout')}
BASIC_ONLY = {('GET','/phone-setup'), ('GET','/phone-password'),
              ('POST','/phone/register/options'), ('POST','/phone/register/verify'),
              ('POST','/phone/register/revoke')}
DESTINATIONS = {'/', '/demo', '/live'}

def public_route(req):
    return (req.method, req.url.path) in PUBLIC

def basic_only(req):
    return (req.method, req.url.path) in BASIC_ONLY

def mobile_destination(req):
    # User-agent only selects a login page; never authenticates anyone.
    return req.method == 'GET' and req.url.path in DESTINATIONS and any(
        x in req.headers.get('user-agent','').lower() for x in ('android','iphone','ipad','ipod'))

def destination(value):
    return value if value in DESTINATIONS else '/'

def _origin():
    v = os.getenv('APP_ORIGIN','').rstrip('/')
    u = urlsplit(v)
    if u.scheme != 'https' or not u.hostname or u.username or u.password or u.path or u.query or u.fragment:
        raise HTTPException(503,'Secure phone login is not configured')
    return v, u.hostname

def _guard(req):
    origin, rp = _origin()
    if req.headers.get('origin') != origin:
        raise HTTPException(403,'Unauthorized origin')
    return origin, rp

def _owner():
    username = os.getenv('APP_USERNAME')
    if not username or not os.getenv('APP_PASSWORD'):
        raise HTTPException(503,'Dashboard security not configured')
    return username

def _digest(value):
    return hashlib.sha256(value.encode('ascii')).digest()

@contextmanager
def _db():
    folder = Path(os.getenv('APP_DATA_DIR','/data'))
    if not folder.is_dir():
        raise OSError('Persistent passkey storage unavailable')
    path = folder / 'tom_phone_auth.sqlite3'
    # A separate database on the existing persistent mount, not the trade journal.
    conn = sqlite3.connect(path, timeout=5)
    try:
        os.chmod(path,0o600)
        conn.execute('PRAGMA foreign_keys=ON')
        conn.execute('CREATE TABLE IF NOT EXISTS owners (owner TEXT PRIMARY KEY, handle BLOB NOT NULL)')
        conn.execute('CREATE TABLE IF NOT EXISTS credentials (id BLOB PRIMARY KEY, owner TEXT NOT NULL, public_key BLOB NOT NULL, sign_count INTEGER NOT NULL, FOREIGN KEY(owner) REFERENCES owners(owner) ON DELETE CASCADE)')
        conn.execute('CREATE TABLE IF NOT EXISTS sessions (token_hash BLOB PRIMARY KEY, owner TEXT NOT NULL, credential_id BLOB NOT NULL, expires INTEGER NOT NULL, FOREIGN KEY(credential_id) REFERENCES credentials(id) ON DELETE CASCADE)')
        conn.commit()
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

def session_valid(req, owner):
    token = req.cookies.get(SESSION_COOKIE,'')
    if len(token) != 43 or not token.isascii():
        return False
    try:
        with _db() as db:
            return db.execute('SELECT 1 FROM sessions WHERE token_hash=? AND owner=? AND expires>?',(_digest(token),owner,int(time.time()))).fetchone() is not None
    except (OSError, sqlite3.Error, ValueError):
        # Password authentication still works even if passkey storage is unavailable.
        return False

def _start_challenge(request, response, kind, owner, challenge):
    token = secrets.token_urlsafe(32)
    key = _digest(token)
    with _challenge_lock:
        now = time.monotonic()
        expired = [k for k,v in _challenges.items() if v[0] <= now]
        for k in expired:
            del _challenges[k]
        previous = request.cookies.get(CHALLENGE_COOKIE,'')
        if len(previous)==43 and previous.isascii():
            _challenges.pop(_digest(previous),None)
        if len(_challenges) >= MAX_CHALLENGES:
            raise HTTPException(429,'Too many sign-in requests; try again shortly')
        _challenges[key] = (now + CHALLENGE_AGE,kind,owner,challenge)
    response.set_cookie(CHALLENGE_COOKIE,token,max_age=CHALLENGE_AGE,httponly=True,secure=True,samesite='strict',path='/')
    return response

def _take_challenge(request, kind, owner):
    token = request.cookies.get(CHALLENGE_COOKIE,'')
    if len(token)!=43 or not token.isascii():
        raise HTTPException(400,'Start a new fingerprint request')
    with _challenge_lock:
        data = _challenges.pop(_digest(token),None)
    if not data or data[0] <= time.monotonic() or data[1:3] != (kind,owner):
        raise HTTPException(400,'Fingerprint request expired; start again')
    return data[3]

async def _credential(req):
    if req.headers.get('content-type','').split(';')[0].strip().lower() != 'application/json':
        raise HTTPException(415,'Expected JSON')
    data=bytearray()
    async for chunk in req.stream():
        data.extend(chunk)
        if len(data)>MAX_BODY:
            raise HTTPException(413,'Fingerprint response too large')
    try:
        value=json.loads(data)
        if not isinstance(value,dict):
            raise ValueError()
        return value
    except (ValueError, UnicodeError):
        raise HTTPException(400,'Invalid fingerprint response') from None

def _page(mode):
    nonce=secrets.token_urlsafe(24)
    html=Path(__file__).with_name('phone_login.html').read_text(encoding='utf8').replace('__TOM_MODE__',mode).replace('__TOM_NONCE__',nonce)
    return HTMLResponse(html,headers={'Cache-Control':'no-store','Content-Security-Policy':"default-src 'none'; script-src 'nonce-"+nonce+"'; style-src 'unsafe-inline'; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'",'X-Content-Type-Options':'nosniff','Referrer-Policy':'no-referrer'})

def install(app):
    @app.get('/phone-login',include_in_schema=False)
    def phone_login():
        return _page('login')

    @app.get('/phone-setup',include_in_schema=False)
    def phone_setup():
        return _page('setup')

    @app.get('/phone-password',include_in_schema=False)
    def phone_password(next: str = '/'):
        return RedirectResponse(destination(next),status_code=303)

    @app.post('/phone/register/options',include_in_schema=False)
    def register_options(req:Request):
        origin,rp = _guard(req)
        owner = _owner()
        with _db() as db:
            db.execute('INSERT OR IGNORE INTO owners VALUES (?,?)',(owner,secrets.token_bytes(32)))
            handle = db.execute('SELECT handle FROM owners WHERE owner=?',(owner,)).fetchone()[0]
            ids = [row[0] for row in db.execute('SELECT id FROM credentials WHERE owner=?',(owner,))]
        if len(ids)>=MAX_CREDENTIALS:
            raise HTTPException(409,'Passkey limit reached; remove old passkeys first')
        opts = generate_registration_options(rp_id=rp,rp_name='TOM Trading Order Manager',user_id=handle,user_name=owner,user_display_name='TOM account',
            timeout=120000,authenticator_selection=AuthenticatorSelectionCriteria(authenticator_attachment=AuthenticatorAttachment.PLATFORM,resident_key=ResidentKeyRequirement.REQUIRED,require_resident_key=True,user_verification=UserVerificationRequirement.REQUIRED),
            exclude_credentials=[PublicKeyCredentialDescriptor(id=x) for x in ids])
        return _start_challenge(req,JSONResponse(json.loads(options_to_json(opts))),'register',owner,opts.challenge)

    @app.post('/phone/register/verify',include_in_schema=False)
    async def register_verify(req:Request):
        origin,rp = _guard(req)
        owner = _owner()
        challenge = _take_challenge(req,'register',owner)
        credential = await _credential(req)
        try:
            verified = verify_registration_response(credential=credential,expected_challenge=challenge,expected_rp_id=rp,expected_origin=origin,require_user_verification=True)
        except Exception:
            raise HTTPException(400,'Could not verify passkey registration; try again') from None
        with _db() as db:
            db.execute('BEGIN IMMEDIATE')
            if db.execute('SELECT COUNT(*) FROM credentials WHERE owner=?',(owner,)).fetchone()[0]>=MAX_CREDENTIALS:
                raise HTTPException(409,'Passkey limit reached')
            try:
                db.execute('INSERT INTO credentials VALUES (?,?,?,?)',(verified.credential_id,owner,verified.credential_public_key,verified.sign_count))
            except sqlite3.IntegrityError:
                raise HTTPException(409,'Passkey already registered; try signing in') from None
        response=JSONResponse({'ok':True})
        response.delete_cookie(CHALLENGE_COOKIE,path='/',secure=True,httponly=True,samesite='strict')
        return response

    @app.post('/phone/login/options',include_in_schema=False)
    def login_options(req:Request):
        origin,rp = _guard(req)
        owner = _owner()
        # Discoverable credentials: do not disclose a list of credential IDs.
        opts=generate_authentication_options(rp_id=rp,timeout=120000,user_verification=UserVerificationRequirement.REQUIRED)
        return _start_challenge(req,JSONResponse(json.loads(options_to_json(opts))),'login',owner,opts.challenge)

    @app.post('/phone/login/verify',include_in_schema=False)
    async def login_verify(req:Request):
        origin,rp = _guard(req)
        owner = _owner()
        challenge = _take_challenge(req,'login',owner)
        credential = await _credential(req)
        try:
            cid = base64url_to_bytes(credential['id'])
            handle = base64url_to_bytes(credential['response']['userHandle'])
        except Exception:
            raise HTTPException(401,'Fingerprint login failed; use your password or set up a passkey') from None
        with _db() as db:
            # Serialize verify/counter update, including concurrent sign-ins.
            db.execute('BEGIN IMMEDIATE')
            row=db.execute('SELECT c.public_key,c.sign_count,o.handle FROM credentials c JOIN owners o ON c.owner=o.owner WHERE c.id=? AND c.owner=?',(cid,owner)).fetchone()
            if row is None or not secrets.compare_digest(handle,row[2]):
                raise HTTPException(401,'Fingerprint login failed; use your password or set up a passkey')
            try:
                verified=verify_authentication_response(credential=credential,expected_challenge=challenge,expected_rp_id=rp,expected_origin=origin,credential_public_key=row[0],credential_current_sign_count=row[1],require_user_verification=True)
                if not secrets.compare_digest(verified.credential_id,cid):
                    raise ValueError('Credential mismatch')
            except Exception:
                raise HTTPException(401,'Fingerprint login failed; try again') from None
            db.execute('UPDATE credentials SET sign_count=? WHERE id=?',(verified.new_sign_count,cid))
            now=int(time.time())
            db.execute('DELETE FROM sessions WHERE expires<=?',(now,))
            # Rotate any prior phone session from this browser.
            previous=req.cookies.get(SESSION_COOKIE,'')
            if len(previous)==43 and previous.isascii():
                db.execute('DELETE FROM sessions WHERE token_hash=?',(_digest(previous),))
            token=secrets.token_urlsafe(32)
            db.execute('INSERT INTO sessions VALUES (?,?,?,?)',(_digest(token),owner,cid,now+SESSION_AGE))
        response=JSONResponse({'ok':True})
        response.set_cookie(SESSION_COOKIE,token,max_age=SESSION_AGE,httponly=True,secure=True,samesite='strict',path='/')
        response.delete_cookie(CHALLENGE_COOKIE,path='/',secure=True,httponly=True,samesite='strict')
        return response

    @app.post('/phone/logout',include_in_schema=False)
    def logout(req:Request):
        _guard(req)
        token=req.cookies.get(SESSION_COOKIE,'')
        if len(token)==43 and token.isascii():
            with _db() as db:
                db.execute('DELETE FROM sessions WHERE token_hash=? AND owner=?',(_digest(token),_owner()))
        response=JSONResponse({'ok':True})
        response.delete_cookie(SESSION_COOKIE,path='/',secure=True,httponly=True,samesite='strict')
        return response

    @app.post('/phone/register/revoke',include_in_schema=False)
    def revoke(req:Request):
        _guard(req)
        owner=_owner()
        # Existing password required by middleware; revoke sessions as well.
        with _db() as db:
            db.execute('DELETE FROM credentials WHERE owner=?',(owner,))
        # Invalidate outstanding enrollment/authentication challenges for this owner.
        with _challenge_lock:
            for key in list(_challenges):
                if _challenges[key][2]==owner:
                    del _challenges[key]
        response=JSONResponse({'ok':True})
        response.delete_cookie(SESSION_COOKIE,path='/',secure=True,httponly=True,samesite='strict')
        return response
