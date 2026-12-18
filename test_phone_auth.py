"""Exercise real WebAuthn cryptographic verification with an offline test passkey.
No broker connections, order submissions, or real account credentials."""
import base64
import hashlib
import json
import os
import struct
import sys
import types
import unittest
from tempfile import TemporaryDirectory
from unittest.mock import patch

import cbor2
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives import hashes
try:
    import websocket
except ImportError:
    sys.modules['websocket']=types.SimpleNamespace(create_connection=lambda *a,**k: (_ for _ in ()).throw(AssertionError('No broker connection')))
from fastapi.testclient import TestClient
import main_v8
import phone_auth

ORIGIN='https://tom.example.test'
RP='tom.example.test'
AUTH='Basic '+base64.b64encode(b'test-user:test-password').decode()
def b64(raw):return base64.urlsafe_b64encode(raw).decode().rstrip('=')
def un64(raw):return base64.urlsafe_b64decode(raw+'='*((-len(raw))%4))
def cd(kind,challenge,origin=ORIGIN):
    return json.dumps({'type':kind,'challenge':challenge,'origin':origin,'crossOrigin':False},separators=(',',':')).encode()
def header(flags,count):
    return hashlib.sha256(RP.encode()).digest()+bytes([flags])+struct.pack('>I',count)
class VirtualPhone:
    def __init__(self):
        self.key=ec.generate_private_key(ec.SECP256R1())
        self.id=os.urandom(32)
        self.handle=None
    def registration(self,opts,uv=True,origin=ORIGIN):
        self.handle=opts['user']['id']
        p=self.key.public_key().public_numbers()
        cose=cbor2.dumps({1:2,3:-7,-1:1,-2:p.x.to_bytes(32,'big'),-3:p.y.to_bytes(32,'big')})
        data=header(0x41|(0x04 if uv else 0),0)+bytes(16)+struct.pack('>H',len(self.id))+self.id+cose
        att=cbor2.dumps({'fmt':'none','attStmt':{},'authData':data})
        return {'id':b64(self.id),'rawId':b64(self.id),'type':'public-key','response':{'clientDataJSON':b64(cd('webauthn.create',opts['challenge'],origin)),'attestationObject':b64(att),'transports':['internal']},'clientExtensionResults':{}}
    def assertion(self,opts,count=1,uv=True,origin=ORIGIN):
        client=cd('webauthn.get',opts['challenge'],origin)
        data=header(0x01|(0x04 if uv else 0),count)
        signature=self.key.sign(data+hashlib.sha256(client).digest(),ec.ECDSA(hashes.SHA256()))
        return {'id':b64(self.id),'rawId':b64(self.id),'type':'public-key','response':{'clientDataJSON':b64(client),'authenticatorData':b64(data),'signature':b64(signature),'userHandle':self.handle},'clientExtensionResults':{}}

class PhoneAuthTests(unittest.TestCase):
    def setUp(self):
        self.tmp=TemporaryDirectory()
        self.env=patch.dict(os.environ,{'APP_USERNAME':'test-user','APP_PASSWORD':'test-password','APP_ORIGIN':ORIGIN,'APP_DATA_DIR':self.tmp.name})
        self.env.start()
        phone_auth._challenges.clear()
        self.client=TestClient(main_v8.app,base_url=ORIGIN,headers={'Origin':ORIGIN})
        self.basic={'Authorization':AUTH}
        self.phone=VirtualPhone()
    def tearDown(self):
        self.client.close();phone_auth._challenges.clear();self.env.stop();self.tmp.cleanup()
    def register(self):
        o=self.client.post('/phone/register/options',headers=self.basic)
        self.assertEqual(o.status_code,200,o.text)
        self.assertEqual(o.json()['authenticatorSelection']['userVerification'],'required')
        self.assertEqual(o.json()['authenticatorSelection']['authenticatorAttachment'],'platform')
        r=self.client.post('/phone/register/verify',headers=self.basic,json=self.phone.registration(o.json()))
        self.assertEqual(r.status_code,200,r.text)
    def login_assertion(self,**kw):
        o=self.client.post('/phone/login/options')
        self.assertEqual(o.status_code,200,o.text)
        self.assertEqual(o.json()['userVerification'],'required')
        return self.phone.assertion(o.json(),**kw)
    def test_desktop_basic_and_phone_redirect(self):
        r=self.client.get('/',follow_redirects=False)
        self.assertEqual(r.status_code,401);self.assertIn('Basic',r.headers['WWW-Authenticate'])
        self.assertEqual(self.client.get('/',headers=self.basic).status_code,200)
        r=self.client.get('/demo',headers={'User-Agent':'Android'},follow_redirects=False)
        self.assertEqual(r.status_code,303);self.assertEqual(r.headers['location'],'/phone-login?next=/demo')
        self.assertEqual(self.client.get('/phone-login').status_code,200)
        self.assertEqual(self.client.get('/phone-setup').status_code,401)
        self.assertEqual(self.client.get('/phone-setup',headers=self.basic).status_code,200)
        for path in ['/status','/v8/live-status','/live','/demo']:
            self.assertEqual(self.client.get(path).status_code,401)
        self.assertEqual(self.client.get('/phone-password',headers=self.basic,params={'next':'https://evil.example'},follow_redirects=False).headers['location'],'/')
    def test_real_passkey_enrolment_login_cookie_and_logout(self):
        self.register()
        assertion=self.login_assertion()
        r=self.client.post('/phone/login/verify',json=assertion)
        self.assertEqual(r.status_code,200,r.text)
        cookie=r.headers.get_list('set-cookie')[0].lower()
        for flag in ['__host-tom_phone=','secure','httponly','samesite=strict','path=/']:
            self.assertIn(flag,cookie)
        self.assertEqual(self.client.get('/demo').status_code,200)
        self.assertEqual(self.client.get('/live').status_code,200)
        self.assertEqual(self.client.get('/phone-setup').status_code,401)
        self.assertEqual(self.client.post('/phone/register/options').status_code,401)
        self.assertEqual(self.client.post('/phone/register/revoke').status_code,401)
        self.assertEqual(self.client.post('/phone/login/verify',json=assertion).status_code,400)
        self.assertEqual(self.client.post('/phone/logout').status_code,200)
        self.assertEqual(self.client.get('/status').status_code,401)
    def test_wrong_origin_invalid_signature_and_uv_rejected(self):
        self.register()
        self.assertEqual(self.client.post('/phone/login/options',headers={'Origin':'https://evil.example'}).status_code,403)
        for kwargs in [{'uv':False},{'origin':'https://evil.example'}]:
            r=self.client.post('/phone/login/verify',json=self.login_assertion(**kwargs));self.assertEqual(r.status_code,401,r.text)
        assertion=self.login_assertion()
        assertion['response']['signature']=b64(os.urandom(64))
        self.assertEqual(self.client.post('/phone/login/verify',json=assertion).status_code,401)
        self.assertEqual(self.client.get('/status').status_code,401)
    def test_challenge_browser_binding_and_unauthorised_registration(self):
        self.assertEqual(self.client.post('/phone/register/options').status_code,401)
        self.register()
        assertion=self.login_assertion()
        with TestClient(main_v8.app,base_url=ORIGIN,headers={'Origin':ORIGIN}) as other:
            self.assertEqual(other.post('/phone/login/verify',json=assertion).status_code,400)
        self.assertEqual(self.client.post('/phone/login/verify',json=assertion).status_code,200)
    def test_password_can_revoke_and_revocation_invalidates_session(self):
        self.register()
        self.assertEqual(self.client.post('/phone/login/verify',json=self.login_assertion()).status_code,200)
        self.assertEqual(self.client.post('/phone/register/revoke',headers=self.basic).status_code,200)
        self.assertEqual(self.client.get('/status').status_code,401)
        self.assertEqual(self.client.post('/phone/login/verify',json=self.login_assertion(count=2)).status_code,401)
        self.assertEqual(self.client.get('/status',headers=self.basic).status_code,200)
    def test_no_uv_registration_and_forged_cookie(self):
        o=self.client.post('/phone/register/options',headers=self.basic)
        r=self.client.post('/phone/register/verify',headers=self.basic,json=self.phone.registration(o.json(),uv=False))
        self.assertEqual(r.status_code,400)
        self.client.cookies.set(phone_auth.SESSION_COOKIE,'a'*43)
        self.assertEqual(self.client.get('/status').status_code,401)
    def test_expiry_and_counter_replay(self):
        self.register()
        self.assertEqual(self.client.post('/phone/login/verify',json=self.login_assertion(count=1)).status_code,200)
        self.client.post('/phone/logout')
        self.assertEqual(self.client.post('/phone/login/verify',json=self.login_assertion(count=1)).status_code,401)
        self.assertEqual(self.client.post('/phone/login/verify',json=self.login_assertion(count=2)).status_code,200)
        with patch.object(phone_auth.time,'time',return_value=phone_auth.time.time()+phone_auth.SESSION_AGE+1):
            self.assertEqual(self.client.get('/status').status_code,401)
        
if __name__=='__main__':unittest.main()
