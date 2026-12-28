import base64
import hashlib
import json
import os
import re
import time
import urllib.request
import urllib.error
from urllib.parse import urlsplit

from dotenv import load_dotenv
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

# Load credentials from the .env file in this script's folder.
load_dotenv()

def required_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise ValueError(f"Set {name} in your .env file")
    return value.strip()

def b64url(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")

def load_signing_key(text: str) -> Ed25519PrivateKey:
    text = text.strip()
    if text.startswith("-----BEGIN PRIVATE KEY-----"):
        key = serialization.load_pem_private_key(text.encode(), password=None)
        if not isinstance(key, Ed25519PrivateKey):
            raise ValueError("Expected an Ed25519 private key")
        return key

    if not re.fullmatch(r"[0-9a-fA-F]{128}", text):
        raise ValueError("Expected 128 hex characters or unencrypted PKCS#8 PEM")

    raw = bytes.fromhex(text)  # 32-byte seed + 32-byte public key
    key = Ed25519PrivateKey.from_private_bytes(raw[:32])
    public = key.public_key().public_bytes(
        serialization.Encoding.Raw,
        serialization.PublicFormat.Raw,
    )
    if public != raw[32:]:
        raise ValueError("Private key public half does not match its seed")
    return key

def base_url(value: str) -> str:
    url = urlsplit(value.strip())
    if (
        url.scheme != "https"
        or not url.hostname
        or url.username
        or url.password
        or url.path not in ("", "/")
        or url.query
        or url.fragment
    ):
        raise ValueError("Expected an HTTPS base URL without credentials, path, query or fragment")
    return f"https://{url.netloc}"

def signed_get_headers(api_key: str, key: Ed25519PrivateKey, path_with_query: str) -> dict:
    timestamp = int(time.time() * 1000)
    payload = json.dumps(
        {
            "api_key": api_key,
            "idempotency_key": "",
            "timestamp": timestamp,
            "sign_version": 1,
            "method": "GET",
            "path": path_with_query,
            "body_hash": b64url(hashlib.sha256(b"").digest()),
        },
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")

    return {
        "EXN-API-KEY": api_key,
        "EXN-IDEMPOTENCY-KEY": "",
        "EXN-TIMESTAMP": str(timestamp),
        "EXN-SIGN-VERSION": "1",
        "EXN-DATA": b64url(payload),
        "EXN-SIGN": b64url(key.sign(payload)),
        "User-Agent": "BTCUSDT-Order-Placer-ReadOnly/1.0",
    }

class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None

def get_json(host: str, path_with_query: str, api_key: str, key: Ed25519PrivateKey, *, timeout=20) -> dict:
    request = urllib.request.Request(
        host + path_with_query,
        headers=signed_get_headers(api_key, key, path_with_query),
        method="GET",
    )
    opener = urllib.request.build_opener(NoRedirect)
    try:
        with opener.open(request, timeout=timeout) as response:
            return json.load(response)
    except urllib.error.HTTPError as error:
        code = "Unavailable"
        try:
            details = json.loads(error.read())
            if isinstance(details, dict):
                for obj in (details, details.get("error")):
                    if isinstance(obj, dict):
                        value = obj.get("code", obj.get("error_code"))
                        if isinstance(value, int) or (isinstance(value, str) and value.isdecimal() and len(value) <= 8):
                            code = value
                            break
        except Exception:
            pass
        raise RuntimeError(f"HTTP {error.code} - Exness error code: {code}") from None
    except urllib.error.URLError as error:
        reason = getattr(error, "reason", "network error")
        raise RuntimeError(f"Network connection failed: {reason}") from None

def main() -> None:
    api_key = required_env("EXN_API_KEY")
    account_id = required_env("EXN_ACCOUNT_ID")
    if not re.fullmatch(r"[1-9][0-9]*", account_id) or int(account_id) > 2**64 - 1:
        raise ValueError("EXN_ACCOUNT_ID must be a positive uint64 decimal string")

    gateway = base_url(required_env("EXN_DISCOVERY_BASE_URL"))
    key = load_signing_key(required_env("EXN_PRIVATE_KEY"))

    print("Step 1/2: Discovering the account Access Point...")
    discovery = get_json(
        gateway,
        f"/v1/trading/access-point?account_id={account_id}",
        api_key,
        key,
    )

    access_point_value = discovery.get("access_point")
    if not isinstance(access_point_value, str) or not access_point_value:
        raise ValueError("Discovery response is missing access_point")

    access_point = base_url(access_point_value)
    print("Access Point discovered successfully.")
    print("Step 2/2: Reading account details (read-only)...")

    account = get_json(
        access_point,
        f"/v1/configuration/accounts/{account_id}/account",
        api_key,
        key,
    )

    print("\nSUCCESS: Exness read-only connection is working.")
    print("Account details received. Sensitive account values are not displayed.")
    print("Returned fields:", ", ".join(sorted(account.keys())))

if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"\nConnection test failed: {error}")
        raise SystemExit(1)

