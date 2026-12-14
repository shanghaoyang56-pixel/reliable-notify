"""Local development only. Run on a trusted issuer, never distribute the signing key."""
import argparse
import base64
import hashlib
import hmac
import json
import os
import secrets
import time


def encode(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["init", "CLIENT", "OPERATOR", "ADMIN"])
    parser.add_argument("--subject", default="local-dev")
    args = parser.parse_args()
    if args.action == "init":
        print(base64.b64encode(secrets.token_bytes(32)).decode())
        return
    import re
    if not re.fullmatch(r"[a-zA-Z0-9_.@-]{1,80}", args.subject):
        parser.error("Invalid subject")
    key = base64.b64decode(os.environ.get("NOTIFY_JWT_KEY", ""), validate=True)
    if len(key) < 32:
        parser.error("Set NOTIFY_JWT_KEY before issuing tokens")
    now = int(time.time())
    claims = dict(iss="notify", aud="notify", sub=args.subject, role=args.action,
                  iat=now, exp=now + 900)
    body = encode(b'{"alg":"HS256","typ":"JWT"}') + b"." + encode(json.dumps(claims).encode())
    print((body + b"." + encode(hmac.new(key, body, hashlib.sha256).digest())).decode())


if __name__ == "__main__":
    main()
