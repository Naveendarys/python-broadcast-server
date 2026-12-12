"""JWT (HS256) issue and verification."""
import time

import jwt

from .protocol import NAME_RE

MIN_SECRET = 32


class AuthError(Exception):
    pass


def check_secret(secret: str) -> str:
    if len(secret.encode()) < MIN_SECRET:
        raise AuthError(f"secret must be at least {MIN_SECRET} bytes")
    return secret


def issue_token(secret: str, name: str, ttl_seconds: int = 3600) -> str:
    if not NAME_RE.match(name):
        raise AuthError("name must be 1-32 letters, digits, _ or -")
    now = int(time.time())
    return jwt.encode({"sub": name, "iat": now, "exp": now + ttl_seconds}, check_secret(secret), algorithm="HS256")


def verify_token(secret: str, token: str) -> str:
    try:
        claims = jwt.decode(token, secret, algorithms=["HS256"], options={"require": ["sub", "exp"]})
    except jwt.InvalidTokenError as e:
        raise AuthError(str(e)) from None
    name = claims["sub"]
    if not isinstance(name, str) or not NAME_RE.match(name):
        raise AuthError("invalid subject")
    return name
