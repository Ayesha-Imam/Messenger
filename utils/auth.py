"""
Who is calling, and for which repository.

The Enterprise (Java) app issues a short-lived JWT after login (GET /rest/messenger/token) and the
browser sends it as "Authorization: Bearer <token>". It is signed with MESSENGER_JWT_SECRET (HS256),
the same value in both apps' .env files, and carries: sub = username, repo = repository id,
role = the role the user logged in with, exp.

Nothing else the client sends about its identity is trusted: username and repo always come from
the token. Without MESSENGER_JWT_SECRET every authenticated endpoint refuses (503), so a
misconfigured deployment fails closed rather than open.

For now only the AI assistant (routes/ai_routes.py) requires the token; the chat, group and
document routes still identify users as before.
"""

import logging
import os
import re
from dataclasses import dataclass, field

import jwt
from fastapi import HTTPException, Request

ISSUER = "eaxee-enterprise"
AUDIENCE = "eaxee-messenger"

# Repository ids are concatenated into database names, so they must stay plain.
_REPO_RE = re.compile(r"^[A-Za-z0-9_]{1,40}$")


@dataclass(frozen=True)
class Principal:
    username: str
    repo: str
    role: str
    # The verified token itself: the AI assistant forwards it to EAXEE to read data as this user.
    token: str = field(repr=False)


def _secret() -> str:
    secret = os.getenv("MESSENGER_JWT_SECRET", "")
    if len(secret.strip()) < 32:
        raise HTTPException(status_code=503, detail="MESSENGER_JWT_SECRET is not configured")
    return secret.strip()


def _decode(token: str) -> Principal:
    try:
        claims = jwt.decode(
            token,
            _secret(),
            algorithms=["HS256"],
            audience=AUDIENCE,
            issuer=ISSUER,
            options={"require": ["exp", "sub", "repo"]},
        )
    except jwt.ExpiredSignatureError:
        raise HTTPException(status_code=401, detail="Token expired")
    except jwt.InvalidTokenError as e:
        logging.info(f"Rejected messenger token: {e}")
        raise HTTPException(status_code=401, detail="Invalid token")

    username = str(claims.get("sub") or "").strip()
    repo = str(claims.get("repo") or "").strip()
    if not username or not _REPO_RE.match(repo):
        raise HTTPException(status_code=401, detail="Invalid token claims")
    return Principal(username=username, repo=repo, role=str(claims.get("role") or ""), token=token)


async def current_user(request: Request) -> Principal:
    """FastAPI dependency: the caller, from the bearer token. 401 without a valid one."""
    header = request.headers.get("authorization", "")
    if not header.lower().startswith("bearer ") or not header[7:].strip():
        raise HTTPException(status_code=401, detail="Missing token")
    return _decode(header[7:].strip())
