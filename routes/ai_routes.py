"""
EAXEE Assistant: the AI chat in the messenger.

The browser calls these routes with the Enterprise-issued messenger token (utils/auth.py). The agent
(the eaxee-agent package) answers by reading EAXEE's /rest/ai with that same token, so it only sees
what the user can see. Questions and answers are stored per user in the repository's database
(ai_conversations, ai_messages).

    GET  /api/ai/conversations   the user's earlier conversations, most recently used first
    GET  /api/ai/conversation    a conversation and its messages: ?conversation_id=, else the latest
    POST /api/ai/conversation    start a new conversation
    POST /api/ai/ask             ask a question; the answer streams back as server-sent events
    POST /api/ai/stop            stop the answer being written

Stream events, one JSON object per "data:" line:
    {"type": "tool", "tool": "list_objects"}   the agent is looking something up
    {"type": "delta", "text": "..."}           the next piece of text; drop what came before a "tool"
    {"type": "done", "message": {...}}         the saved answer, with the tokens it used and their cost
    {"type": "stopped"} | {"type": "error", "message": "..."}

An answer belongs to the server, not to the request: closing the panel does not stop it, and it is
saved and shown when the conversation is opened again. One answer per user at a time. Running
answers and the per-repository agents are kept in this process's memory, like the messenger's
sockets, so this needs a single worker (gunicorn_conf.py).

Configuration (.env): OPENAI_API_KEY, EAXEE_API_BASE_URL, optional OPENAI_MODEL,
AI_DAILY_QUESTION_LIMIT, and AI_PRICE_INPUT, AI_PRICE_CACHED_INPUT, AI_PRICE_OUTPUT (the model's USD
prices per million tokens; without all three, answers show tokens but no cost).
"""

import asyncio
import json
import logging
import os
import time
from collections import defaultdict
from datetime import datetime
from decimal import Decimal
from typing import Optional

import aiomysql
from agents import Agent
from agents.exceptions import MaxTurnsExceeded
from eaxee_agent import (DeployedMetamodel, EaxeeAccess, EaxeeError, Finished, TextDelta, ToolStarted, ask,
                         build_agent, deployed_metamodel)
from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

from utils.auth import Principal, current_user
from utils.database import get_pool, init_db
from utils.websocket import manager

router = APIRouter()

HISTORY_MESSAGES = 20          # earlier questions and answers sent with a question
SHOWN_MESSAGES = 200           # messages returned when a conversation is opened
LISTED_CONVERSATIONS = 50      # earlier conversations offered to reopen
MAX_QUESTION_CHARS = 4000
ANSWER_TIMEOUT_SECONDS = 240   # well inside the token's remaining life (renewed 5 minutes early)
KEEP_ALIVE_SECONDS = 15        # so proxies don't close a stream while the agent is busy
DAILY_QUESTION_LIMIT = int(os.getenv("AI_DAILY_QUESTION_LIMIT", "50"))


def _price(name: str) -> Optional[float]:
    """A USD-per-million-tokens price from .env, or None when it is not set (no cost is shown then)."""
    value = os.getenv(name, "").strip()
    try:
        return float(value) if value else None
    except ValueError:
        logging.warning(f"⚠️ {name} is not a number; AI answers will show no cost")
        return None


PRICES = (_price("AI_PRICE_INPUT"), _price("AI_PRICE_CACHED_INPUT"), _price("AI_PRICE_OUTPUT"))

RunKey = tuple[str, int]  # (repository, user id)


class AskIn(BaseModel):
    conversation_id: int
    question: str = Field(min_length=1, max_length=MAX_QUESTION_CHARS)


# ── Agents, one per repository ───────────────────────────────────────────────
# Building one reads the repository's metamodel, so it is reused by every user of that repository.
# Before each question EAXEE reports the deployed metamodel (EEATool.published_metamodel: id, name,
# version and when it was deployed); when that differs from what the agent was built from, a new agent
# is built. It is read before the build, so a deployment during a build leaves the older value on the
# new agent and the next question builds again: an agent is never kept past a deployment.

_agents: dict[str, tuple[Agent, DeployedMetamodel]] = {}  # repository -> (agent, deployed metamodel it was built from)
_agent_locks: defaultdict[str, asyncio.Lock] = defaultdict(asyncio.Lock)


async def _agent_for(user: Principal) -> Agent:
    key = user.repo.lower()
    access = EaxeeAccess(token=user.token)
    deployed = await deployed_metamodel(access)
    async with _agent_locks[key]:  # several first questions at once build it only once
        cached = _agents.get(key)
        if cached is None or cached[1] != deployed:
            logging.info(f"🔄 AI assistant reading metamodel {deployed.name} v{deployed.version} "
                         f"(deployed {deployed.deployed_on}) of repo {user.repo}")
            cached = (await build_agent(access), deployed)
            _agents[key] = cached
        return cached[0]


# ── Database ─────────────────────────────────────────────────────────────────

async def _user_id(user: Principal) -> int:
    await init_db(user.repo)
    user_id = await manager.resolve_user_id(user.username, user.repo)
    if user_id is None:  # removed or disabled since the token was issued
        raise HTTPException(status_code=403, detail="User not found")
    return user_id


async def _messages(pool, conversation_id: int, limit: int) -> list[dict]:
    async with pool.acquire() as conn:
        async with conn.cursor(aiomysql.DictCursor) as cur:
            await cur.execute(
                """
                SELECT id, role, content, input_tokens, cached_input_tokens, output_tokens, cost_usd, created_at
                FROM   ai_messages
                WHERE  conversation_id = %s ORDER BY id DESC LIMIT %s
                """,
                (conversation_id, limit),
            )
            rows = await cur.fetchall()
    return [_message_json(row) for row in reversed(rows)]


def _message_json(row: dict) -> dict:
    message = {"id": row["id"], "role": row["role"], "content": row["content"],
               "created_at": row["created_at"].isoformat()}
    if row.get("input_tokens") is not None:  # answers only: what the run that wrote it used
        # cached is None for answers saved before it was tracked
        message["tokens"] = {"input": row["input_tokens"], "cached": row.get("cached_input_tokens"),
                             "output": row.get("output_tokens") or 0}
    if row.get("cost_usd") is not None:
        message["cost"] = float(row["cost_usd"])
    return message


def _cost(finished: Finished) -> Optional[Decimal]:
    """What the answer cost in USD at the configured prices; cached input is billed at its own price."""
    if None in PRICES:
        return None
    input_price, cached_price, output_price = PRICES
    cached = finished.cached_input_tokens
    usd = ((finished.input_tokens - cached) * input_price + cached * cached_price
           + finished.output_tokens * output_price) / 1_000_000
    return Decimal(f"{usd:.6f}")


async def _save_message(pool, conversation_id: int, role: str, content: str,
                        finished: Optional[Finished] = None) -> dict:
    """Saves a question, or an answer with the tokens and cost of the run that wrote it."""
    row = {"role": role, "content": content, "created_at": datetime.now(),
           "input_tokens": finished and finished.input_tokens,
           "cached_input_tokens": finished and finished.cached_input_tokens,
           "output_tokens": finished and finished.output_tokens,
           "cost_usd": finished and _cost(finished)}
    async with pool.acquire() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                INSERT INTO ai_messages (conversation_id, role, content, input_tokens, cached_input_tokens,
                                         output_tokens, cost_usd, created_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (conversation_id, row["role"], row["content"], row["input_tokens"], row["cached_input_tokens"],
                 row["output_tokens"], row["cost_usd"], row["created_at"]),
            )
            row["id"] = cur.lastrowid
    return _message_json(row)


async def _new_conversation(pool, user_id: int) -> int:
    async with pool.acquire() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                "INSERT INTO ai_conversations (user_id, created_at) VALUES (%s, %s)",
                (user_id, datetime.now()),
            )
            return cur.lastrowid


async def _latest_conversation_id(pool, user_id: int) -> Optional[int]:
    """The conversation the user used last: the newest message, or a newer chat that is still empty."""
    async with pool.acquire() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                SELECT   c.id FROM ai_conversations c
                LEFT JOIN ai_messages m ON m.conversation_id = c.id
                WHERE    c.user_id = %s
                GROUP BY c.id, c.created_at
                ORDER BY GREATEST(c.created_at, COALESCE(MAX(m.created_at), c.created_at)) DESC, c.id DESC
                LIMIT 1
                """,
                (user_id,),
            )
            row = await cur.fetchone()
            return row[0] if row else None


async def _conversations(pool, user_id: int, limit: int) -> list[dict]:
    """The user's conversations that have messages, most recently used first, titled by their first question."""
    async with pool.acquire() as conn:
        async with conn.cursor(aiomysql.DictCursor) as cur:
            await cur.execute(
                """
                SELECT   c.id, MAX(m.created_at) AS last_used,
                         (SELECT LEFT(f.content, 100) FROM ai_messages f
                          WHERE  f.conversation_id = c.id ORDER BY f.id LIMIT 1) AS title
                FROM     ai_conversations c
                JOIN     ai_messages m ON m.conversation_id = c.id
                WHERE    c.user_id = %s
                GROUP BY c.id
                ORDER BY last_used DESC, c.id DESC
                LIMIT    %s
                """,
                (user_id, limit),
            )
            rows = await cur.fetchall()
    return [{"id": row["id"], "title": row["title"], "last_used": row["last_used"].isoformat()} for row in rows]


async def _owns_conversation(pool, user_id: int, conversation_id: int) -> bool:
    async with pool.acquire() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                "SELECT 1 FROM ai_conversations WHERE id = %s AND user_id = %s",
                (conversation_id, user_id),
            )
            return await cur.fetchone() is not None


async def _questions_today(pool, user_id: int) -> int:
    async with pool.acquire() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                SELECT COUNT(*) FROM ai_messages m
                JOIN   ai_conversations c ON c.id = m.conversation_id
                WHERE  c.user_id = %s AND m.role = 'user' AND m.created_at >= %s
                """,
                # created_at is written from this process's clock, so the day starts by it too
                (user_id, datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)),
            )
            (count,) = await cur.fetchone()
            return count


# ── Answers ──────────────────────────────────────────────────────────────────
# A running answer is a task, not part of the request, so it survives the browser going away.
# None marks a question that has been accepted but whose task is still being set up.

_running: dict[RunKey, Optional[asyncio.Task]] = {}


async def _answer(user: Principal, user_id: int, conversation_id: int, history: list[dict],
                  question: str, events: asyncio.Queue) -> None:
    """Runs the agent, forwards its progress to `events`, and saves the answer. Ends `events` with None."""
    started = time.monotonic()
    try:
        agent = await _agent_for(user)
        finished: Optional[Finished] = None
        async with asyncio.timeout(ANSWER_TIMEOUT_SECONDS):
            async for event in ask(agent, EaxeeAccess(token=user.token), history, question):
                if isinstance(event, ToolStarted):
                    events.put_nowait({"type": "tool", "tool": event.tool})
                elif isinstance(event, TextDelta):
                    events.put_nowait({"type": "delta", "text": event.text})
                elif isinstance(event, Finished):
                    finished = event

        pool = await get_pool(user.repo)
        message = await _save_message(pool, conversation_id, "assistant", finished.answer, finished)
        events.put_nowait({"type": "done", "message": message})
        logging.info(
            f"🤖 AI answer for id={user_id} (repo: {user.repo}): {time.monotonic() - started:.1f}s, "
            f"{finished.input_tokens + finished.output_tokens} tokens"
        )
    except asyncio.CancelledError:
        events.put_nowait({"type": "stopped"})
        raise
    except TimeoutError:
        events.put_nowait({"type": "error", "message": "This took too long. Try a more specific question."})
    except MaxTurnsExceeded:
        events.put_nowait({"type": "error", "message": "I couldn't finish this one. Try a more specific question."})
    except EaxeeError:
        logging.exception(f"❌ AI could not read EAXEE for repo {user.repo}")
        events.put_nowait({"type": "error", "message": "EAXEE data can't be read right now. Please try again later."})
    except Exception:
        logging.exception(f"❌ AI answer failed for id={user_id} (repo: {user.repo})")
        events.put_nowait({"type": "error", "message": "Something went wrong. Please try again."})
    finally:
        events.put_nowait(None)


async def _stream(events: asyncio.Queue):
    """Server-sent events from the queue until the answer ends."""
    while True:
        try:
            event = await asyncio.wait_for(events.get(), KEEP_ALIVE_SECONDS)
        except TimeoutError:
            yield ": keep-alive\n\n"
            continue
        if event is None:
            return
        yield f"data: {json.dumps(event)}\n\n"


# ── Routes ───────────────────────────────────────────────────────────────────

@router.get("/conversations")
async def list_conversations(user: Principal = Depends(current_user)):
    """The user's earlier conversations to reopen: [{id, title (the first question), last_used}]."""
    user_id = await _user_id(user)
    return await _conversations(await get_pool(user.repo), user_id, LISTED_CONVERSATIONS)


@router.get("/conversation")
async def open_conversation(conversation_id: Optional[int] = None, user: Principal = Depends(current_user)):
    """The conversation asked for, else the one used last (started if there is none), with its messages.
    answering: an answer of this user is still running."""
    user_id = await _user_id(user)
    pool = await get_pool(user.repo)
    if conversation_id is None:
        conversation_id = await _latest_conversation_id(pool, user_id) or await _new_conversation(pool, user_id)
    elif not await _owns_conversation(pool, user_id, conversation_id):
        raise HTTPException(status_code=404, detail="Conversation not found")
    return {
        "conversation_id": conversation_id,
        "messages": await _messages(pool, conversation_id, SHOWN_MESSAGES),
        "answering": (user.repo.lower(), user_id) in _running,
    }


@router.post("/conversation")
async def start_conversation(user: Principal = Depends(current_user)):
    user_id = await _user_id(user)
    pool = await get_pool(user.repo)
    return {"conversation_id": await _new_conversation(pool, user_id), "messages": [], "answering": False}


@router.post("/ask")
async def ask_question(body: AskIn, user: Principal = Depends(current_user)):
    question = body.question.strip()
    if not question:
        raise HTTPException(status_code=422, detail="Question is empty")

    user_id = await _user_id(user)
    key: RunKey = (user.repo.lower(), user_id)
    if key in _running:
        raise HTTPException(status_code=409, detail="Still answering your last question")
    _running[key] = None  # claimed before the next await, so a second request gets the 409

    try:
        pool = await get_pool(user.repo)
        if not await _owns_conversation(pool, user_id, body.conversation_id):
            raise HTTPException(status_code=404, detail="Conversation not found")
        if await _questions_today(pool, user_id) >= DAILY_QUESTION_LIMIT:
            raise HTTPException(status_code=429, detail=f"Daily limit of {DAILY_QUESTION_LIMIT} questions reached")

        history = [{"role": m["role"], "content": m["content"]}
                   for m in await _messages(pool, body.conversation_id, HISTORY_MESSAGES)]
        await _save_message(pool, body.conversation_id, "user", question)

        events: asyncio.Queue = asyncio.Queue()
        task = asyncio.create_task(_answer(user, user_id, body.conversation_id, history, question, events))
        _running[key] = task
        task.add_done_callback(lambda _: _running.pop(key, None))
    except BaseException:
        _running.pop(key, None)
        raise

    return StreamingResponse(
        _stream(events),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"},  # no nginx buffering
    )


@router.post("/stop")
async def stop_answer(user: Principal = Depends(current_user)):
    user_id = await _user_id(user)
    task = _running.get((user.repo.lower(), user_id))
    if task is not None:
        task.cancel()
    return {"stopped": task is not None}
