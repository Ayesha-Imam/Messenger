"""
EAXEE Assistant: the AI chat in the messenger.

The browser calls these routes with the Enterprise-issued messenger token (utils/auth.py). The agent
(the eaxee-agent package) answers by reading EAXEE's /rest/ai with that same token, so it only sees
what the user can see. Questions and answers are stored per user in the repository's database
(ai_conversations, ai_messages).

    GET  /api/ai/conversation    the user's latest conversation and its messages
    POST /api/ai/conversation    start a new conversation
    POST /api/ai/ask             ask a question; the answer streams back as server-sent events
    POST /api/ai/stop            stop the answer being written

Stream events, one JSON object per "data:" line:
    {"type": "tool", "tool": "list_objects"}   the agent is looking something up
    {"type": "delta", "text": "..."}           the next piece of text; drop what came before a "tool"
    {"type": "done", "message": {...}}         the saved answer, with the tokens it used
    {"type": "stopped"} | {"type": "error", "message": "..."}

An answer belongs to the server, not to the request: closing the panel does not stop it, and it is
saved and shown when the conversation is opened again. One answer per user at a time. Running
answers and the per-repository agents are kept in this process's memory, like the messenger's
sockets, so this needs a single worker (gunicorn_conf.py).

Configuration (.env): OPENAI_API_KEY, EAXEE_API_BASE_URL, optional OPENAI_MODEL and
AI_DAILY_QUESTION_LIMIT.
"""

import asyncio
import json
import logging
import os
import time
from collections import defaultdict
from datetime import datetime
from typing import Optional

import aiomysql
from agents import Agent
from agents.exceptions import MaxTurnsExceeded
from eaxee_agent import EaxeeAccess, EaxeeError, Finished, TextDelta, ToolStarted, ask, build_agent
from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

from utils.auth import Principal, current_user
from utils.database import get_pool, init_db
from utils.websocket import manager

router = APIRouter()

HISTORY_MESSAGES = 20          # earlier questions and answers sent with a question
SHOWN_MESSAGES = 200           # messages returned when a conversation is opened
MAX_QUESTION_CHARS = 4000
ANSWER_TIMEOUT_SECONDS = 240   # well inside the token's remaining life (renewed 5 minutes early)
AGENT_MAX_AGE_SECONDS = 3600   # re-read the metamodel at least hourly, even without an event
KEEP_ALIVE_SECONDS = 15        # so proxies don't close a stream while the agent is busy
DAILY_QUESTION_LIMIT = int(os.getenv("AI_DAILY_QUESTION_LIMIT", "50"))

RunKey = tuple[str, int]  # (repository, user id)


class AskIn(BaseModel):
    conversation_id: int
    question: str = Field(min_length=1, max_length=MAX_QUESTION_CHARS)


# ── Agents, one per repository ───────────────────────────────────────────────
# Building one reads the repository's metamodel, so it is reused by every user of that repository
# until the metamodel may have changed.

_agents: dict[str, tuple[Agent, float]] = {}  # repository -> (agent, built at)
_agent_locks: defaultdict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
# Bumped by forget_agent, so an agent whose build started before a deployment isn't kept.
_metamodel_versions: defaultdict[str, int] = defaultdict(int)


async def _agent_for(user: Principal) -> Agent:
    key = user.repo.lower()
    async with _agent_locks[key]:  # several first questions at once build it only once
        cached = _agents.get(key)
        if cached is None or time.monotonic() - cached[1] > AGENT_MAX_AGE_SECONDS:
            version = _metamodel_versions[key]
            agent = await build_agent(EaxeeAccess(token=user.token))
            if version != _metamodel_versions[key]:  # deployed while reading: answer, but don't keep it
                return agent
            cached = (agent, time.monotonic())
            _agents[key] = cached
        return cached[0]


def forget_agent(repo: str) -> None:
    """The repository's metamodel may have changed (deployment, backup restored): rebuild on next use."""
    key = repo.lower()
    _metamodel_versions[key] += 1
    _agents.pop(key, None)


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
                SELECT id, role, content, input_tokens, output_tokens, created_at FROM ai_messages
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
        message["tokens"] = {"input": row["input_tokens"], "output": row.get("output_tokens") or 0}
    return message


async def _save_message(pool, conversation_id: int, role: str, content: str,
                        input_tokens: Optional[int] = None, output_tokens: Optional[int] = None) -> dict:
    now = datetime.now()
    async with pool.acquire() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                INSERT INTO ai_messages
                    (conversation_id, role, content, input_tokens, output_tokens, created_at)
                VALUES (%s, %s, %s, %s, %s, %s)
                """,
                (conversation_id, role, content, input_tokens, output_tokens, now),
            )
            message_id = cur.lastrowid
    return _message_json({"id": message_id, "role": role, "content": content, "created_at": now,
                          "input_tokens": input_tokens, "output_tokens": output_tokens})


async def _new_conversation(pool, user_id: int) -> int:
    async with pool.acquire() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                "INSERT INTO ai_conversations (user_id, created_at) VALUES (%s, %s)",
                (user_id, datetime.now()),
            )
            return cur.lastrowid


async def _latest_conversation_id(pool, user_id: int) -> Optional[int]:
    async with pool.acquire() as conn:
        async with conn.cursor() as cur:
            await cur.execute("SELECT MAX(id) FROM ai_conversations WHERE user_id = %s", (user_id,))
            (conversation_id,) = await cur.fetchone()
            return conversation_id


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
        message = await _save_message(pool, conversation_id, "assistant", finished.answer,
                                      finished.input_tokens, finished.output_tokens)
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

@router.get("/conversation")
async def latest_conversation(user: Principal = Depends(current_user)):
    """The user's latest conversation, started if there is none. answering: an answer is still running."""
    user_id = await _user_id(user)
    pool = await get_pool(user.repo)
    conversation_id = await _latest_conversation_id(pool, user_id) or await _new_conversation(pool, user_id)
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
