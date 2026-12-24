import json
import aiomysql
from fastapi import APIRouter, HTTPException, Path, Query
from models.group import Group, GroupCreateRequest, GroupUpdateRequest
from utils.database import get_pool, init_db
from utils.websocket import manager
from datetime import datetime

router = APIRouter()

_MYSQL_DUPLICATE_ENTRY = 1062


async def _resolve_username(username: str, cur) -> int:
    """Resolve a username to its integer user id within an open cursor."""
    await cur.execute(
        "SELECT id FROM users WHERE username = %s AND enabled = '1' LIMIT 1",
        (username,),
    )
    row = await cur.fetchone()
    if not row:
        raise HTTPException(status_code=404, detail=f"User '{username}' not found.")
    return row["id"]


async def _get_group_as_creator(group_id: int, username: str, action: str, cur) -> dict:
    """
    Lock and return the group, or raise 404 if it doesn't exist and 403 if
    `username` isn't its creator. Must run inside a transaction.
    """
    user_id = await _resolve_username(username, cur)
    await cur.execute(
        "SELECT id, creator_id, group_type FROM messenger_groups WHERE id = %s FOR UPDATE",
        (group_id,),
    )
    group = await cur.fetchone()
    if not group:
        raise HTTPException(status_code=404, detail="Group not found.")
    if group["creator_id"] != user_id:
        raise HTTPException(status_code=403, detail=f"Only the group creator can {action} this group.")
    return group


async def _get_members(group_id: int, cur) -> dict[str, int]:
    """{username: user id} for everyone in the group."""
    await cur.execute(
        """
        SELECT gm.member_id, u.username
        FROM   group_members gm
        JOIN   users u ON u.id = gm.member_id
        WHERE  gm.group_id = %s
        """,
        (group_id,),
    )
    return {row["username"]: row["member_id"] for row in await cur.fetchall()}


async def _notify(event_type: str, group_id: int, repo: str, user_ids):
    message = json.dumps({"type": event_type, "group_id": group_id})
    for user_id in user_ids:
        await manager.send_to_user_id(message, repo, user_id)


# ── Create a group ────────────────────────────────────────────────────────────

@router.post("/create", status_code=201)
async def create_group(
    group_data: GroupCreateRequest,
    repo: str = Query(..., description="Repository ID, e.g. eaxee_00002e"),
):
    """
    GroupCreateRequest.creator_id and members are usernames (strings).
    We resolve them to integer IDs before inserting.
    """
    await init_db(repo)
    pool = await get_pool(repo)

    async with pool.acquire() as conn:
        async with conn.cursor(aiomysql.DictCursor) as cur:

            # 1. Unique name check
            await cur.execute(
                "SELECT id FROM messenger_groups WHERE name = %s", (group_data.name,)
            )
            if await cur.fetchone():
                raise HTTPException(status_code=400, detail="Group name already exists.")

            # 2. Resolve creator username → id
            creator_id = await _resolve_username(group_data.creator_id, cur)

            # 3. Resolve all member usernames → ids
            member_ids = []
            for username in group_data.members:
                member_ids.append(await _resolve_username(username, cur))

            # 4. Insert group
            created_at = datetime.now()
            await cur.execute(
                """
                INSERT INTO messenger_groups (name, creator_id, group_type, created_at)
                VALUES (%s, %s, %s, %s)
                """,
                (group_data.name, creator_id, group_data.group_type, created_at),
            )
            group_id = cur.lastrowid

            # 5. Insert members
            if member_ids:
                values = []
                for mid in member_ids:
                    values.extend([group_id, mid])
                await cur.execute(
                    "INSERT IGNORE INTO group_members (group_id, member_id) VALUES "
                    + ", ".join(["(%s, %s)"] * len(member_ids)),
                    values,
                )

    return {
        "id": group_id,
        "name": group_data.name,
        "creator_id": creator_id,
        "creator_username": group_data.creator_id,
        "members": member_ids,
        "member_usernames": group_data.members,
        "group_type": group_data.group_type,
        "created_at": created_at.isoformat(),
    }


# ── Edit a group ──────────────────────────────────────────────────────────────

@router.put("/{group_id}")
async def update_group(
    group_id: int,
    group_data: GroupUpdateRequest,
    repo: str = Query(..., description="Repository ID, e.g. eaxee_00002e"),
):
    """
    Rename a group and replace its member list. Creator only; the creator
    always stays a member. Everyone affected gets a "group_updated" event.
    """
    await init_db(repo)
    pool = await get_pool(repo)

    async with pool.acquire() as conn:
        async with conn.cursor(aiomysql.DictCursor) as cur:
            await conn.begin()
            try:
                group = await _get_group_as_creator(group_id, group_data.username, "edit", cur)

                await cur.execute(
                    "SELECT id FROM messenger_groups WHERE name = %s AND id <> %s",
                    (group_data.name, group_id),
                )
                if await cur.fetchone():
                    raise HTTPException(status_code=400, detail="Group name already exists.")

                # Only newcomers are looked up: an existing member whose account
                # was since disabled can stay without blocking the edit.
                current = await _get_members(group_id, cur)
                member_ids = {group["creator_id"]}
                for username in group_data.members:
                    member_ids.add(current.get(username) or await _resolve_username(username, cur))

                current_ids = set(current.values())
                added = member_ids - current_ids
                removed = current_ids - member_ids

                await cur.execute(
                    "UPDATE messenger_groups SET name = %s WHERE id = %s",
                    (group_data.name, group_id),
                )
                if removed:
                    await cur.executemany(
                        "DELETE FROM group_members WHERE group_id = %s AND member_id = %s",
                        [(group_id, member_id) for member_id in removed],
                    )
                if added:
                    # Messages from before they joined don't count as unread.
                    await cur.execute(
                        "SELECT COALESCE(MAX(id), 0) AS last_id FROM group_messages WHERE group_id = %s",
                        (group_id,),
                    )
                    last_id = (await cur.fetchone())["last_id"]
                    await cur.executemany(
                        """
                        INSERT INTO group_members (group_id, member_id, last_read_message_id)
                        VALUES (%s, %s, %s)
                        """,
                        [(group_id, member_id, last_id) for member_id in added],
                    )
                await conn.commit()
            except aiomysql.IntegrityError as e:
                await conn.rollback()
                if e.args and e.args[0] == _MYSQL_DUPLICATE_ENTRY:
                    # Someone else took the name after our check.
                    raise HTTPException(status_code=400, detail="Group name already exists.")
                raise
            except BaseException:
                await conn.rollback()
                raise

    await _notify("group_updated", group_id, repo, member_ids | removed)
    return {
        "id": group_id,
        "name": group_data.name,
        "group_type": group["group_type"],
        "members": sorted(member_ids),
    }


# ── Delete a group ────────────────────────────────────────────────────────────

@router.delete("/{group_id}")
async def delete_group(
    group_id: int,
    username: str = Query(..., description="Who is deleting the group"),
    repo: str = Query(..., description="Repository ID, e.g. eaxee_00002e"),
):
    """
    Delete a group. Creator only. Its members and messages go with it
    (ON DELETE CASCADE). Everyone in it gets a "group_deleted" event.
    """
    await init_db(repo)
    pool = await get_pool(repo)

    async with pool.acquire() as conn:
        async with conn.cursor(aiomysql.DictCursor) as cur:
            await conn.begin()
            try:
                await _get_group_as_creator(group_id, username, "delete", cur)
                members = await _get_members(group_id, cur)
                await cur.execute("DELETE FROM messenger_groups WHERE id = %s", (group_id,))
                await conn.commit()
            except BaseException:
                await conn.rollback()
                raise

    await _notify("group_deleted", group_id, repo, members.values())
    return {"id": group_id}


# ── Get all groups a user belongs to ─────────────────────────────────────────

@router.get("/user/{username}")
async def get_groups_for_user(
    username: str = Path(...),
    repo: str = Query(..., description="Repository ID, e.g. eaxee_00002e"),
):
    pool = await get_pool(repo)

    async with pool.acquire() as conn:
        async with conn.cursor(aiomysql.DictCursor) as cur:

            # Resolve username → id
            await cur.execute(
                "SELECT id FROM users WHERE username = %s AND enabled = '1' LIMIT 1",
                (username,),
            )
            row = await cur.fetchone()
            if not row:
                raise HTTPException(status_code=404, detail=f"User '{username}' not found.")
            user_id = row["id"]

            # Fetch groups
            await cur.execute(
                """
                SELECT g.id, g.name, g.creator_id, g.group_type, g.created_at,
                       u.username AS creator_username
                FROM   messenger_groups g
                JOIN   group_members gm ON gm.group_id = g.id
                JOIN   users u ON u.id = g.creator_id
                WHERE  gm.member_id = %s
                ORDER  BY g.created_at DESC
                """,
                (user_id,),
            )
            groups = await cur.fetchall()

            # Attach member list (ids + usernames) to each group
            for group in groups:
                await cur.execute(
                    """
                    SELECT gm.member_id, u.username
                    FROM   group_members gm
                    JOIN   users u ON u.id = gm.member_id
                    WHERE  gm.group_id = %s
                    """,
                    (group["id"],),
                )
                members = await cur.fetchall()
                group["members"] = [{"id": m["member_id"], "username": m["username"]} for m in members]
                if group.get("created_at"):
                    group["created_at"] = group["created_at"].isoformat()

    return groups