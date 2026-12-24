import aiomysql
import os
import re
from dotenv import load_dotenv
import logging

load_dotenv()

# ── Connection config ─────────────────────────────────────────────────────────
# Reads the same env vars your other project uses:
#   DB_Url=jdbc:mysql://1.1.12.1:3306/?useUnicode=true&...
#   DB_Username=...
#   DB_Password=...

_DB_URL      = os.getenv("DB_Url", "")
_DB_USERNAME = os.getenv("DB_Username")
_DB_PASSWORD = os.getenv("DB_Password")


def _parse_host_port(jdbc_url: str) -> tuple[str, int]:
    """Extract host and port from a jdbc:mysql://host:port/... URL."""
    match = re.search(r"mysql://([^:/]+):?(\d+)?/", jdbc_url)
    if not match:
        raise ValueError(f"Cannot parse DB_Url: {jdbc_url!r}")
    host = match.group(1)
    port = int(match.group(2)) if match.group(2) else 3306
    return host, port


_DB_HOST, _DB_PORT = _parse_host_port(_DB_URL) if _DB_URL else ("localhost", 3306)

# ── Per-database pool cache ───────────────────────────────────────────────────
# One pool per repository database  { db_name: aiomysql.Pool }
_pools: dict[str, aiomysql.Pool] = {}


def repo_to_db_name(repository_id: str) -> str:
    return f"{repository_id}_EEATool"


async def get_pool(repository_id: str) -> aiomysql.Pool:
    """Return (or lazily create) a connection pool for the given repository's database."""
    db_name = repo_to_db_name(repository_id)

    if db_name not in _pools:
        _pools[db_name] = await aiomysql.create_pool(
            host=_DB_HOST,
            port=_DB_PORT,
            user=_DB_USERNAME,
            password=_DB_PASSWORD,
            db=db_name,
            autocommit=True,
            minsize=2,
            maxsize=20,
            charset="utf8mb4",
        )
        logging.info(f"✅ MySQL pool created for database: {db_name}")

    return _pools[db_name]


async def close_all_pools():
    """Close every open pool — call on app shutdown."""
    for db_name, pool in _pools.items():
        pool.close()
        await pool.wait_closed()
        logging.info(f"🔒 Closed pool for database: {db_name}")
    _pools.clear()


# ── Table DDL ─────────────────────────────────────────────────────────────────
_CREATE_TABLES_SQL = [
    """
    CREATE TABLE IF NOT EXISTS private_messages (
        id            BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
        sender_id     int(11) NOT NULL,
        receiver_id   int(11) NOT NULL,
        content       TEXT,
        file_name     VARCHAR(500)  DEFAULT NULL,
        file_url      VARCHAR(1000) DEFAULT NULL,
        timestamp     DATETIME      NOT NULL DEFAULT CURRENT_TIMESTAMP,
        delivered_at  DATETIME      DEFAULT NULL,
        read_at       DATETIME      DEFAULT NULL,
        INDEX idx_pm_sender   (sender_id),
        INDEX idx_pm_receiver (receiver_id),
        INDEX idx_pm_conv     (sender_id, receiver_id),
        FOREIGN KEY (sender_id) REFERENCES users(id) ON DELETE CASCADE,
        FOREIGN KEY (receiver_id) REFERENCES users(id) ON DELETE CASCADE
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
    """,
    """
    CREATE TABLE IF NOT EXISTS messenger_groups (
        id          BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
        name        VARCHAR(255) NOT NULL UNIQUE,
        creator_id  int(11) NOT NULL,
        group_type  ENUM('normal','broadcast') NOT NULL DEFAULT 'normal',
        created_at  DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
        INDEX idx_grp_creator (creator_id),
        FOREIGN KEY (creator_id) REFERENCES users(id) ON DELETE CASCADE
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
    """,
    """
    CREATE TABLE IF NOT EXISTS group_members (
        group_id    BIGINT UNSIGNED NOT NULL,
        member_id   int(11)    NOT NULL,
        last_read_message_id BIGINT UNSIGNED NOT NULL DEFAULT 0,
        PRIMARY KEY (group_id, member_id),
        FOREIGN KEY (group_id) REFERENCES messenger_groups(id) ON DELETE CASCADE,
        FOREIGN KEY (member_id) REFERENCES users(id) ON DELETE CASCADE
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
    """,
    """
    CREATE TABLE IF NOT EXISTS group_messages (
        id          BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
        sender_id   int(11)    NOT NULL,
        group_id    BIGINT UNSIGNED NOT NULL,
        content     TEXT,
        file_name   VARCHAR(500)    DEFAULT NULL,
        file_url    VARCHAR(1000)   DEFAULT NULL,
        timestamp   DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
        INDEX idx_gm_group  (group_id),
        INDEX idx_gm_sender (sender_id),
        FOREIGN KEY (sender_id) REFERENCES users(id) ON DELETE CASCADE,
        FOREIGN KEY (group_id) REFERENCES messenger_groups(id) ON DELETE CASCADE
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
    """,
    # AI assistant: each user's chat groups, conversations with it, and their questions and answers.
    # Deleting a group deletes its conversations, and deleting a conversation deletes its messages.
    # A conversation is about one EAXEE architecture (EEATool.architecture_table id), set by its first
    # question; it stays null while the conversation is empty.
    """
    CREATE TABLE IF NOT EXISTS ai_chat_groups (
        id          BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
        user_id     int(11)      NOT NULL,
        name        VARCHAR(100) NOT NULL,
        created_at  DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
        INDEX idx_aicg_user (user_id),
        FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
    """,
    """
    CREATE TABLE IF NOT EXISTS ai_conversations (
        id          BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
        user_id     int(11)  NOT NULL,
        group_id    BIGINT UNSIGNED DEFAULT NULL,
        architecture_id VARCHAR(64) DEFAULT NULL,
        created_at  DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
        INDEX idx_aic_user (user_id),
        INDEX idx_aic_group (group_id),
        FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE,
        FOREIGN KEY (group_id) REFERENCES ai_chat_groups(id) ON DELETE CASCADE
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
    """,
    """
    CREATE TABLE IF NOT EXISTS ai_messages (
        id               BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
        conversation_id  BIGINT UNSIGNED NOT NULL,
        role             ENUM('user','assistant') NOT NULL,
        content          MEDIUMTEXT NOT NULL,
        input_tokens     INT UNSIGNED DEFAULT NULL,
        cached_input_tokens INT UNSIGNED DEFAULT NULL,
        output_tokens    INT UNSIGNED DEFAULT NULL,
        cost_usd         DECIMAL(10,6) DEFAULT NULL,
        created_at       DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
        INDEX idx_aim_conv (conversation_id),
        INDEX idx_aim_created (created_at),
        FOREIGN KEY (conversation_id) REFERENCES ai_conversations(id) ON DELETE CASCADE
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
    """,
]

# Columns added after the tables first shipped. CREATE TABLE IF NOT EXISTS
# won't add them to existing databases, so they're added here once. The
# backfill runs only in the call that adds the column: messages that existed
# before receipts were tracked are treated as delivered and read, otherwise
# every user would suddenly see their entire history as unread.
#   (table, column, ADD COLUMN ddl, backfill sql or None)
_COLUMN_MIGRATIONS = [
    (
        "private_messages",
        "delivered_at",
        "ALTER TABLE private_messages ADD COLUMN delivered_at DATETIME DEFAULT NULL",
        "UPDATE private_messages SET delivered_at = timestamp",
    ),
    (
        "private_messages",
        "read_at",
        "ALTER TABLE private_messages ADD COLUMN read_at DATETIME DEFAULT NULL",
        "UPDATE private_messages SET read_at = timestamp",
    ),
    (
        "group_members",
        "last_read_message_id",
        "ALTER TABLE group_members ADD COLUMN last_read_message_id BIGINT UNSIGNED NOT NULL DEFAULT 0",
        """
        UPDATE group_members mem
        SET    mem.last_read_message_id = COALESCE(
                   (SELECT MAX(gm.id) FROM group_messages gm WHERE gm.group_id = mem.group_id), 0)
        """,
    ),
    # AI answers saved before the cost was tracked keep showing their tokens without a cost.
    (
        "ai_messages",
        "cached_input_tokens",
        "ALTER TABLE ai_messages ADD COLUMN cached_input_tokens INT UNSIGNED DEFAULT NULL AFTER input_tokens",
        None,
    ),
    (
        "ai_messages",
        "cost_usd",
        "ALTER TABLE ai_messages ADD COLUMN cost_usd DECIMAL(10,6) DEFAULT NULL AFTER output_tokens",
        None,
    ),
    (
        "ai_conversations",
        "group_id",
        "ALTER TABLE ai_conversations ADD COLUMN group_id BIGINT UNSIGNED DEFAULT NULL AFTER user_id,"
        " ADD INDEX idx_aic_group (group_id),"
        " ADD FOREIGN KEY (group_id) REFERENCES ai_chat_groups(id) ON DELETE CASCADE",
        None,
    ),
    # Conversations from before each one had an architecture were about ARCH_2. Empty ones stay null:
    # their architecture is chosen with their first question.
    (
        "ai_conversations",
        "architecture_id",
        "ALTER TABLE ai_conversations ADD COLUMN architecture_id VARCHAR(64) DEFAULT NULL AFTER group_id",
        """
        UPDATE ai_conversations c SET c.architecture_id = 'ARCH_2'
        WHERE  EXISTS (SELECT 1 FROM ai_messages m WHERE m.conversation_id = c.id)
        """,
    ),
]

_MYSQL_DUPLICATE_COLUMN = 1060


async def _apply_column_migrations(cur):
    for table, column, add_sql, backfill_sql in _COLUMN_MIGRATIONS:
        await cur.execute(
            """
            SELECT 1 FROM information_schema.COLUMNS
            WHERE  TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s AND COLUMN_NAME = %s
            """,
            (table, column),
        )
        if await cur.fetchone():
            continue
        try:
            await cur.execute(add_sql)
        except aiomysql.OperationalError as e:
            # Another worker added it between our check and the ALTER; it ran the backfill.
            if e.args and e.args[0] == _MYSQL_DUPLICATE_COLUMN:
                continue
            raise
        if backfill_sql:
            await cur.execute(backfill_sql)
        logging.info(f"✅ Added column {table}.{column}")


# Which databases have already had their tables verified this session
_initialised_dbs: set[str] = set()


async def init_db(repository_id: str):
    """
    Ensure messenger tables exist in this repository's database.
    No-ops on subsequent calls for the same repository this session.
    """
    db_name = repo_to_db_name(repository_id)
    if db_name in _initialised_dbs:
        return

    pool = await get_pool(repository_id)
    async with pool.acquire() as conn:
        async with conn.cursor() as cur:
            for sql in _CREATE_TABLES_SQL:
                await cur.execute(sql)
            await _apply_column_migrations(cur)

    _initialised_dbs.add(db_name)
    logging.info(f"✅ Tables verified/created in: {db_name}")