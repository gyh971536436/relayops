"""基于 SQLite/PostgreSQL 的 LangGraph 持久 Checkpointer 与独立 Artifact Store。

SQLite 只保存一次 investigation 的内部恢复状态，不拥有 Incident、Task、Lease、
Approval 等业务事实；生产多实例使用独立 schema 的 PostgreSQL Saver。
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import sqlite3
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from inspect import isawaitable
from pathlib import Path
from typing import Any

from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.base import (
    WRITES_IDX_MAP,
    BaseCheckpointSaver,
    ChannelVersions,
    Checkpoint,
    CheckpointMetadata,
    CheckpointTuple,
    get_checkpoint_id,
    get_checkpoint_metadata,
)
from .telemetry import metrics


LANGGRAPH_GRAPH_VERSION = "durable-v3-langgraph-primary-v1"


class CheckpointPoolTimeout(TimeoutError):
    """LangGraph Checkpoint 连接池在规定时间内无法取得连接。"""


class PostgresCheckpointUnavailable(RuntimeError):
    """LangGraph Checkpoint PostgreSQL 暂时不可用。"""


class SQLiteCheckpointSaver(BaseCheckpointSaver):
    """只实现异步图执行所需接口，使用 typed serializer 避免 pickle。"""

    def __init__(self, path: str | Path) -> None:
        """打开或创建 SQLite 库，仅保存 LangGraph 恢复状态与独立 Artifact。"""
        super().__init__()
        self.path = str(path)
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self._connection = sqlite3.connect(self.path, check_same_thread=False)
        self._connection.execute("PRAGMA journal_mode=WAL")
        self._connection.execute("PRAGMA synchronous=NORMAL")
        self._lock = asyncio.Lock()
        self._setup()

    def _setup(self) -> None:
        """创建 checkpoint/blob/write/artifact 表，把图恢复与业务 Artifact 分开存储。"""
        self._connection.executescript("""
        CREATE TABLE IF NOT EXISTS graph_checkpoints(
          thread_id TEXT NOT NULL,checkpoint_ns TEXT NOT NULL,checkpoint_id TEXT NOT NULL,
          parent_id TEXT,checkpoint_type TEXT NOT NULL,checkpoint_blob BLOB NOT NULL,
          metadata_type TEXT NOT NULL,metadata_blob BLOB NOT NULL,
          PRIMARY KEY(thread_id,checkpoint_ns,checkpoint_id));
        CREATE TABLE IF NOT EXISTS graph_blobs(
          thread_id TEXT NOT NULL,checkpoint_ns TEXT NOT NULL,channel TEXT NOT NULL,version TEXT NOT NULL,
          value_type TEXT NOT NULL,value_blob BLOB NOT NULL,
          PRIMARY KEY(thread_id,checkpoint_ns,channel,version));
        CREATE TABLE IF NOT EXISTS graph_writes(
          thread_id TEXT NOT NULL,checkpoint_ns TEXT NOT NULL,checkpoint_id TEXT NOT NULL,
          task_id TEXT NOT NULL,write_index INT NOT NULL,channel TEXT NOT NULL,
          value_type TEXT NOT NULL,value_blob BLOB NOT NULL,task_path TEXT NOT NULL,
          PRIMARY KEY(thread_id,checkpoint_ns,checkpoint_id,task_id,write_index));
        CREATE TABLE IF NOT EXISTS graph_artifacts(
          thread_id TEXT PRIMARY KEY,state_json TEXT NOT NULL,updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP);
        """)
        self._connection.commit()

    @staticmethod
    def _scope(config: RunnableConfig) -> tuple[str, str, str | None]:
        """从 LangGraph config 取出 thread_id、命名空间和 checkpoint_id。"""
        values = config["configurable"]
        return str(values["thread_id"]), str(values.get("checkpoint_ns", "")), get_checkpoint_id(config)

    @staticmethod
    def _version(value: Any) -> str:
        """把 Channel 版本序列化为稳定 JSON 字符串，作为 blob 主键的一部分。"""
        return json.dumps(value, sort_keys=True, default=str)

    async def aput(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        """持久化一次图 Checkpoint 及其 Channel 值，供动态调查中断后恢复。"""
        thread_id, namespace, parent_id = self._scope(config)
        copied = checkpoint.copy()
        values = copied.pop("channel_values", {})
        checkpoint_type, checkpoint_blob = self.serde.dumps_typed(copied)
        metadata_type, metadata_blob = self.serde.dumps_typed(get_checkpoint_metadata(config, metadata))
        async with self._lock:
            for channel, version in new_versions.items():
                value_type, value_blob = self.serde.dumps_typed(values[channel]) if channel in values else ("empty", b"")
                self._connection.execute(
                    "INSERT OR REPLACE INTO graph_blobs VALUES(?,?,?,?,?,?)",
                    (thread_id, namespace, channel, self._version(version), value_type, value_blob),
                )
            self._connection.execute(
                "INSERT OR REPLACE INTO graph_checkpoints VALUES(?,?,?,?,?,?,?,?)",
                (thread_id, namespace, checkpoint["id"], parent_id, checkpoint_type, checkpoint_blob, metadata_type, metadata_blob),
            )
            self._connection.commit()
        return {"configurable": {"thread_id": thread_id, "checkpoint_ns": namespace, "checkpoint_id": checkpoint["id"]}}

    async def aput_writes(
        self,
        config: RunnableConfig,
        writes: Sequence[tuple[str, Any]],
        task_id: str,
        task_path: str = "",
    ) -> None:
        """写入节点 pending writes，支持 LangGraph 在中断点重放未提交的副作用。"""
        thread_id, namespace, checkpoint_id = self._scope(config)
        if checkpoint_id is None:
            raise ValueError("checkpoint_id is required for pending writes")
        async with self._lock:
            for index, (channel, value) in enumerate(writes):
                write_index = WRITES_IDX_MAP.get(channel, index)
                value_type, value_blob = self.serde.dumps_typed(value)
                command = "INSERT OR REPLACE" if write_index < 0 else "INSERT OR IGNORE"
                self._connection.execute(
                    f"{command} INTO graph_writes VALUES(?,?,?,?,?,?,?,?,?)",
                    (thread_id, namespace, checkpoint_id, task_id, write_index, channel, value_type, value_blob, task_path),
                )
            self._connection.commit()

    async def aget_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        """读取指定或最新 Checkpoint，供 resume 与 Shadow 结果组装。"""
        thread_id, namespace, checkpoint_id = self._scope(config)
        async with self._lock:
            if checkpoint_id:
                row = self._connection.execute(
                    "SELECT checkpoint_id,parent_id,checkpoint_type,checkpoint_blob,metadata_type,metadata_blob "
                    "FROM graph_checkpoints WHERE thread_id=? AND checkpoint_ns=? AND checkpoint_id=?",
                    (thread_id, namespace, checkpoint_id),
                ).fetchone()
            else:
                row = self._connection.execute(
                    "SELECT checkpoint_id,parent_id,checkpoint_type,checkpoint_blob,metadata_type,metadata_blob "
                    "FROM graph_checkpoints WHERE thread_id=? AND checkpoint_ns=? ORDER BY checkpoint_id DESC LIMIT 1",
                    (thread_id, namespace),
                ).fetchone()
            if row is None:
                return None
            return self._tuple(thread_id, namespace, row)

    def _tuple(self, thread_id: str, namespace: str, row: tuple[Any, ...]) -> CheckpointTuple:
        """把 SQLite 行还原为 LangGraph CheckpointTuple，包含 Channel 值与 pending writes。"""
        checkpoint_id, parent_id, checkpoint_type, checkpoint_blob, metadata_type, metadata_blob = row
        checkpoint = self.serde.loads_typed((checkpoint_type, checkpoint_blob))
        channel_values: dict[str, Any] = {}
        for channel, version in checkpoint.get("channel_versions", {}).items():
            blob = self._connection.execute(
                "SELECT value_type,value_blob FROM graph_blobs WHERE thread_id=? AND checkpoint_ns=? AND channel=? AND version=?",
                (thread_id, namespace, channel, self._version(version)),
            ).fetchone()
            if blob and blob[0] != "empty":
                channel_values[channel] = self.serde.loads_typed((blob[0], blob[1]))
        writes = self._connection.execute(
            "SELECT task_id,channel,value_type,value_blob FROM graph_writes "
            "WHERE thread_id=? AND checkpoint_ns=? AND checkpoint_id=? ORDER BY task_id,write_index",
            (thread_id, namespace, checkpoint_id),
        ).fetchall()
        saved_config: RunnableConfig = {"configurable": {
            "thread_id": thread_id, "checkpoint_ns": namespace, "checkpoint_id": checkpoint_id,
        }}
        parent = None if not parent_id else {"configurable": {
            "thread_id": thread_id, "checkpoint_ns": namespace, "checkpoint_id": parent_id,
        }}
        return CheckpointTuple(
            config=saved_config,
            checkpoint=checkpoint | {"channel_values": channel_values},
            metadata=self.serde.loads_typed((metadata_type, metadata_blob)),
            parent_config=parent,
            pending_writes=[(task, channel, self.serde.loads_typed((kind, blob))) for task, channel, kind, blob in writes],
        )

    async def alist(
        self,
        config: RunnableConfig | None,
        *,
        filter: dict[str, Any] | None = None,
        before: RunnableConfig | None = None,
        limit: int | None = None,
    ) -> AsyncIterator[CheckpointTuple]:
        """列出某 thread 的历史 Checkpoint，供调试动态图恢复链。"""
        if config is None:
            return
        thread_id, namespace, _ = self._scope(config)
        before_id = get_checkpoint_id(before) if before else None
        query = ("SELECT checkpoint_id,parent_id,checkpoint_type,checkpoint_blob,metadata_type,metadata_blob "
                 "FROM graph_checkpoints WHERE thread_id=? AND checkpoint_ns=?")
        params: list[Any] = [thread_id, namespace]
        if before_id:
            query += " AND checkpoint_id<?"
            params.append(before_id)
        query += " ORDER BY checkpoint_id DESC"
        if limit is not None:
            query += " LIMIT ?"
            params.append(limit)
        async with self._lock:
            rows = self._connection.execute(query, params).fetchall()
            tuples = [self._tuple(thread_id, namespace, row) for row in rows]
        for item in tuples:
            if filter and not all(item.metadata.get(key) == value for key, value in filter.items()):
                continue
            yield item

    async def save_artifact(self, thread_id: str, state: dict[str, Any]) -> None:
        """把 StageState 业务产物写入独立 Artifact 表，不混入 LangGraph Channel。"""
        body = json.dumps(state, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)
        async with self._lock:
            self._connection.execute(
                "INSERT INTO graph_artifacts(thread_id,state_json) VALUES(?,?) "
                "ON CONFLICT(thread_id) DO UPDATE SET state_json=excluded.state_json,updated_at=CURRENT_TIMESTAMP",
                (thread_id, body),
            )
            self._connection.commit()

    async def load_artifact(self, thread_id: str) -> dict[str, Any] | None:
        """读取该调查的 StageState Artifact，供动态图节点复用官方阶段产物。"""
        async with self._lock:
            row = self._connection.execute("SELECT state_json FROM graph_artifacts WHERE thread_id=?", (thread_id,)).fetchone()
        return json.loads(row[0]) if row else None

    async def close(self) -> None:
        """关闭 SQLite 连接，供 Worker 与评测进程退出时回收。"""
        async with self._lock:
            self._connection.close()


class PostgresCheckpointSaver(BaseCheckpointSaver):
    """共享 PostgreSQL LangGraph Checkpointer。

    该实现只保存 LangGraph 的节点状态和独立 Artifact，不读取或复制 Core 的
    AgentTask、Lease、Approval、Execution 表。连接池和表结构都位于独立 schema，
    因此多个 Agent Worker 可以用同一个 thread_id 恢复同一条调查。
    """

    _schema_pattern = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")

    def __init__(
        self,
        dsn: str,
        *,
        schema: str = "langgraph",
        min_size: int = 1,
        max_size: int = 8,
        acquire_timeout: float = 2.0,
        statement_timeout_ms: int = 5_000,
        max_idle_seconds: float = 300.0,
        max_lifetime_seconds: float = 1_800.0,
        pool_factory: Any | None = None,
    ) -> None:
        """保存连接池参数；真正连接数据库和 setup 在异步 startup 阶段执行。"""
        super().__init__()
        if not dsn.strip():
            raise ValueError("Postgres checkpoint DSN must not be empty")
        if not self._schema_pattern.fullmatch(schema):
            raise ValueError("Postgres checkpoint schema must be a lowercase identifier")
        if min_size < 0 or max_size < 1 or min_size > max_size:
            raise ValueError("checkpoint pool requires 0 <= min_size <= max_size")
        if acquire_timeout <= 0 or statement_timeout_ms < 1:
            raise ValueError("checkpoint timeouts must be positive")
        self.dsn = dsn
        self.schema = schema
        self.min_size = min_size
        self.max_size = max_size
        self.acquire_timeout = acquire_timeout
        self.statement_timeout_ms = statement_timeout_ms
        self.max_idle_seconds = max_idle_seconds
        self.max_lifetime_seconds = max_lifetime_seconds
        self._pool_factory = pool_factory
        self._pool: Any | None = None
        self._setup_lock = asyncio.Lock()
        self._setup_done = False

    @classmethod
    def from_env(cls) -> "PostgresCheckpointSaver":
        """从独立的 LANGGRAPH_* 环境变量构造连接池，避免复用 Core 池配置。"""
        def integer(name: str, default: int) -> int:
            return int(os.getenv(name, str(default)))

        def number(name: str, default: float) -> float:
            return float(os.getenv(name, str(default)))

        return cls(
            os.getenv(
                "LANGGRAPH_POSTGRES_DSN",
                os.getenv("DATABASE_URL", "postgres://relayops:relayops@localhost:5432/relayops?sslmode=disable"),
            ),
            schema=os.getenv("LANGGRAPH_POSTGRES_SCHEMA", "langgraph"),
            min_size=integer("LANGGRAPH_DB_MIN_CONNS", 1),
            max_size=integer("LANGGRAPH_DB_MAX_CONNS", 8),
            acquire_timeout=number("LANGGRAPH_DB_ACQUIRE_TIMEOUT", 2.0),
            statement_timeout_ms=integer("LANGGRAPH_DB_STATEMENT_TIMEOUT_MS", 5_000),
            max_idle_seconds=number("LANGGRAPH_DB_MAX_IDLE", 300.0),
            max_lifetime_seconds=number("LANGGRAPH_DB_MAX_LIFETIME", 1_800.0),
        )

    @property
    def pool(self) -> Any | None:
        """返回底层连接池，仅用于健康检查和测试，不暴露业务查询能力。"""
        return self._pool

    def _qualified(self, table: str) -> str:
        """生成已经过 schema 校验的表名，避免把环境变量直接拼进 SQL。"""
        return f'"{self.schema}"."{table}"'

    async def _open_pool(self) -> None:
        """按独立连接池参数打开 psycopg_pool；依赖缺失时给出明确安装提示。"""
        if self._pool is not None:
            return
        factory = self._pool_factory
        if factory is None:
            try:
                from psycopg_pool import AsyncConnectionPool
            except ImportError as exc:  # pragma: no cover - Docker/生产依赖提供
                raise RuntimeError("PostgreSQL Checkpointer requires psycopg[binary,pool]") from exc
            factory = AsyncConnectionPool
        self._pool = factory(
            conninfo=self.dsn,
            min_size=self.min_size,
            max_size=self.max_size,
            timeout=self.acquire_timeout,
            max_idle=self.max_idle_seconds,
            max_lifetime=self.max_lifetime_seconds,
            open=False,
        )
        opened = self._pool.open()
        if isawaitable(opened):
            await opened

    @asynccontextmanager
    async def _connection(self) -> AsyncIterator[Any]:
        """获取连接并设置 statement timeout；池耗尽必须快速失败。"""
        await self._open_pool()
        assert self._pool is not None
        try:
            async with self._pool.connection(timeout=self.acquire_timeout) as connection:
                await connection.execute(
                    "SELECT set_config('statement_timeout', %s, false)",
                    (str(self.statement_timeout_ms),),
                )
                yield connection
        except TimeoutError as exc:
            metrics.inc("checkpoint_pool", "timeout")
            raise CheckpointPoolTimeout("LangGraph checkpoint pool acquisition timed out") from exc
        except PostgresCheckpointUnavailable:
            raise
        except Exception as exc:
            metrics.inc("checkpoint_pool", "error")
            raise PostgresCheckpointUnavailable("LangGraph checkpoint PostgreSQL is unavailable") from exc

    @staticmethod
    async def _fetchone(connection: Any, query: str, params: Sequence[Any] = ()) -> Any:
        """兼容 psycopg AsyncCursor 的单行查询辅助函数。"""
        cursor = await connection.execute(query, params)
        return await cursor.fetchone()

    async def setup(self) -> None:
        """幂等创建独立 schema、表和索引；多个 Worker 并发启动时安全执行。"""
        async with self._setup_lock:
            if self._setup_done:
                return
            await self._open_pool()
            async with self._connection() as connection:
                async with connection.transaction():
                    await connection.execute(f'CREATE SCHEMA IF NOT EXISTS "{self.schema}"')
                    await connection.execute(
                        f"""CREATE TABLE IF NOT EXISTS {self._qualified('graph_checkpoints')}(
                          thread_id TEXT NOT NULL, checkpoint_ns TEXT NOT NULL, checkpoint_id TEXT NOT NULL,
                          parent_id TEXT, graph_version TEXT NOT NULL DEFAULT '{LANGGRAPH_GRAPH_VERSION}',
                          checkpoint_type TEXT NOT NULL, checkpoint_blob BYTEA NOT NULL,
                          metadata_type TEXT NOT NULL, metadata_blob BYTEA NOT NULL,
                          created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                          PRIMARY KEY(thread_id, checkpoint_ns, checkpoint_id))"""
                    )
                    await connection.execute(
                        f"ALTER TABLE {self._qualified('graph_checkpoints')} "
                        f"ADD COLUMN IF NOT EXISTS graph_version TEXT NOT NULL DEFAULT '{LANGGRAPH_GRAPH_VERSION}'",
                    )
                    await connection.execute(
                        f"ALTER TABLE {self._qualified('graph_checkpoints')} "
                        "ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT now()"
                    )
                    await connection.execute(
                        f"""CREATE TABLE IF NOT EXISTS {self._qualified('graph_blobs')}(
                          thread_id TEXT NOT NULL, checkpoint_ns TEXT NOT NULL, channel TEXT NOT NULL,
                          version TEXT NOT NULL, value_type TEXT NOT NULL, value_blob BYTEA NOT NULL,
                          PRIMARY KEY(thread_id, checkpoint_ns, channel, version))"""
                    )
                    await connection.execute(
                        f"""CREATE TABLE IF NOT EXISTS {self._qualified('graph_writes')}(
                          thread_id TEXT NOT NULL, checkpoint_ns TEXT NOT NULL, checkpoint_id TEXT NOT NULL,
                          task_id TEXT NOT NULL, write_index INT NOT NULL, channel TEXT NOT NULL,
                          value_type TEXT NOT NULL, value_blob BYTEA NOT NULL, task_path TEXT NOT NULL,
                          PRIMARY KEY(thread_id, checkpoint_ns, checkpoint_id, task_id, write_index))"""
                    )
                    await connection.execute(
                        f"""CREATE TABLE IF NOT EXISTS {self._qualified('graph_artifacts')}(
                          thread_id TEXT PRIMARY KEY, state_json JSONB NOT NULL,
                          updated_at TIMESTAMPTZ NOT NULL DEFAULT now())"""
                    )
                    await connection.execute(
                        f"CREATE INDEX IF NOT EXISTS \"{self.schema}\".graph_checkpoints_created_at_idx "
                        f"ON {self._qualified('graph_checkpoints')}(created_at)"
                    )
            self._setup_done = True
            metrics.inc("checkpoint_setup", "success")

    @staticmethod
    def _scope(config: RunnableConfig) -> tuple[str, str, str | None, str]:
        """读取 thread、namespace、checkpoint 和 graph version，写入恢复边界。"""
        values = config["configurable"]
        return (
            str(values["thread_id"]),
            str(values.get("checkpoint_ns", "")),
            get_checkpoint_id(config),
            str(values.get("graph_version", LANGGRAPH_GRAPH_VERSION)),
        )

    @staticmethod
    def _version(value: Any) -> str:
        """把 LangGraph Channel 版本转成稳定键。"""
        return json.dumps(value, sort_keys=True, default=str)

    async def aput(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        """事务写入 checkpoint、channel blob 和 graph version。"""
        await self.setup()
        thread_id, namespace, parent_id, graph_version = self._scope(config)
        copied = checkpoint.copy()
        values = copied.pop("channel_values", {})
        checkpoint_type, checkpoint_blob = self.serde.dumps_typed(copied)
        metadata_type, metadata_blob = self.serde.dumps_typed(get_checkpoint_metadata(config, metadata))
        async with self._connection() as connection:
            async with connection.transaction():
                for channel, version in new_versions.items():
                    value_type, value_blob = self.serde.dumps_typed(values[channel]) if channel in values else ("empty", b"")
                    await connection.execute(
                        f"INSERT INTO {self._qualified('graph_blobs')} "
                        "(thread_id,checkpoint_ns,channel,version,value_type,value_blob) VALUES(%s,%s,%s,%s,%s,%s) "
                        "ON CONFLICT(thread_id,checkpoint_ns,channel,version) DO UPDATE SET value_type=EXCLUDED.value_type,value_blob=EXCLUDED.value_blob",
                        (thread_id, namespace, channel, self._version(version), value_type, value_blob),
                    )
                await connection.execute(
                    f"INSERT INTO {self._qualified('graph_checkpoints')} "
                    "(thread_id,checkpoint_ns,checkpoint_id,parent_id,graph_version,checkpoint_type,checkpoint_blob,metadata_type,metadata_blob) "
                    "VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s) "
                    "ON CONFLICT(thread_id,checkpoint_ns,checkpoint_id) DO UPDATE SET parent_id=EXCLUDED.parent_id,graph_version=EXCLUDED.graph_version,checkpoint_blob=EXCLUDED.checkpoint_blob,metadata_type=EXCLUDED.metadata_type,metadata_blob=EXCLUDED.metadata_blob",
                    (thread_id, namespace, checkpoint["id"], parent_id, graph_version, checkpoint_type, checkpoint_blob, metadata_type, metadata_blob),
                )
        return {"configurable": {"thread_id": thread_id, "checkpoint_ns": namespace, "checkpoint_id": checkpoint["id"], "graph_version": graph_version}}

    async def aput_writes(
        self,
        config: RunnableConfig,
        writes: Sequence[tuple[str, Any]],
        task_id: str,
        task_path: str = "",
    ) -> None:
        """事务写入 pending writes，支持中断后的安全重放。"""
        await self.setup()
        thread_id, namespace, checkpoint_id, _ = self._scope(config)
        if checkpoint_id is None:
            raise ValueError("checkpoint_id is required for pending writes")
        async with self._connection() as connection:
            async with connection.transaction():
                for index, (channel, value) in enumerate(writes):
                    write_index = WRITES_IDX_MAP.get(channel, index)
                    value_type, value_blob = self.serde.dumps_typed(value)
                    action = "DO UPDATE SET value_type=EXCLUDED.value_type,value_blob=EXCLUDED.value_blob,task_path=EXCLUDED.task_path" if write_index < 0 else "DO NOTHING"
                    await connection.execute(
                        f"INSERT INTO {self._qualified('graph_writes')} "
                        "(thread_id,checkpoint_ns,checkpoint_id,task_id,write_index,channel,value_type,value_blob,task_path) "
                        f"VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(thread_id,checkpoint_ns,checkpoint_id,task_id,write_index) {action}",
                        (thread_id, namespace, checkpoint_id, task_id, write_index, channel, value_type, value_blob, task_path),
                    )

    async def aget_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        """读取指定或最新 checkpoint，并恢复所有 channel 与 pending writes。"""
        await self.setup()
        thread_id, namespace, checkpoint_id, _ = self._scope(config)
        async with self._connection() as connection:
            if checkpoint_id:
                row = await self._fetchone(
                    connection,
                    f"SELECT checkpoint_id,parent_id,graph_version,checkpoint_type,checkpoint_blob,metadata_type,metadata_blob,created_at "
                    f"FROM {self._qualified('graph_checkpoints')} WHERE thread_id=%s AND checkpoint_ns=%s AND checkpoint_id=%s",
                    (thread_id, namespace, checkpoint_id),
                )
            else:
                row = await self._fetchone(
                    connection,
                    f"SELECT checkpoint_id,parent_id,graph_version,checkpoint_type,checkpoint_blob,metadata_type,metadata_blob,created_at "
                    f"FROM {self._qualified('graph_checkpoints')} WHERE thread_id=%s AND checkpoint_ns=%s ORDER BY created_at DESC,checkpoint_id DESC LIMIT 1",
                    (thread_id, namespace),
                )
            if row is None:
                return None
            return await self._tuple(connection, thread_id, namespace, row)

    async def _tuple(self, connection: Any, thread_id: str, namespace: str, row: Sequence[Any]) -> CheckpointTuple:
        """把 PostgreSQL 行和 blob 还原为 LangGraph CheckpointTuple。"""
        checkpoint_id, parent_id, graph_version, checkpoint_type, checkpoint_blob, metadata_type, metadata_blob, _ = row
        checkpoint = self.serde.loads_typed((checkpoint_type, bytes(checkpoint_blob)))
        channel_values: dict[str, Any] = {}
        for channel, version in checkpoint.get("channel_versions", {}).items():
            blob = await self._fetchone(
                connection,
                f"SELECT value_type,value_blob FROM {self._qualified('graph_blobs')} WHERE thread_id=%s AND checkpoint_ns=%s AND channel=%s AND version=%s",
                (thread_id, namespace, channel, self._version(version)),
            )
            if blob and blob[0] != "empty":
                channel_values[channel] = self.serde.loads_typed((blob[0], bytes(blob[1])))
        writes_cursor = await connection.execute(
            f"SELECT task_id,channel,value_type,value_blob FROM {self._qualified('graph_writes')} "
            "WHERE thread_id=%s AND checkpoint_ns=%s AND checkpoint_id=%s ORDER BY task_id,write_index",
            (thread_id, namespace, checkpoint_id),
        )
        writes = await writes_cursor.fetchall()
        saved_config: RunnableConfig = {"configurable": {
            "thread_id": thread_id, "checkpoint_ns": namespace, "checkpoint_id": checkpoint_id,
            "graph_version": graph_version,
        }}
        parent = None if not parent_id else {"configurable": {
            "thread_id": thread_id, "checkpoint_ns": namespace, "checkpoint_id": parent_id,
            "graph_version": graph_version,
        }}
        return CheckpointTuple(
            config=saved_config,
            checkpoint=checkpoint | {"channel_values": channel_values},
            metadata=self.serde.loads_typed((metadata_type, bytes(metadata_blob))),
            parent_config=parent,
            pending_writes=[
                (task, channel, self.serde.loads_typed((kind, bytes(blob))))
                for task, channel, kind, blob in writes
            ],
        )

    async def alist(
        self,
        config: RunnableConfig | None,
        *,
        filter: dict[str, Any] | None = None,
        before: RunnableConfig | None = None,
        limit: int | None = None,
    ) -> AsyncIterator[CheckpointTuple]:
        """按时间倒序列出指定 thread 的历史 checkpoint。"""
        if config is None:
            return
        await self.setup()
        thread_id, namespace, _, _ = self._scope(config)
        before_id = get_checkpoint_id(before) if before else None
        query = (
            f"SELECT checkpoint_id,parent_id,graph_version,checkpoint_type,checkpoint_blob,metadata_type,metadata_blob,created_at "
            f"FROM {self._qualified('graph_checkpoints')} WHERE thread_id=%s AND checkpoint_ns=%s"
        )
        params: list[Any] = [thread_id, namespace]
        if before_id:
            query += " AND checkpoint_id < %s"
            params.append(before_id)
        query += " ORDER BY created_at DESC,checkpoint_id DESC"
        if limit is not None:
            query += " LIMIT %s"
            params.append(limit)
        async with self._connection() as connection:
            cursor = await connection.execute(query, params)
            rows = await cursor.fetchall()
            tuples = [await self._tuple(connection, thread_id, namespace, row) for row in rows]
        for item in tuples:
            if filter and not all(item.metadata.get(key) == value for key, value in filter.items()):
                continue
            yield item

    async def save_artifact(self, thread_id: str, state: dict[str, Any]) -> None:
        """把 StageState JSON 保存到独立 Artifact 表。"""
        await self.setup()
        async with self._connection() as connection:
            await connection.execute(
                f"INSERT INTO {self._qualified('graph_artifacts')}(thread_id,state_json) VALUES(%s,%s::jsonb) "
                "ON CONFLICT(thread_id) DO UPDATE SET state_json=EXCLUDED.state_json,updated_at=now()",
                (thread_id, json.dumps(state, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)),
            )

    async def load_artifact(self, thread_id: str) -> dict[str, Any] | None:
        """读取独立业务 Artifact，不把证据正文混入 LangGraph Channel。"""
        await self.setup()
        async with self._connection() as connection:
            row = await self._fetchone(
                connection,
                f"SELECT state_json FROM {self._qualified('graph_artifacts')} WHERE thread_id=%s",
                (thread_id,),
            )
        if not row:
            return None
        value = row[0]
        return json.loads(value) if isinstance(value, str) else value

    async def health_check(self) -> bool:
        """用短查询探测连接池和数据库；失败只返回 false，不吞掉业务异常。"""
        try:
            await self._open_pool()
            async with self._connection() as connection:
                await self._fetchone(connection, "SELECT 1")
            metrics.inc("checkpoint_health", "ok")
            return True
        except Exception:
            metrics.inc("checkpoint_health", "error")
            return False

    async def cleanup_terminated(
        self,
        thread_ids: Sequence[str],
        *,
        retention: timedelta = timedelta(days=7),
        now: datetime | None = None,
    ) -> int:
        """异步清理已由 Core 确认终止且超过保留期的 thread，不进入热路径。"""
        if not thread_ids:
            return 0
        if len(thread_ids) > 500:
            raise ValueError("cleanup accepts at most 500 thread ids per batch")
        await self.setup()
        cutoff = (now or datetime.now(timezone.utc)) - retention
        async with self._connection() as connection:
            async with connection.transaction():
                ids = list(thread_ids)
                old_cursor = await connection.execute(
                    f"SELECT checkpoint_id FROM {self._qualified('graph_checkpoints')} "
                    "WHERE thread_id = ANY(%s) AND created_at < %s",
                    (ids, cutoff),
                )
                old_rows = await old_cursor.fetchall()
                old_checkpoint_ids = [row[0] for row in old_rows]
                if not old_checkpoint_ids:
                    return 0
                await connection.execute(
                    f"DELETE FROM {self._qualified('graph_writes')} "
                    "WHERE thread_id = ANY(%s) AND checkpoint_id = ANY(%s)",
                    (ids, old_checkpoint_ids),
                )
                result = await connection.execute(
                    f"DELETE FROM {self._qualified('graph_checkpoints')} WHERE thread_id = ANY(%s) AND created_at < %s",
                    (ids, cutoff),
                )
                # 只有 thread 已没有任何 checkpoint 时才删除 Artifact；若仍有新 checkpoint，
                # 保留它供 Worker 恢复，blob 也不做激进删除，交给下一次低峰清理。
                await connection.execute(
                    f"DELETE FROM {self._qualified('graph_blobs')} b "
                    "WHERE b.thread_id = ANY(%s) AND NOT EXISTS "
                    f"(SELECT 1 FROM {self._qualified('graph_checkpoints')} c WHERE c.thread_id=b.thread_id)",
                    (ids,),
                )
                await connection.execute(
                    f"DELETE FROM {self._qualified('graph_artifacts')} a "
                    "WHERE a.thread_id = ANY(%s) AND NOT EXISTS "
                    f"(SELECT 1 FROM {self._qualified('graph_checkpoints')} c WHERE c.thread_id=a.thread_id)",
                    (ids,),
                )
        metrics.inc("checkpoint_cleanup", "completed")
        return len(old_rows) if result is not None else 0

    async def close(self) -> None:
        """关闭共享连接池；允许重复关闭。"""
        if self._pool is None:
            return
        closed = self._pool.close()
        if isawaitable(closed):
            await closed
        self._pool = None
        self._setup_done = False
