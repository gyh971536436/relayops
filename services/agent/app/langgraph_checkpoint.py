"""基于 SQLite 的 LangGraph 持久 Checkpointer 与独立 Artifact Store。

SQLite 只保存一次 investigation 的内部恢复状态，不拥有 Incident、Task、Lease、
Approval 等业务事实。生产多实例可替换为相同接口的 PostgreSQL Saver。
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
from collections.abc import AsyncIterator, Sequence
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
