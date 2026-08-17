from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

import pytest

from app.langgraph_checkpoint import (
    CheckpointPoolTimeout,
    PostgresCheckpointSaver,
)


class FakeCursor:
    async def fetchone(self):
        return (1,)

    async def fetchall(self):
        return []


class FakeTransaction:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        return False


class RecordingConnection:
    def __init__(self) -> None:
        self.queries: list[str] = []

    async def execute(self, query, _params=()):
        self.queries.append(str(query))
        return FakeCursor()

    def transaction(self):
        return FakeTransaction()


class RecordingPool:
    def __init__(self, **_kwargs) -> None:
        self.connection_value = RecordingConnection()
        self.opened = False
        self.closed = False

    async def open(self):
        self.opened = True

    @asynccontextmanager
    async def connection(self, timeout):
        assert timeout > 0
        yield self.connection_value

    async def close(self):
        self.closed = True


class TimeoutPool(RecordingPool):
    @asynccontextmanager
    async def connection(self, timeout):
        raise TimeoutError("pool exhausted")
        yield  # pragma: no cover


def pool_factory(pool):
    return lambda **_kwargs: pool


@pytest.mark.asyncio
async def test_postgres_setup_is_idempotent_when_workers_start_together() -> None:
    pool = RecordingPool()
    saver = PostgresCheckpointSaver(
        "postgres://example",
        pool_factory=pool_factory(pool),
    )

    await asyncio.gather(saver.setup(), saver.setup())
    assert pool.opened is True
    assert sum('CREATE SCHEMA IF NOT EXISTS "langgraph"' in item for item in pool.connection_value.queries) == 1
    assert any('CREATE TABLE IF NOT EXISTS "langgraph"."graph_checkpoints"' in item for item in pool.connection_value.queries)
    assert await saver.health_check() is True
    await saver.close()
    assert pool.closed is True


@pytest.mark.asyncio
async def test_postgres_pool_exhaustion_fails_fast_with_typed_error() -> None:
    saver = PostgresCheckpointSaver(
        "postgres://example",
        acquire_timeout=0.05,
        pool_factory=pool_factory(TimeoutPool()),
    )

    with pytest.raises(CheckpointPoolTimeout, match="pool acquisition timed out"):
        await saver.setup()
    assert await saver.health_check() is False


def test_postgres_checkpoint_configuration_rejects_unsafe_schema() -> None:
    with pytest.raises(ValueError, match="schema"):
        PostgresCheckpointSaver("postgres://example", schema="langgraph;drop")
