"""End-to-end validation of the RevertX ledger against a LIVE PostgreSQL server.

The default suite stays green without a database: these tests are opt-in and
skip unless ``REVERTX_TEST_PG_URL`` is set, e.g.::

    REVERTX_TEST_PG_URL=postgresql+asyncpg://user:pass@127.0.0.1:5432/revertx_e2e \
        uv run pytest tests/test_postgres_e2e.py -v

Unlike ``test_postgres_ledger.py`` (dialect/DDL unit tests), this module
executes the real ledger runtime — schema provisioning, OCC snapshots,
``SELECT ... FOR UPDATE`` run serialization, atomic rollback locks, and the
crash-recovery sweep — against an actual PostgreSQL server.
"""

from __future__ import annotations

import asyncio
import os
from datetime import UTC, datetime, timedelta
from typing import Any, Literal

import pytest
from sqlalchemy import text, update

from revertx.core.ledger import (
    AgentRunRow,
    ApprovalRequestRow,
    Base,
    LedgerStore,
    RollbackLogRow,
    render_postgres_ddl,
)
from revertx.core.models import (
    ApprovalDecision,
    RecoveryContract,
    RunStatus,
    SnapshotData,
    StepStatus,
    compute_state_hash,
)
from revertx.core.rollback import RollbackEngine

CORE_TABLES = ("agent_runs", "action_logs", "approval_requests", "rollback_logs")


@pytest.fixture
async def pg_ledger() -> Any:
    """Yield a LedgerStore bound to a live, freshly-initialized PostgreSQL DB."""
    url = os.environ.get("REVERTX_TEST_PG_URL", "").strip()
    if not url:
        pytest.skip("REVERTX_TEST_PG_URL not set; live PostgreSQL validation skipped")

    ledger = LedgerStore(url)
    try:
        async with ledger._engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
    except Exception as exc:  # pragma: no cover - environment dependent
        await ledger.close()
        pytest.skip(f"PostgreSQL not reachable via REVERTX_TEST_PG_URL: {exc}")

    # Fresh slate per test so the suite is re-runnable against one database.
    async with ledger._engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
    await ledger.init_schema()
    yield ledger
    await ledger.close()


async def test_postgres_raw_ddl_provisions_all_tables(pg_ledger: LedgerStore) -> None:
    """render_postgres_ddl() executes on a live server and creates every ledger table."""
    expected = set(Base.metadata.tables)

    async with pg_ledger._engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
        for statement in render_postgres_ddl().split(";"):
            if statement.strip():
                await conn.execute(text(statement))
        rows = (
            await conn.execute(
                text("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")
            )
        ).fetchall()
        actual = {row[0] for row in rows}

    assert expected.issubset(actual), f"missing tables on live PG: {expected - actual}"

    # OCC columns must exist as real columns, not just in compiled SQL text.
    async with pg_ledger._engine.connect() as conn:
        occ_cols = (
            await conn.execute(
                text(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE table_name = 'action_logs' AND column_name IN "
                    "('version_before', 'version_after', "
                    "'state_hash_before', 'state_hash_after')"
                )
            )
        ).fetchall()
    assert {row[0] for row in occ_cols} == {
        "version_before",
        "version_after",
        "state_hash_before",
        "state_hash_after",
    }

    # Re-apply metadata-managed schema (indexes etc.) for subsequent tests.
    await pg_ledger.init_schema()


async def test_postgres_full_saga_lifecycle_roundtrip(pg_ledger: LedgerStore) -> None:
    """Run → intent → execute → compensate transitions with OCC fields on live PG."""
    run = await pg_ledger.create_run("ops-agent", run_id="pg-run-lifecycle")
    assert run.status == RunStatus.RUNNING

    before = SnapshotData(
        target_resource="order:402",
        state={"order_id": 402, "status": "Shipped"},
        version=1,
    )
    step = await pg_ledger.record_action_intent(
        run_id=run.run_id,
        tool_name="update_order_status",
        recovery_contract=RecoveryContract.COMPENSATABLE,
        arguments={"order_id": 402, "new_status": "Cancelled"},
        before_snapshot=before,
        compensator_name="update_order_status",
    )
    assert step.status == StepStatus.PENDING
    assert step.version_before == 1
    assert step.state_hash_before == compute_state_hash(before.state)

    step = await pg_ledger.transition_step_status(step.step_id, StepStatus.EXECUTING)
    assert step.status == StepStatus.EXECUTING

    after = SnapshotData(
        target_resource="order:402",
        state={"order_id": 402, "status": "Cancelled"},
        version=2,
    )
    step = await pg_ledger.transition_step_status(
        step.step_id, StepStatus.EXECUTED, after_snapshot=after
    )
    assert step.status == StepStatus.EXECUTED
    assert step.version_after == 2
    assert step.state_hash_after == compute_state_hash(after.state)

    # Approval + rollback rows persist alongside the step.
    async with pg_ledger.session_factory() as session:
        session.add(
            ApprovalRequestRow(
                approval_id="app-pg-1",
                step_id=step.step_id,
                channel="telegram",
                action_hash="b" * 64,
                target_resource="order:402",
                decision=ApprovalDecision.PENDING.value,
                expires_at=datetime.now(UTC) + timedelta(minutes=2),
            )
        )
        session.add(
            RollbackLogRow(
                rollback_id="rb-pg-1",
                run_id=run.run_id,
                step_id=step.step_id,
                idempotency_key=f"{run.run_id}:{step.step_id}:rollback",
                outcome="COMPENSATED",
                executed_at=datetime.now(UTC),
            )
        )
        await session.commit()

    step = await pg_ledger.transition_step_status(
        step.step_id, StepStatus.COMPENSATING
    )
    await pg_ledger.update_run_status(run.run_id, RunStatus.COMPENSATING)

    actions = await pg_ledger.get_run_actions(run.run_id)
    assert [a.step_id for a in actions] == [step.step_id]

    approvals = await pg_ledger.get_run_approvals(run.run_id)
    assert [a.approval_id for a in approvals] == ["app-pg-1"]

    rollbacks = await pg_ledger.get_run_rollbacks(run.run_id)
    assert [r.rollback_id for r in rollbacks] == ["rb-pg-1"]

    runs = await pg_ledger.list_runs()
    assert "pg-run-lifecycle" in [r.run_id for r in runs]


async def test_postgres_atomic_rollback_lock_and_stranded_detection(
    pg_ledger: LedgerStore,
) -> None:
    """acquire_rollback_lock is atomic; stranded-run detection sees live state."""
    run = await pg_ledger.create_run("ops-agent", run_id="pg-run-lock")

    # First worker wins the lock: RUNNING -> COMPENSATING.
    assert await pg_ledger.acquire_rollback_lock(run.run_id) is True
    # Second worker must lose: the transition is a single atomic UPDATE.
    assert await pg_ledger.acquire_rollback_lock(run.run_id) is False

    stranded = await pg_ledger.get_stranded_runs()
    assert "pg-run-lock" in [r.run_id for r in stranded]

    # rollback_logs.step_id has a real FK to action_logs — use a live step
    # (a fake step_id is rejected by the server, proving referential integrity).
    step = await pg_ledger.record_action_intent(
        run_id=run.run_id,
        tool_name="update_order_status",
        recovery_contract=RecoveryContract.COMPENSATABLE,
        arguments={"order_id": 1},
        before_snapshot=SnapshotData(
            target_resource="order:1", state={"order_id": 1}, version=1
        ),
    )
    idem_key = f"{run.run_id}:{step.step_id}:rollback"

    # Idempotent rollback logging: same key returns the original row.
    first = await pg_ledger.record_rollback_log(
        run_id=run.run_id,
        step_id=step.step_id,
        idempotency_key=idem_key,
        outcome="COMPENSATED",
    )
    second = await pg_ledger.record_rollback_log(
        run_id=run.run_id,
        step_id=step.step_id,
        idempotency_key=idem_key,
        outcome="COMPENSATED",
    )
    assert first.rollback_id == second.rollback_id
    fetched = await pg_ledger.get_rollback_by_idempotency_key(idem_key)
    assert fetched is not None
    assert fetched.rollback_id == first.rollback_id


async def test_postgres_row_locking_serializes_run_sessions(
    pg_ledger: LedgerStore,
) -> None:
    """locked_run_session uses SELECT ... FOR UPDATE to serialize writers on PG."""
    run = await pg_ledger.create_run("conc-agent", run_id="pg-run-serialize")
    order: list[str] = []

    async def writer(tag: str, delay: float) -> None:
        if delay:
            await asyncio.sleep(delay)
        async with pg_ledger.locked_run_session(run.run_id) as session:
            order.append(f"{tag}:acquired")
            await asyncio.sleep(0.4)  # hold the row lock long enough to overlap
            await session.execute(
                update(AgentRunRow)
                .where(AgentRunRow.run_id == run.run_id)
                .values(agent_name=f"held-by-{tag}")
            )
            await session.commit()
            order.append(f"{tag}:released")

    await asyncio.gather(writer("A", 0.0), writer("B", 0.15))

    # If FOR UPDATE were missing, B would interleave inside A's critical section.
    assert order == ["A:acquired", "A:released", "B:acquired", "B:released"]

    final = await pg_ledger.get_run(run.run_id)
    assert final is not None
    assert final.agent_name == "held-by-B"


class _LiveOrderStore:
    """Simulates the downstream system RevertX compensates against.

    Each step targets its own order, mirroring real sagas where steps touch
    different records. The store starts in the post-execution state:
    order 777 was executed but never compensated (crash before compensation),
    order 778 was already restored by its compensator (crash after restore).
    """

    def __init__(self, records: dict[int, tuple[dict[str, Any], int]]) -> None:
        self._records: dict[int, dict[str, Any]] = {
            order_id: {"state": dict(state), "version": version}
            for order_id, (state, version) in records.items()
        }
        self.compensator_calls: list[int] = []

    async def capture(
        self,
        tool_name: str,
        arguments: dict[str, Any],
        *,
        phase: Literal["before", "after"] = "before",
    ) -> SnapshotData:
        order_id = int(arguments["order_id"])
        record = self._records[order_id]
        return SnapshotData(
            target_resource=f"order:{order_id}",
            state=dict(record["state"]),
            version=record["version"],
        )

    async def compensate(
        self, arguments: dict[str, Any], state_before: dict[str, Any]
    ) -> None:
        order_id = int(arguments["order_id"])
        self.compensator_calls.append(order_id)
        record = self._records[order_id]
        record["state"] = dict(state_before)
        record["version"] -= 1


async def test_postgres_crash_recovery_sweep(pg_ledger: LedgerStore) -> None:
    """Simulated kill -9 mid-compensation: startup sweep resumes and finishes."""
    # Two steps, two resources — like a real multi-step saga.
    order_777_before = {"order_id": 777, "status": "Shipped"}
    order_778_before = {"order_id": 778, "status": "Pending"}

    live_store = _LiveOrderStore(
        {
            # Executed, crash happened BEFORE its compensation ran.
            777: ({"order_id": 777, "status": "Cancelled"}, 2),
            # Crash happened AFTER its compensator already restored the record.
            778: ({"order_id": 778, "status": "Pending"}, 1),
        }
    )

    run = await pg_ledger.create_run("ops-agent", run_id="pg-run-crash")

    # Step 1: crashed at COMPENSATION_PENDING (before compensation started).
    step_pending = await pg_ledger.record_action_intent(
        run_id=run.run_id,
        tool_name="update_order_status",
        recovery_contract=RecoveryContract.COMPENSATABLE,
        arguments={"order_id": 777, "new_status": "Cancelled"},
        before_snapshot=SnapshotData(
            target_resource="order:777", state=order_777_before, version=1
        ),
        compensator_name="update_order_status",
    )
    await pg_ledger.transition_step_status(step_pending.step_id, StepStatus.EXECUTING)
    await pg_ledger.transition_step_status(
        step_pending.step_id,
        StepStatus.EXECUTED,
        after_snapshot=SnapshotData(
            target_resource="order:777",
            state={"order_id": 777, "status": "Cancelled"},
            version=2,
        ),
    )
    await pg_ledger.transition_step_status(
        step_pending.step_id, StepStatus.COMPENSATION_PENDING
    )

    # Step 2: crashed mid-COMPENSATING after its state was already restored.
    step_mid = await pg_ledger.record_action_intent(
        run_id=run.run_id,
        tool_name="update_order_status",
        recovery_contract=RecoveryContract.COMPENSATABLE,
        arguments={"order_id": 778, "new_status": "Processing"},
        before_snapshot=SnapshotData(
            target_resource="order:778", state=order_778_before, version=1
        ),
        compensator_name="update_order_status",
    )
    await pg_ledger.transition_step_status(step_mid.step_id, StepStatus.EXECUTING)
    await pg_ledger.transition_step_status(
        step_mid.step_id,
        StepStatus.EXECUTED,
        after_snapshot=SnapshotData(
            target_resource="order:778",
            state={"order_id": 778, "status": "Processing"},
            version=2,
        ),
    )
    await pg_ledger.transition_step_status(step_mid.step_id, StepStatus.COMPENSATING)

    # The process "dies" here: run is stranded in COMPENSATING on live PG.
    await pg_ledger.update_run_status(run.run_id, RunStatus.COMPENSATING)
    stranded = await pg_ledger.get_stranded_runs()
    assert "pg-run-crash" in [r.run_id for r in stranded]

    # "Restart": a fresh RollbackEngine runs the startup recovery sweep.
    rollback = RollbackEngine(
        pg_ledger,
        snapshot_provider=live_store,
        compensators={"update_order_status": live_store.compensate},
    )
    reports = await rollback.recover_stranded_compensations()

    crash_reports = [r for r in reports if r.run_id == "pg-run-crash"]
    assert len(crash_reports) == 1
    report = crash_reports[0]
    assert not report.failed_steps, f"failed: {report.failed_steps}"
    assert not report.conflict_steps, f"conflict: {report.conflict_steps}"
    assert not report.manual_followup_steps, f"manual: {report.manual_followup_steps}"
    assert report.final_run_status == RunStatus.ROLLED_BACK
    assert sorted(report.compensated_steps) == sorted(
        [step_pending.step_id, step_mid.step_id]
    )

    # Only the PENDING step needs its compensator; the MID-COMPENSATING step
    # short-circuits because live state already matches before_state.
    assert live_store.compensator_calls == [777]
    # The live record was actually restored by the compensator.
    restored = await live_store.capture(
        "update_order_status", {"order_id": 777}, phase="before"
    )
    assert restored.state == order_777_before
    assert restored.version == 1

    # Durable outcome on the live server.
    final_pending = await pg_ledger.get_action(step_pending.step_id)
    final_mid = await pg_ledger.get_action(step_mid.step_id)
    assert final_pending is not None and final_pending.status == StepStatus.COMPENSATED
    assert final_mid is not None and final_mid.status == StepStatus.COMPENSATED

    rb_log = await pg_ledger.get_rollback_by_idempotency_key(
        f"{run.run_id}:{step_pending.step_id}:rollback"
    )
    assert rb_log is not None
    assert rb_log.outcome == "COMPENSATED"

    final_run = await pg_ledger.get_run(run.run_id)
    assert final_run is not None
    assert final_run.status == RunStatus.ROLLED_BACK

    # A second sweep finds nothing left to recover (no double compensation).
    reports_again = await rollback.recover_stranded_compensations()
    assert all(r.run_id != "pg-run-crash" for r in reports_again)
    assert live_store.compensator_calls == [777]
