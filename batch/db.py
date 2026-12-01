import json
import os
import uuid
from pathlib import Path

try:
    import psycopg2
except ImportError:
    psycopg2 = None

BATCH_WRITER_LOCK_KEY = int(
    (Path(__file__).resolve().parents[1] / "internal/store/batch_writer_lock_key.txt").read_text()
)


class BatchCoordinator:
    """Coordinates batch ingestion progress and state transitions in PostgreSQL."""

    def __init__(self, dsn: str | None = None):
        self.dsn = dsn or os.environ.get("POSTGRES_DSN") or os.environ.get("DATABASE_URL")
        if not self.dsn:
            raise ValueError("POSTGRES_DSN or DATABASE_URL must be set")
        self._conn = None

    def _get_connection(self):
        if psycopg2 is None:
            raise RuntimeError("psycopg2 is required but not installed")
        if self._conn is None or self._conn.closed:
            self._conn = psycopg2.connect(self.dsn)
            self._conn.autocommit = True
        return self._conn

    def close(self):
        if self._conn is not None and not self._conn.closed:
            self._conn.close()
            self._conn = None

    def start_batch(
        self,
        starting_offsets: dict,
        ending_offsets: dict,
        batch_id: str | None = None,
    ) -> str:
        """Starts an ingestion batch and persists starting and ending offsets."""
        if not batch_id:
            batch_id = str(uuid.uuid4())

        conn = self._get_connection()
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO ingest_batches (batch_id, starting_offsets, ending_offsets, state)
                VALUES (%s, %s, %s, %s)
                """,
                (
                    batch_id,
                    json.dumps(starting_offsets),
                    json.dumps(ending_offsets),
                    "STARTED",
                ),
            )
        return batch_id

    def update_instant(self, batch_id: str, step: str, instant: str) -> None:
        """Updates instant timestamp and state checkpoint for a stage."""
        column_map = {
            "JOURNAL_COMMITTED": ("journal_instant", "JOURNAL_COMMITTED"),
            "journal": ("journal_instant", "JOURNAL_COMMITTED"),
            "journal_instant": ("journal_instant", "JOURNAL_COMMITTED"),
            "TRANSACTIONS_COMMITTED": ("transaction_instant", "TRANSACTIONS_COMMITTED"),
            "transaction": ("transaction_instant", "TRANSACTIONS_COMMITTED"),
            "transaction_instant": ("transaction_instant", "TRANSACTIONS_COMMITTED"),
            "POSTINGS_COMMITTED": ("posting_instant", "POSTINGS_COMMITTED"),
            "posting": ("posting_instant", "POSTINGS_COMMITTED"),
            "posting_instant": ("posting_instant", "POSTINGS_COMMITTED"),
        }

        if step not in column_map:
            raise ValueError(f"Unknown step: {step}")

        col_name, state = column_map[step]
        conn = self._get_connection()
        with conn.cursor() as cur:
            cur.execute(
                f"""
                UPDATE ingest_batches
                SET {col_name} = %s, state = %s
                WHERE batch_id = %s
                """,
                (instant, state, batch_id),
            )

    def complete_batch(self, batch_id: str) -> None:
        """Marks the batch as complete."""
        conn = self._get_connection()
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE ingest_batches
                SET state = 'COMPLETE', completed_at = clock_timestamp()
                WHERE batch_id = %s
                """,
                (batch_id,),
            )

    def get_latest_offsets(self) -> dict:
        """Returns only the latest completed batch ending offsets."""
        conn = self._get_connection()
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT starting_offsets, ending_offsets, state
                FROM ingest_batches
                WHERE state = 'COMPLETE'
                ORDER BY created_at DESC
                LIMIT 1
                """
            )
            row = cur.fetchone()
            if not row:
                return {}

            starting_offsets, ending_offsets, state = row
            return (
                ending_offsets
                if isinstance(ending_offsets, dict)
                else json.loads(ending_offsets)
            )

    def get_closing_days(self) -> list[dict]:
        conn = self._get_connection()
        with conn.cursor() as cur:
            cur.execute("""SELECT run_id, day::text, seal_offsets, canonical_offsets
                FROM close_days WHERE state = 'CLOSING' AND seal_offsets IS NOT NULL
                AND blocked_reason = '' ORDER BY day, run_id""")
            return [dict(zip(("run_id", "day", "seal_offsets", "canonical_offsets"), row))
                    for row in cur.fetchall()]

    def persist_canonical_offsets(self, run_id: str, day: str, offsets: dict) -> dict:
        conn = self._get_connection()
        with conn.cursor() as cur:
            cur.execute("""UPDATE close_days
                SET canonical_offsets = COALESCE(canonical_offsets, %s::jsonb),
                    updated_at = clock_timestamp()
                WHERE run_id = %s AND day = %s AND state = 'CLOSING'
                    AND seal_offsets IS NOT NULL AND blocked_reason = ''
                RETURNING canonical_offsets""", (json.dumps(offsets), run_id, day))
            row = cur.fetchone()
            if not row:
                raise RuntimeError("No drained closing day for canonical offsets")
            return row[0]

    def get_incomplete_batch_offsets(self) -> list[dict]:
        conn = self._get_connection()
        with conn.cursor() as cur:
            cur.execute("SELECT starting_offsets FROM ingest_batches WHERE state != 'COMPLETE'")
            return [row[0] for row in cur.fetchall()]

    def block_close_day(self, run_id: str, day: str, reason: str) -> None:
        conn = self._get_connection()
        with conn.cursor() as cur:
            cur.execute("""UPDATE close_days SET blocked_reason = %s, updated_at = clock_timestamp()
                WHERE run_id = %s AND day = %s AND state = 'CLOSING'""", (reason, run_id, day))

    def record_posting_snapshot(self, run_id, day, instant, summary):
        if not instant:
            raise RuntimeError("Missing posting snapshot instant")
        with self._get_connection().cursor() as cur:
            cur.execute("""UPDATE close_days
                SET posting_instant = COALESCE(posting_instant, %s),
                    posting_count = %s, posting_digest = %s, updated_at = clock_timestamp()
                WHERE run_id = %s AND day = %s AND state = 'CLOSING'
                    AND canonical_offsets IS NOT NULL AND blocked_reason = ''
                    AND (posting_instant IS NULL OR (posting_count = %s AND posting_digest = %s))
                RETURNING posting_instant""",
                (instant, summary["count"], summary["sum"], run_id, day, summary["count"], summary["sum"]))
            row = cur.fetchone()
            if not row:
                raise RuntimeError("Conflicting or unavailable posting snapshot")
            return row[0]

    def freeze_close_day(self, run_id, day):
        with self._get_connection().cursor() as cur:
            cur.execute("""UPDATE close_days SET state = 'FROZEN', updated_at = clock_timestamp()
                WHERE run_id = %s AND day = %s AND state = 'CLOSING' AND blocked_reason = ''
                    AND posting_instant IS NOT NULL AND posting_count IS NOT NULL
                    AND posting_digest IS NOT NULL RETURNING day""", (run_id, day))
            if not cur.fetchone():
                raise RuntimeError("No posting snapshot to freeze")

    def get_protected_posting_dates(self):
        with self._get_connection().cursor() as cur:
            cur.execute("""SELECT DISTINCT day::text FROM close_days
                WHERE state IN ('FROZEN', 'COMPLETE')
                    OR (state = 'CLOSING' AND posting_instant IS NOT NULL)""")
            return {row[0] for row in cur.fetchall()}

    def get_settlement_days(self, day):
        with self._get_connection().cursor() as cur:
            cur.execute("""SELECT run_id, day::text FROM close_days
                WHERE day = %s AND state = 'FROZEN' AND blocked_reason = ''
                    AND seal_offsets IS NOT NULL AND canonical_offsets IS NOT NULL
                ORDER BY run_id""", (day,))
            return cur.fetchall()

    def get_settlement_reference(self, run_id):
        with self._get_connection().cursor() as cur:
            cur.execute("SELECT config_json->>'reference_version' FROM runs WHERE run_id = %s", (run_id,))
            row = cur.fetchone()
            if not row or row[0] != "synthetic-reference-v1":
                raise RuntimeError("Unavailable settlement reference version")
            return ["bank-0", "bank-1", "bank-2", "bank-3"], ["USD"]

    def get_settlement_manifest(self, run_id, day):
        with self._get_connection().cursor() as cur:
            cur.execute("""SELECT state, sealed_epoch, request_json, seal_offsets,
                    canonical_offsets, posting_instant, posting_count, posting_digest,
                    positions_instant, positions_checksum
                FROM close_days WHERE run_id = %s AND day = %s AND blocked_reason = ''""",
                (run_id, day))
            row = cur.fetchone()
            if not row:
                raise RuntimeError("Unavailable settlement manifest")
            return dict(zip(("state", "sealed_epoch", "request_json", "seal_offsets",
                             "canonical_offsets", "posting_instant", "posting_count", "posting_digest",
                             "positions_instant", "positions_checksum"), row))

    def complete_settlement(self, run_id, day, instant, checksum):
        if not instant or not checksum:
            raise ValueError("Missing position instant or checksum")
        with self._get_connection().cursor() as cur:
            cur.execute("""UPDATE close_days
                SET positions_instant = %s, positions_checksum = %s,
                    state = 'COMPLETE', updated_at = clock_timestamp()
                WHERE run_id = %s AND day = %s AND blocked_reason = ''
                    AND (state = 'FROZEN' OR (state = 'COMPLETE'
                        AND positions_instant = %s AND positions_checksum = %s))
                RETURNING positions_instant, positions_checksum""",
                (instant, checksum, run_id, day, instant, checksum))
            if not cur.fetchone():
                raise RuntimeError("Conflicting positions or unavailable frozen manifest")

    def persist_posting_assignments(self, batch_id: str, assignments: dict) -> dict:
        """Persist full missing posting rows before writes, preserving earlier assignments."""
        conn = self._get_connection()
        with conn.cursor() as cur:
            cur.execute(
                """UPDATE ingest_batches
                SET posting_assignments = %s::jsonb || posting_assignments
                WHERE batch_id = %s AND state != 'COMPLETE'
                RETURNING posting_assignments""",
                (json.dumps(assignments), batch_id),
            )
            row = cur.fetchone()
            if not row:
                raise RuntimeError("No pending batch for posting assignments")
            return row[0] if isinstance(row[0], dict) else json.loads(row[0])

    def acquire_advisory_lock(self, key: int = BATCH_WRITER_LOCK_KEY) -> bool:
        """Attempts to acquire PostgreSQL session advisory lock using pg_try_advisory_lock."""
        conn = self._get_connection()
        with conn.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_lock(%s)", (key,))
            row = cur.fetchone()
            return bool(row[0]) if row else False

    def release_advisory_lock(self, key: int = BATCH_WRITER_LOCK_KEY) -> bool:
        """Releases PostgreSQL session advisory lock using pg_advisory_unlock."""
        conn = self._get_connection()
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_unlock(%s)", (key,))
            row = cur.fetchone()
            return bool(row[0]) if row else False

    def get_pending_batch(self) -> dict | None:
        """Returns the most recent uncompleted batch record, or None if all batches are complete."""
        conn = self._get_connection()
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT batch_id, starting_offsets, ending_offsets, journal_instant, transaction_instant, posting_instant, state, posting_assignments
                FROM ingest_batches
                WHERE state != 'COMPLETE'
                ORDER BY created_at DESC
                LIMIT 1
                """
            )
            row = cur.fetchone()
            if not row:
                return None
            return {
                "batch_id": row[0],
                "starting_offsets": (
                    row[1] if isinstance(row[1], dict) else json.loads(row[1])
                ),
                "ending_offsets": (
                    row[2] if isinstance(row[2], dict) else json.loads(row[2])
                ),
                "journal_instant": row[3],
                "transaction_instant": row[4],
                "posting_instant": row[5],
                "state": row[6],
                "posting_assignments": row[7] if isinstance(row[7], dict) else json.loads(row[7]),
            }
