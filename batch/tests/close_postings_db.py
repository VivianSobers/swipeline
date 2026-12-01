import unittest
from unittest.mock import patch

from batch import worker
from batch.db import BatchCoordinator
from batch.tests.test_close_postings import DAY, POSTING, journal_rows


class TestClosePostingsDatabase(unittest.TestCase):
    def test_mismatch_persists_visible_reason_and_preserves_other_days(self):
        coordinator = BatchCoordinator()
        self.addCleanup(coordinator.close)
        conn = coordinator._get_connection()
        with conn.cursor() as cur:
            cur.execute("CREATE TEMP TABLE close_days (LIKE public.close_days INCLUDING ALL)")
            cur.execute("CREATE TEMP TABLE ingest_batches (LIKE public.ingest_batches INCLUDING ALL)")
            cur.execute("""INSERT INTO close_days(run_id, day, state, seal_offsets, canonical_offsets)
                VALUES ('run-1', %s, 'CLOSING', '{}', '{}'),
                       ('other', %s, 'FROZEN', '{}', '{}'),
                       ('run-1', '2026-10-09', 'OPEN', NULL, NULL)""", (DAY, DAY))

        def snapshot(spark, path, tx_ids, key, **kwargs):
            return journal_rows() if path == worker.TABLE_LEDGER_EVENTS else {}

        with patch.object(worker, "read_snapshot", side_effect=snapshot):
            self.assertEqual(worker.poll_close_days(None, coordinator), [])
        with conn.cursor() as cur:
            cur.execute("SELECT state, blocked_reason FROM close_days WHERE run_id='run-1' AND day=%s", (DAY,))
            state, reason = cur.fetchone()
            self.assertEqual(state, "CLOSING")
            self.assertIn("Posting mismatch", reason)
            self.assertIn("expected count=1", reason)
            self.assertIn("actual count=0", reason)
        self.assertEqual(coordinator.get_closing_days(), [])
        coordinator.block_close_day("other", DAY, "must not change frozen day")
        with conn.cursor() as cur:
            cur.execute("SELECT state, blocked_reason FROM close_days WHERE run_id='other'")
            self.assertEqual(cur.fetchone(), ("FROZEN", ""))
            cur.execute("SELECT state, blocked_reason FROM close_days WHERE day='2026-10-09'")
            self.assertEqual(cur.fetchone(), ("OPEN", ""))
            cur.execute("UPDATE close_days SET blocked_reason='' WHERE run_id='run-1' AND day=%s", (DAY,))

        def matched(spark, path, tx_ids, key, **kwargs):
            if path == worker.TABLE_LEDGER_EVENTS:
                return journal_rows()
            return {POSTING["posting_id"]: POSTING} if path == worker.TABLE_SETTLEMENT_POSTINGS else {}

        with patch.object(worker, "read_snapshot", side_effect=matched), \
                patch.object(worker, "HudiPostingTable") as client:
            client.return_value.latest_instant.return_value = "instant"
            self.assertEqual(worker.poll_close_days(None, coordinator), [("run-1", DAY)])


if __name__ == "__main__":
    unittest.main()
