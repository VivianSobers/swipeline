import unittest
from unittest.mock import MagicMock, patch

from pyspark.sql import Row

from batch import worker
from batch.hudi_tables import write_hudi_table
from batch.tests.test_close_day import CloseTable, TARGET
from batch.tests.test_close_postings import DAY, POSTING, journal_rows


class TestFreezeDay(unittest.TestCase):
    def test_savepoint_uses_recorded_instant_under_lock_and_retry(self):
        table = CloseTable()
        table.day["canonical_offsets"] = TARGET
        table.completed = TARGET
        recorded = []
        frozen = []

        def record(run_id, day, instant, summary):
            self.assertTrue(table.locked)
            self.assertEqual((run_id, day), ("run-1", DAY))
            self.assertEqual(summary["count"], 1)
            self.assertEqual(len(summary["sum"]), 64)
            recorded.append(instant)
            return recorded[0]

        def savepoint(instant):
            self.assertTrue(table.locked)
            self.assertEqual(instant, "first-instant")
            if len(recorded) == 1:
                raise RuntimeError("savepoint unavailable")

        def freeze(run_id, day):
            self.assertTrue(table.locked)
            frozen.append((run_id, day))

        table.record_posting_snapshot = record
        table.freeze_close_day = freeze
        actual = {POSTING["posting_id"]: POSTING}

        def snapshot(spark, path, *args, **kwargs):
            return {worker.TABLE_LEDGER_EVENTS: journal_rows(), worker.TABLE_TRANSACTIONS: {},
                    worker.TABLE_SETTLEMENT_POSTINGS: actual}[path]

        with patch.object(worker, "read_snapshot", side_effect=snapshot), \
                patch.object(worker, "HudiPostingTable", create=True) as client:
            client.return_value.latest_instant.side_effect = ["first-instant", "later-instant"]
            client.return_value.savepoint.side_effect = savepoint
            with self.assertRaisesRegex(RuntimeError, "savepoint unavailable"):
                worker.poll_close_days(None, table)
            self.assertEqual(frozen, [])
            self.assertFalse(table.locked)
            self.assertEqual(worker.poll_close_days(None, table), [("run-1", DAY)])
        self.assertEqual(recorded, ["first-instant", "later-instant"])
        self.assertEqual(frozen, [("run-1", DAY)])
        self.assertFalse(table.locked)


class TestFrozenWriter(unittest.TestCase):
    def setUp(self):
        self.table = MagicMock()
        self.table.get_protected_posting_dates.return_value = {DAY}
        self.df = MagicMock()
        self.df.collect.return_value = [Row(**POSTING)]
        self.existing = self.df.sparkSession.read.format.return_value.load.return_value
        self.existing.filter.return_value = self.existing
        self.existing.collect.return_value = []

    def write(self, operation="insert"):
        write_hudi_table(self.df, "settlement_postings", operation=operation, coordinator=self.table)

    def test_rejects_inserts_updates_deletes_and_partition_moves(self):
        for operation, incoming, existing in (
            ("insert", dict(POSTING, run_id="another-run"), []),
            ("upsert", dict(POSTING, signed_principal=999), [POSTING]),
            ("delete", POSTING, [POSTING]),
            ("upsert", dict(POSTING, posting_date="2026-10-09"), [POSTING]),
            ("delete_partition", POSTING, [POSTING]),
            ("insert_overwrite_table", dict(POSTING, posting_date="2026-10-09"), []),
        ):
            with self.subTest(operation=operation, incoming=incoming):
                self.df.collect.return_value = [Row(**incoming)]
                self.existing.collect.return_value = [Row(**row) for row in existing]
                with patch("batch.hudi_tables.is_hudi_table", return_value=True):
                    with self.assertRaisesRegex(RuntimeError, "Frozen posting date"):
                        self.write(operation)
                self.df.write.format.assert_not_called()

    def test_identical_verification_performs_no_write(self):
        self.existing.collect.return_value = [Row(**dict(POSTING, _hoodie_commit_time="saved"))]
        with patch("batch.hudi_tables.is_hudi_table", return_value=True):
            self.write("upsert")
        self.df.write.format.assert_not_called()
        self.table.release_advisory_lock.assert_called_once()

    def test_open_partition_writes_and_busy_lock_fails_closed(self):
        self.table.get_protected_posting_dates.return_value = set()
        self.write()
        self.df.write.format.assert_called_once_with("hudi")
        self.table.acquire_advisory_lock.return_value = False
        with self.assertRaisesRegex(RuntimeError, "writer lock"):
            self.write()
