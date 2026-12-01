import copy
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock

from batch import positions
from batch.db import BatchCoordinator
from batch.session import get_spark_session
from batch.tests.test_positions import position


DAY = "2026-10-08"
ROWS = [position("A", gross_out=10000, fee_in=150, net=-9850, count=1),
        position("B", gross_in=10000, fee_out=150, net=9850, count=1), position("C")]


class Manifest:
    def __init__(self):
        self.row = dict(state="FROZEN", sealed_epoch=1, request_json={},
                        seal_offsets={}, canonical_offsets={}, posting_instant="posting-instant",
                        posting_count=1, posting_digest="a" * 64,
                        positions_instant=None, positions_checksum=None)
        self.locked = False
        self.crash = False

    def acquire_advisory_lock(self):
        self.locked = True
        return True

    def release_advisory_lock(self):
        self.locked = False

    def get_settlement_manifest(self, run_id, day):
        assert self.locked and (run_id, day) == ("run-1", DAY)
        return copy.deepcopy(self.row)

    def complete_settlement(self, run_id, day, instant, checksum):
        assert self.locked and (run_id, day) == ("run-1", DAY)
        if self.crash:
            raise RuntimeError("lost manifest update")
        self.row.update(state="COMPLETE", positions_instant=instant, positions_checksum=checksum)


class TestPositionWrites(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = get_spark_session("test-position-writes")

    def setUp(self):
        directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, directory)
        self.path = f"{directory}/positions"
        self.manifest = Manifest()

    def write(self, rows=None):
        return positions.write_positions(self.spark, self.manifest, "run-1", DAY,
                                         ROWS if rows is None else rows, table_path=self.path)

    def snapshot(self):
        return [row.asDict() for row in self.spark.read.format("hudi").load(self.path).collect()]

    def test_commit_before_manifest_crash_resumes_without_new_commit(self):
        self.manifest.crash = True
        with self.assertRaisesRegex(RuntimeError, "lost manifest update"):
            self.write()
        self.assertEqual(self.manifest.row["state"], "FROZEN")
        self.assertIsNone(self.manifest.row["positions_instant"])
        self.assertIsNone(self.manifest.row["positions_checksum"])
        self.assertFalse(self.manifest.locked)
        before = self.snapshot()
        self.assertEqual(len(before), 3)
        self.manifest.crash = False
        instant, checksum = self.write(ROWS[::-1])
        self.assertEqual(self.snapshot(), before)
        self.assertEqual({row["_hoodie_commit_time"] for row in before}, {instant})
        self.assertEqual(self.manifest.row["state"], "COMPLETE")
        self.assertEqual(self.manifest.row["positions_instant"], instant)
        self.assertEqual(self.manifest.row["positions_checksum"], checksum)
        self.assertEqual(len(checksum), 64)
        by_bank = {row["bank_id"]: row for row in before}
        self.assertEqual(by_bank["A"]["position_id"],
                         "99f3944f0c96421b60a06faa2badfe3253efeb30c23106b66faff51d037bb047")
        for expected in ROWS:
            actual = by_bank[expected["bank_id"]]
            self.assertEqual({key: actual[key] for key in expected}, expected)
            self.assertEqual((actual["run_id"], actual["settlement_date"], actual["result_revision"]),
                             ("run-1", DAY, 1))
            self.assertEqual(len(actual["business_checksum"]), 64)
            self.assertEqual(len(actual["manifest_hash"]), 64)
        self.assertFalse(self.manifest.locked)

    def test_complete_and_unpublished_results_reject_different_content(self):
        self.write()
        before = self.snapshot()
        for state in ("COMPLETE", "FROZEN"):
            self.manifest.row["state"] = state
            for changed in ([dict(ROWS[0], net_receivable=-1), *ROWS[1:]], ROWS[:-1]):
                with self.subTest(state=state, rows=changed):
                    with self.assertRaisesRegex(RuntimeError, "[Cc]onflicting.*position"):
                        self.write(changed)
                    self.assertEqual(self.snapshot(), before)
                    self.assertFalse(self.manifest.locked)

    def test_checksum_is_independent_of_input_order_and_physical_commit(self):
        _, checksum = self.write()
        before = self.snapshot()
        self.path += "-reordered"
        self.manifest = Manifest()
        _, reordered = self.write(ROWS[::-1])
        self.assertEqual(checksum, reordered)
        self.assertEqual(sorted(row["business_checksum"] for row in before),
                         sorted(row["business_checksum"] for row in self.snapshot()))

    def test_recovery_ignores_other_runs_and_dates(self):
        from batch.hudi_tables import HUDI_OPTIONS_SETTLEMENT_POSITIONS, SCHEMA_SETTLEMENT_POSITIONS

        instant, checksum = self.write()
        original = self.snapshot()[0]
        other = [dict(original, position_id="other-run", run_id="other"),
                 dict(original, position_id="other-day", settlement_date="2026-10-09")]
        frame = self.spark.createDataFrame(other, SCHEMA_SETTLEMENT_POSITIONS)
        frame.write.format("hudi").options(**HUDI_OPTIONS_SETTLEMENT_POSITIONS).mode("append").save(self.path)
        self.manifest = Manifest()
        self.assertEqual(self.write(), (instant, checksum))
        self.assertEqual(len(self.snapshot()), 5)

    def test_complete_manifest_rejects_missing_results_and_changed_instant(self):
        self.write()
        path = self.path
        self.path += "-missing"
        with self.assertRaisesRegex(RuntimeError, "[Cc]onflicting.*position"):
            self.write()
        self.assertFalse(Path(self.path).exists())
        self.path = path
        before = self.snapshot()
        self.manifest.row["positions_instant"] = "wrong"
        with self.assertRaisesRegex(RuntimeError, "[Cc]onflicting.*instant"):
            self.write()
        self.assertEqual(self.snapshot(), before)
        self.assertFalse(self.manifest.locked)

    def test_requires_frozen_manifest_and_unique_reference_rows_before_writing(self):
        for state in ("OPEN", "CLOSING", None):
            self.manifest.row["state"] = state
            with self.assertRaisesRegex(RuntimeError, "[Ff]rozen"):
                self.write()
        self.manifest.row["state"] = "FROZEN"
        for rows in ([], [ROWS[0], ROWS[0]]):
            with self.assertRaises(ValueError):
                self.write(rows)
        self.assertFalse(Path(self.path).exists())
        self.assertFalse(self.manifest.locked)

    def test_busy_writer_does_not_create_table(self):
        self.manifest.acquire_advisory_lock = lambda: False
        with self.assertRaisesRegex(RuntimeError, "lock.*busy"):
            self.write()
        self.assertFalse(Path(self.path).exists())


class TestPositionManifest(unittest.TestCase):
    def setUp(self):
        self.table = BatchCoordinator("postgres://test")
        self.table._conn = MagicMock(closed=False)
        self.cursor = self.table._conn.cursor.return_value.__enter__.return_value

    def test_completion_publishes_instant_checksum_and_state_in_one_update(self):
        self.cursor.fetchone.return_value = ("instant", "checksum")
        self.table.complete_settlement("run-1", DAY, "instant", "checksum")
        self.assertEqual(self.cursor.execute.call_count, 1)
        query, params = self.cursor.execute.call_args.args
        self.assertIn("state = 'COMPLETE'", query)
        self.assertIn("positions_instant = %s", query)
        self.assertIn("positions_checksum = %s", query)
        self.assertIn("state = 'FROZEN'", query)
        self.assertIn("RETURNING", query)
        self.assertEqual(params[:4], ("instant", "checksum", "run-1", DAY))
        self.cursor.fetchone.return_value = None
        with self.assertRaisesRegex(RuntimeError, "[Cc]onflicting|[Ff]rozen"):
            self.table.complete_settlement("run-1", DAY, "different", "changed")

    def test_unavailable_manifest_is_not_an_open_day(self):
        self.cursor.fetchone.return_value = None
        with self.assertRaisesRegex(RuntimeError, "manifest"):
            self.table.get_settlement_manifest("run-1", DAY)
