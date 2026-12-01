import copy
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from pyspark.sql.readwriter import DataFrameWriter

from batch import positions
from batch.hudi_tables import (
    HudiPostingTable, HUDI_OPTIONS_SETTLEMENT_POSTINGS, SCHEMA_SETTLEMENT_POSTINGS,
)
from batch.session import get_spark_session
from batch.tests.test_close_postings import POSTING
from batch.tests.test_frozen_postings import DIGEST
from batch.tests.test_position_writes import DAY, ROWS, Manifest


class TestCompleteDay(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = get_spark_session("test-complete-day")
        cls.directory = tempfile.mkdtemp()
        cls.addClassCleanup(shutil.rmtree, cls.directory)
        cls.posting_path = f"{cls.directory}/postings"
        cls.postings = HudiPostingTable(cls.spark, cls.posting_path)
        cls.postings.latest_instant()
        cls.write_postings([POSTING])
        cls.instant = cls.postings.latest_instant()
        cls.postings.savepoint(cls.instant)
        cls.write_postings([
            dict(POSTING, posting_revision=2, signed_principal=999),
            dict(POSTING, posting_id="next-day", posting_date="2026-10-09"),
            dict(POSTING, posting_id="other-run", run_id="other"),
        ])

    @classmethod
    def write_postings(cls, rows):
        frame = cls.spark.createDataFrame(rows, SCHEMA_SETTLEMENT_POSTINGS)
        frame.write.format("hudi").options(**HUDI_OPTIONS_SETTLEMENT_POSTINGS).mode("append").save(cls.posting_path)

    def setUp(self):
        directory = tempfile.mkdtemp(dir=self.directory)
        self.addCleanup(shutil.rmtree, directory)
        self.path = f"{directory}/positions"
        self.manifest = Manifest()
        self.manifest.row.update(posting_instant=self.instant, posting_count=1, posting_digest=DIGEST)
        self.result = positions.write_positions(self.spark, self.manifest, "run-1", DAY,
                                                ROWS, table_path=self.path)

    def rerun(self, banks=("A", "B", "C")):
        return positions.rerun_complete_day(
            self.spark, self.manifest, "run-1", DAY, banks, ["USD"],
            posting_table=self.postings, table_path=self.path)

    def test_complete_day_recomputes_frozen_inputs_without_writes(self):
        before = copy.deepcopy(self.manifest.row)
        files = sorted(str(path) for path in Path(self.directory).rglob("*"))
        with patch.object(DataFrameWriter, "save", side_effect=AssertionError("unexpected Hudi write")) as writes:
            self.assertEqual(self.rerun(), self.result)
            self.assertEqual(writes.call_count, 0)
        self.assertEqual(self.manifest.row, before)
        self.assertEqual(sorted(str(path) for path in Path(self.directory).rglob("*")), files)
        self.assertFalse(self.manifest.locked)

    def test_changed_recomputed_result_errors_without_writes(self):
        before = copy.deepcopy(self.manifest.row)
        with patch.object(DataFrameWriter, "save", side_effect=AssertionError("unexpected Hudi write")) as writes:
            with self.assertRaisesRegex(RuntimeError, "Conflicting complete day positions"):
                self.rerun(banks=("A", "B"))
            self.assertEqual(writes.call_count, 0)
        self.assertEqual(self.manifest.row, before)
        self.assertFalse(self.manifest.locked)

    def test_invalid_frozen_inputs_and_incomplete_days_fail_without_writes(self):
        original = copy.deepcopy(self.manifest.row)
        for changed, error in ((dict(posting_count=2), "integrity"),
                               (dict(posting_digest="0" * 64), "integrity"),
                               (dict(posting_instant="missing"), "integrity"),
                               (dict(state="FROZEN"), "complete")):
            with self.subTest(changed=changed):
                self.manifest.row = dict(original, **changed)
                before = copy.deepcopy(self.manifest.row)
                with patch.object(DataFrameWriter, "save", side_effect=AssertionError("unexpected Hudi write")) as writes:
                    with self.assertRaisesRegex(RuntimeError, error):
                        self.rerun()
                    self.assertEqual(writes.call_count, 0)
                self.assertEqual(self.manifest.row, before)
                self.assertFalse(self.manifest.locked)
