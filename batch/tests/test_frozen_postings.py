import shutil
import tempfile
import unittest
from pathlib import Path

from batch.hudi_tables import (
    HudiPostingTable,
    HUDI_OPTIONS_SETTLEMENT_POSTINGS,
    SCHEMA_SETTLEMENT_POSTINGS,
)
from batch.session import get_spark_session
from batch.tests.test_close_postings import DAY, POSTING


DIGEST = "deafb47cbfb854ec360a9921efce2f7f86c4578d5fa316629c5a0786b5ceb0b8"


class TestFrozenPostings(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = get_spark_session("test-frozen-postings")
        cls.directory = tempfile.mkdtemp()
        cls.addClassCleanup(shutil.rmtree, cls.directory)
        cls.path = f"{cls.directory}/postings"
        cls.table = HudiPostingTable(cls.spark, cls.path)
        cls.empty_instant = cls.table.latest_instant()
        cls.write([
            POSTING,
            dict(POSTING, posting_id="other-run", run_id="other"),
            dict(POSTING, posting_id="next-day", posting_date="2026-10-09"),
        ])
        cls.instant = cls.table.latest_instant()
        cls.table.savepoint(cls.instant)
        cls.write([dict(POSTING, posting_revision=2, signed_principal=999)])

    @classmethod
    def write(cls, rows):
        frame = cls.spark.createDataFrame(rows, SCHEMA_SETTLEMENT_POSTINGS)
        frame.write.format("hudi").options(**HUDI_OPTIONS_SETTLEMENT_POSTINGS).mode("append").save(cls.path)

    def read(self, instant=None, count=1, digest=DIGEST, table=None):
        return (table or self.table).read_frozen("run-1", DAY, instant or self.instant, count, digest)

    def test_reads_recorded_instant_and_filters_run_and_partition(self):
        latest = self.spark.read.format("hudi").load(self.path)
        self.assertEqual(latest.filter(latest.posting_id == POSTING["posting_id"]).first().signed_principal, 999)
        self.assertEqual(self.read(), [POSTING])

    def test_rejects_count_and_content_mismatch(self):
        for count, digest in ((0, DIGEST), (2, DIGEST), (1, "0" * 64)):
            with self.subTest(count=count, digest=digest):
                with self.assertRaisesRegex(RuntimeError, "integrity.*count.*digest"):
                    self.read(count=count, digest=digest)
        with self.assertRaisesRegex(RuntimeError, "integrity.*digest"):
            self.read(instant=self.table.latest_instant())

    def test_empty_snapshot_is_verified(self):
        self.assertEqual(self.read(instant=self.empty_instant, count=0, digest="0" * 64), [])

    def test_missing_instant_never_falls_back_to_another_snapshot(self):
        for instant in ("20000101000000000", str(int(self.instant) + 1), "29990101000000000", ""):
            with self.subTest(instant=instant):
                with self.assertRaisesRegex(RuntimeError, "integrity.*snapshot"):
                    self.table.read_frozen("run-1", DAY, instant, 0, "0" * 64)

    def test_missing_table_is_integrity_error_without_creating_it(self):
        path = f"{self.directory}/missing"
        with self.assertRaisesRegex(RuntimeError, "integrity.*snapshot"):
            self.read(table=HudiPostingTable(self.spark, path), count=0, digest="0" * 64)
        self.assertFalse(Path(path).exists())

    def test_missing_snapshot_files_are_integrity_error(self):
        path = f"{self.directory}/damaged"
        shutil.copytree(self.path, path)
        for file in Path(path).rglob("*.parquet"):
            file.unlink()
        with self.assertRaisesRegex(RuntimeError, "integrity"):
            self.read(table=HudiPostingTable(self.spark, path))
