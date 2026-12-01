import unittest
import uuid
from unittest.mock import patch

from batch import worker
from batch.db import BatchCoordinator
from batch.hudi_tables import HudiPostingTable, SCHEMA_SETTLEMENT_POSTINGS, write_hudi_table
from batch.session import get_spark_session
from batch.tests.test_close_postings import DAY, POSTING, journal_rows


class TestFreezeDatabase(unittest.TestCase):
    def setUp(self):
        self.table = BatchCoordinator()
        self.addCleanup(self.table.close)
        with self.table._get_connection().cursor() as cur:
            cur.execute("CREATE TEMP TABLE close_days (LIKE public.close_days INCLUDING ALL)")
            cur.execute("CREATE TEMP TABLE ingest_batches (LIKE public.ingest_batches INCLUDING ALL)")
            cur.execute("""INSERT INTO close_days(run_id, day, state, seal_offsets, canonical_offsets)
                VALUES ('run-1', %s, 'CLOSING', '{}', '{}')""", (DAY,))

    def test_record_is_immutable_and_protects_date_before_freeze(self):
        summary = {"count": 0, "sum": "0" * 64}
        self.assertTrue(self.table.acquire_advisory_lock())
        self.addCleanup(self.table.release_advisory_lock)
        self.assertEqual(self.table.record_posting_snapshot("run-1", DAY, "first", summary), "first")
        self.assertEqual(self.table.record_posting_snapshot("run-1", DAY, "later", summary), "first")
        self.assertEqual(self.table.get_protected_posting_dates(), {DAY})
        with self.assertRaisesRegex(RuntimeError, "snapshot"):
            self.table.record_posting_snapshot("run-1", DAY, "later", dict(summary, count=1))
        self.table.freeze_close_day("run-1", DAY)
        with self.table._get_connection().cursor() as cur:
            cur.execute("SELECT state, posting_instant, posting_count, posting_digest FROM close_days")
            self.assertEqual(cur.fetchone(), ("FROZEN", "first", 0, "0" * 64))
            cur.execute("UPDATE close_days SET state='COMPLETE'")
        self.assertEqual(self.table.get_protected_posting_dates(), {DAY})

    def test_savepoint_time_travel_and_cleaner(self):
        spark = get_spark_session("freeze-savepoint")
        path = f"s3a://swipeline/tests/freeze-{uuid.uuid4()}"
        hpath = spark.sparkContext._jvm.org.apache.hadoop.fs.Path(path)
        fs = hpath.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
        self.addCleanup(lambda: fs.delete(hpath, True))
        client = HudiPostingTable(spark, path)
        empty_instant = client.latest_instant()
        self.assertTrue(empty_instant)
        client.savepoint(empty_instant)
        client.savepoint(empty_instant)
        frame = spark.createDataFrame([POSTING], SCHEMA_SETTLEMENT_POSTINGS)
        write_hudi_table(frame, "settlement_postings", path, "insert", coordinator=self.table)
        instant = client.latest_instant()
        self.assertGreater(instant, empty_instant)
        actual = {row.posting_id: row.asDict() for row in spark.read.format("hudi").load(path).collect()}

        def snapshot(spark, table_path, *args, **kwargs):
            return journal_rows() if table_path == worker.TABLE_LEDGER_EVENTS else (
                actual if table_path == worker.TABLE_SETTLEMENT_POSTINGS else {})

        with patch.object(worker, "read_snapshot", side_effect=snapshot), \
                patch.object(worker, "HudiPostingTable", return_value=client):
            self.assertEqual(worker.poll_close_days(spark, self.table), [("run-1", DAY)])
        with self.table._get_connection().cursor() as cur:
            cur.execute("SELECT state, posting_instant, posting_count, length(posting_digest) FROM close_days")
            self.assertEqual(cur.fetchone(), ("FROZEN", instant, 1, 64))
        for operation, row in (("insert", dict(POSTING, posting_id="new", run_id="other")),
                               ("upsert", dict(POSTING, signed_principal=999)),
                               ("delete", POSTING),
                               ("upsert", dict(POSTING, posting_date="2026-10-09"))):
            with self.subTest(operation=operation):
                with self.assertRaisesRegex(RuntimeError, "Frozen posting date"):
                    write_hudi_table(spark.createDataFrame([row], SCHEMA_SETTLEMENT_POSTINGS),
                                     "settlement_postings", path, operation, coordinator=self.table)
        write_hudi_table(frame, "settlement_postings", path, coordinator=self.table)
        self.assertEqual(client.latest_instant(), instant)
        tomorrow = dict(POSTING, posting_id="tomorrow", posting_date="2026-10-09")
        write_hudi_table(spark.createDataFrame([tomorrow], SCHEMA_SETTLEMENT_POSTINGS),
                         "settlement_postings", path, "insert", coordinator=self.table)
        name = "freeze_" + uuid.uuid4().hex
        spark.sql(f"CREATE TABLE {name} USING hudi LOCATION '{path}'")
        self.addCleanup(lambda: spark.sql(f"DROP TABLE {name}"))
        spark.sql(f"CALL run_clean(table => '{name}')").collect()
        spark.sql(f"CALL archive_commits(path => '{path}', min_commits => 2, max_commits => 3, "
                  "retain_commits => 1, options => 'hoodie.archive.beyond.savepoint=false')").collect()
        self.assertIn(instant, [row[0] for row in spark.sql(f"CALL show_savepoints(path => '{path}')").collect()])
        frozen = spark.read.format("hudi").option("as.of.instant", instant).load(path).collect()
        self.assertEqual(len(frozen), 1)
        self.assertEqual(frozen[0].posting_id, POSTING["posting_id"])
        self.assertEqual(frozen[0].signed_principal, 10000)
        empty = spark.read.format("hudi").option("as.of.instant", empty_instant).load(path)
        self.assertEqual(empty.count(), 0)
