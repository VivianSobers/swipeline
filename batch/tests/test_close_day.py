import copy
import unittest
from unittest.mock import MagicMock, patch

from batch import worker
from batch.db import BatchCoordinator, BATCH_WRITER_LOCK_KEY

DECISIONS = "swipeline.decisions.v1"
LIFECYCLE = "swipeline.lifecycle.v1"
RAW = "swipeline.decisions.raw.v1"
TARGET = {DECISIONS: {"0": 8, "1": 4}, LIFECYCLE: {"0": 5}}


class CloseTable:
    def __init__(self):
        self.day = {"run_id": "run-1", "day": "2026-10-08",
                    "seal_offsets": {RAW: {"0": 10}, LIFECYCLE: {"0": 5}},
                    "canonical_offsets": None}
        self.completed = {}
        self.partial = []
        self.saved = 0
        self.locked = False
        self.polls = 0

    def acquire_advisory_lock(self, key):
        assert key == BATCH_WRITER_LOCK_KEY
        self.locked = True
        return True

    def release_advisory_lock(self, key):
        assert key == BATCH_WRITER_LOCK_KEY
        self.locked = False

    def get_closing_days(self):
        assert self.locked
        self.polls += 1
        return [copy.deepcopy(self.day)]

    def get_settlement_days(self, day):
        return []

    def persist_canonical_offsets(self, run_id, day, offsets):
        assert self.locked
        assert (run_id, day) == ("run-1", "2026-10-08")
        self.day["canonical_offsets"] = copy.deepcopy(offsets)
        self.saved += 1
        return offsets

    def record_posting_snapshot(self, run_id, day, instant, summary):
        assert self.locked
        return instant

    def freeze_close_day(self, run_id, day):
        assert self.locked

    def get_latest_offsets(self):
        return self.completed

    def get_incomplete_batch_offsets(self):
        return self.partial


class TestCloseDay(unittest.TestCase):
    def setUp(self):
        client = patch.object(worker, "HudiPostingTable")
        client.start().return_value.latest_instant.return_value = "instant"
        self.addCleanup(client.stop)
        snapshot = patch.object(worker, "read_snapshot", return_value={})
        snapshot.start()
        self.addCleanup(snapshot.stop)

    def test_capture_once_and_wait_for_every_partition_and_partial_batch(self):
        table = CloseTable()
        with patch.object(worker, "get_kafka_end_offsets", side_effect=[
            {RAW: {"0": 10}}, TARGET, TARGET,
        ]) as reader:
            self.assertEqual(worker.poll_close_days(None, table, "broker"), [])
            self.assertEqual(table.day["canonical_offsets"], TARGET)
            reader.assert_any_call(None, "broker", [RAW], group_id="swipeline-canonical-v1")
            reader.assert_any_call(None, "broker", [DECISIONS, LIFECYCLE])
        table.completed = {DECISIONS: {"0": 8, "1": 3}, LIFECYCLE: {"0": 5}}
        with patch.object(worker, "get_kafka_end_offsets", side_effect=AssertionError("recaptured")):
            self.assertEqual(worker.poll_close_days(None, table), [])
            table.completed = copy.deepcopy(TARGET)
            table.partial = [{DECISIONS: {"0": 8}}, {DECISIONS: {"0": 0}}]
            self.assertEqual(worker.poll_close_days(None, table), [])
            table.partial = [{DECISIONS: {"0": 8}}]
            self.assertEqual(worker.poll_close_days(None, table), [("run-1", "2026-10-08")])
        self.assertEqual(table.saved, 1)
        self.assertFalse(table.locked)

    def test_waits_for_checkpoint_transactions_and_lifecycle_seal(self):
        for responses in (
            [{RAW: {"0": 9}}],
            [{},],
            [{RAW: {"0": 10}}, TARGET,
             {DECISIONS: {"0": 7, "1": 4}, LIFECYCLE: {"0": 5}}],
            [{RAW: {"0": 10}}, {DECISIONS: {"0": 8}}, {DECISIONS: {"0": 8}}],
            [{RAW: {"0": 10}}, {DECISIONS: {"0": 8}, LIFECYCLE: {"0": 4}},
             {DECISIONS: {"0": 8}, LIFECYCLE: {"0": 4}}],
        ):
            with self.subTest(responses=responses):
                table = CloseTable()
                table.completed = TARGET
                with patch.object(worker, "get_kafka_end_offsets", side_effect=responses):
                    self.assertEqual(worker.poll_close_days(None, table), [])
                self.assertIsNone(table.day["canonical_offsets"])
                self.assertEqual(table.saved, 0)
                self.assertFalse(table.locked)

    def test_empty_seal_and_zero_offsets_are_ready_without_batches(self):
        table = CloseTable()
        table.day["seal_offsets"] = {}
        zero = {DECISIONS: {"0": 0}, LIFECYCLE: {"0": 0}}
        with patch.object(worker, "get_kafka_end_offsets", side_effect=[zero, zero]):
            self.assertEqual(worker.poll_close_days(None, table), [("run-1", "2026-10-08")])
        self.assertEqual(table.day["canonical_offsets"], zero)

    def test_failed_offset_read_releases_lock_without_capture(self):
        table = CloseTable()
        with patch.object(worker, "get_kafka_end_offsets", side_effect=RuntimeError("unavailable")):
            with self.assertRaisesRegex(RuntimeError, "unavailable"):
                worker.poll_close_days(None, table)
        self.assertFalse(table.locked)
        self.assertIsNone(table.day["canonical_offsets"])

    def test_busy_writer_does_not_read_close_days(self):
        table = MagicMock()
        table.acquire_advisory_lock.return_value = False
        self.assertEqual(worker.poll_close_days(None, table), [])
        table.get_closing_days.assert_not_called()

    def test_worker_loop_polls_close_days_after_ingestion(self):
        table = CloseTable()
        table.day["canonical_offsets"] = TARGET
        table.completed = TARGET
        with patch.object(worker, "run_batch", return_value=False), \
                patch.object(worker, "get_kafka_end_offsets", side_effect=AssertionError("recaptured")):
            worker.run_loop(None, table, once=True)
        self.assertEqual(table.polls, 1)
        self.assertFalse(table.locked)


class TestCloseDayStorage(unittest.TestCase):
    def setUp(self):
        self.table = BatchCoordinator("postgres://test")
        self.table._conn = MagicMock(closed=False)
        self.cursor = self.table._conn.cursor.return_value.__enter__.return_value

    def test_only_drained_unblocked_closing_days_are_selected(self):
        self.cursor.fetchall.return_value = [("run-1", "2026-10-08", {}, TARGET)]
        self.assertEqual(self.table.get_closing_days(), [{
            "run_id": "run-1", "day": "2026-10-08", "seal_offsets": {}, "canonical_offsets": TARGET,
        }])
        query = self.cursor.execute.call_args.args[0]
        self.assertIn("state = 'CLOSING'", query)
        self.assertIn("seal_offsets IS NOT NULL", query)
        self.assertIn("blocked_reason = ''", query)

    def test_persist_offsets_preserves_existing_vector(self):
        import json
        self.cursor.fetchone.return_value = (TARGET,)
        self.assertEqual(self.table.persist_canonical_offsets("run-1", "2026-10-08", TARGET), TARGET)
        query, params = self.cursor.execute.call_args.args
        self.assertIn("COALESCE(canonical_offsets,", query)
        self.assertEqual(json.loads(params[0]), TARGET)
        self.assertEqual(params[1:], ("run-1", "2026-10-08"))
        self.cursor.fetchone.return_value = None
        with self.assertRaises(RuntimeError):
            self.table.persist_canonical_offsets("run-1", "2026-10-08", TARGET)

    def test_all_incomplete_batch_starts_are_read(self):
        self.cursor.fetchall.return_value = [({},), ({DECISIONS: {"0": 3}},)]
        self.assertEqual(self.table.get_incomplete_batch_offsets(), [{}, {DECISIONS: {"0": 3}}])
        query = self.cursor.execute.call_args.args[0]
        self.assertIn("state != 'COMPLETE'", query)
        self.assertNotIn("LIMIT", query)


class TestCloseOffsetReader(unittest.TestCase):
    def test_end_and_checkpoint_reads_use_requested_isolation_and_group(self):
        for isolation, group, expected in (("read_committed", None, 7),
                                           ("read_uncommitted", None, 7),
                                           ("read_committed", "swipeline-canonical-v1", 10),
                                           ("read_committed", "swipeline-canonical-v1", -1)):
            with self.subTest(isolation=isolation, group=group, expected=expected):
                spark = MagicMock()
                jvm = spark.sparkContext._gateway.jvm
                consumer = jvm.org.apache.kafka.clients.consumer.KafkaConsumer.return_value
                partition = MagicMock()
                partition.topic.return_value = RAW
                partition.partition.return_value = 0
                parts = consumer.partitionsFor.return_value
                parts.isEmpty.return_value = False
                parts.__iter__.return_value = iter([partition])
                entry = MagicMock()
                entry.getKey.return_value = partition
                entry.getValue.return_value = (None if expected == -1 else MagicMock()) if group else 7
                if group and expected != -1:
                    entry.getValue.return_value.offset.return_value = 10
                consumer.endOffsets.return_value.entrySet.return_value = [entry]
                consumer.committed.return_value.entrySet.return_value = [entry]
                result = worker.get_kafka_end_offsets(spark, "broker", [RAW],
                                                      isolation=isolation, group_id=group)
                self.assertEqual(result, {RAW: {"0": expected}})
                props = jvm.java.util.Properties.return_value
                props.put.assert_any_call("isolation.level", isolation)
                if group:
                    props.put.assert_any_call("group.id", group)
                    consumer.endOffsets.assert_not_called()
                consumer.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()
