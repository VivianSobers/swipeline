import datetime
import json
import threading
import unittest
from unittest.mock import MagicMock, patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from batch import worker
from batch.db import BatchCoordinator, BATCH_WRITER_LOCK_KEY
from batch.http import create_server

DAY = "2026-10-08"
OFFSETS = {"decisions": {"0": 8, "1": 4}, "lifecycle": {"0": 5}}


class TestSettle(unittest.TestCase):
    def setUp(self):
        self.coordinator = MagicMock()
        self.coordinator.get_settlement_manifest.return_value = dict(
            state="FROZEN", seal_offsets={}, canonical_offsets=OFFSETS,
            posting_instant="instant", posting_count=0, posting_digest="0" * 64)
        self.coordinator.get_latest_offsets.return_value = OFFSETS
        self.coordinator.get_incomplete_batch_offsets.return_value = []
        self.coordinator.get_settlement_reference.return_value = (["A", "B", "C"], ["USD"])

    def test_cli_requires_run_and_strict_calendar_day(self):
        args = worker.parse_args(["settle", "--run-id", "run-1", "--day", DAY])
        self.assertEqual((args.command, args.run_id, args.day), ("settle", "run-1", DAY))
        for argv in (["settle"], ["settle", "--run-id", "run-1"],
                     ["settle", "--run-id", "run-1", "--day", "2026-02-30"],
                     ["settle", "--run-id", "run-1", "--day", "20261008"]):
            with self.subTest(argv=argv), self.assertRaises(SystemExit):
                worker.parse_args(argv)

    def test_frozen_dispatch_uses_verified_snapshot_and_reference_zero_rows(self):
        with patch.object(worker, "HudiPostingTable") as table, \
                patch("batch.positions.write_positions", return_value=("positions", "checksum")) as write:
            table.return_value.read_frozen.return_value = []
            result = worker.settle_day(None, self.coordinator, "run-1", DAY)
        self.assertEqual(result, ("positions", "checksum"))
        table.return_value.read_frozen.assert_called_once_with("run-1", DAY, "instant", 0, "0" * 64)
        rows = write.call_args.args[4]
        self.assertEqual([row["bank_id"] for row in rows], ["A", "B", "C"])
        self.assertTrue(all(row["net_receivable"] == 0 for row in rows))
        self.coordinator.acquire_advisory_lock.assert_called_once_with(BATCH_WRITER_LOCK_KEY)
        self.coordinator.release_advisory_lock.assert_called_once_with(BATCH_WRITER_LOCK_KEY)

    def test_complete_dispatch_uses_existing_rerun_verifier(self):
        self.coordinator.get_settlement_manifest.return_value["state"] = "COMPLETE"
        with patch("batch.positions.rerun_complete_day", return_value=("instant", "checksum")) as rerun:
            self.assertEqual(worker.settle_day(None, self.coordinator, "run-1", DAY), ("instant", "checksum"))
        rerun.assert_called_once_with(None, self.coordinator, "run-1", DAY, ["A", "B", "C"], ["USD"])

    def test_busy_unfrozen_and_incomplete_frontiers_cannot_settle(self):
        manifest = self.coordinator.get_settlement_manifest.return_value
        cases = [("busy", None), ("OPEN", None), ("CLOSING", None),
                 ("FROZEN", None), ("FROZEN", {"decisions": {"0": 8, "1": 3}}),
                 ("FROZEN", OFFSETS)]
        for state, completed in cases:
            with self.subTest(state=state, completed=completed):
                self.coordinator.reset_mock()
                self.coordinator.acquire_advisory_lock.return_value = state != "busy"
                manifest["state"] = state
                manifest["canonical_offsets"] = None if completed is None else OFFSETS
                self.coordinator.get_latest_offsets.return_value = completed or {}
                self.coordinator.get_incomplete_batch_offsets.return_value = [{"decisions": {"1": 3}}]
                with patch.object(worker, "HudiPostingTable") as table:
                    with self.assertRaises(RuntimeError):
                        worker.settle_day(None, self.coordinator, "run-1", DAY)
                    table.assert_not_called()
                self.assertEqual(self.coordinator.release_advisory_lock.call_count, int(state != "busy"))

    def test_scheduler_uses_prior_utc_day_and_only_persisted_candidates(self):
        now = datetime.datetime(2026, 10, 10, 1, 0, tzinfo=datetime.timezone(datetime.timedelta(hours=5, minutes=30)))
        self.coordinator.get_settlement_days.return_value = [("run-1", DAY)]
        with patch.object(worker, "settle_day", create=True) as settle:
            self.assertEqual(worker.schedule_settlements(None, self.coordinator, now), [("run-1", DAY)])
            settle.assert_called_once_with(None, self.coordinator, "run-1", DAY)
        self.coordinator.get_settlement_days.assert_called_once_with(DAY)
        self.coordinator.get_settlement_days.return_value = []
        with patch.object(worker, "settle_day", create=True) as settle:
            self.assertEqual(worker.schedule_settlements(None, self.coordinator, now), [])
            settle.assert_not_called()

    def test_loop_schedules_after_ingestion_and_freeze_even_when_idle(self):
        calls = []
        with patch.object(worker, "run_batch", side_effect=lambda *a: calls.append("ingest")), \
                patch.object(worker, "poll_close_days", side_effect=lambda *a: calls.append("freeze")), \
                patch.object(worker, "schedule_settlements", create=True, side_effect=lambda *a: calls.append("settle")):
            worker.run_loop(None, self.coordinator, once=True)
        self.assertEqual(calls, ["ingest", "freeze", "settle"])


class TestSettlementStorage(unittest.TestCase):
    def setUp(self):
        self.coordinator = BatchCoordinator("postgres://test")
        self.coordinator._conn = MagicMock(closed=False)
        self.cursor = self.coordinator._conn.cursor.return_value.__enter__.return_value

    def test_candidates_require_frozen_drained_unblocked_manifest_for_exact_day(self):
        self.cursor.fetchall.return_value = [("run-1", DAY)]
        self.assertEqual(self.coordinator.get_settlement_days(DAY), [("run-1", DAY)])
        query, params = self.cursor.execute.call_args.args
        for predicate in ("day = %s", "state = 'FROZEN'", "blocked_reason = ''",
                          "seal_offsets IS NOT NULL", "canonical_offsets IS NOT NULL"):
            self.assertIn(predicate, query)
        self.assertEqual(params, (DAY,))

    def test_reference_uses_run_version_including_inactive_banks_and_rejects_unknown(self):
        self.cursor.fetchone.return_value = ("synthetic-reference-v1",)
        self.assertEqual(self.coordinator.get_settlement_reference("run-1"),
                         (["bank-0", "bank-1", "bank-2", "bank-3"], ["USD"]))
        query, params = self.cursor.execute.call_args.args
        self.assertIn("reference_version", query)
        self.assertEqual(params, ("run-1",))
        for row in (None, ("unknown",)):
            self.cursor.fetchone.return_value = row
            with self.assertRaisesRegex(RuntimeError, "reference"):
                self.coordinator.get_settlement_reference("run-1")


class TestSettleHTTP(unittest.TestCase):
    def setUp(self):
        self.coordinator = MagicMock()
        self.server = create_server(object(), lambda: self.coordinator, ("127.0.0.1", 0))
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.addCleanup(self.thread.join)
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.url = "http://127.0.0.1:%d" % self.server.server_port

    def test_cli_dispatches_into_existing_worker_session(self):
        with patch.object(worker, "settle_day", create=True, return_value=("instant", "checksum")) as settle, \
                patch.dict("os.environ", {"BATCH_WORKER_URL": self.url}), \
                patch("sys.argv", ["batch.worker", "settle", "--run-id", "run-1", "--day", DAY]), \
                patch("batch.session.get_spark_session", side_effect=AssertionError("second Spark session")):
            worker.main()
        settle.assert_called_once_with(self.server.spark, self.coordinator, "run-1", DAY)
        self.coordinator.close.assert_called_once()

    def test_http_validation_and_failure_are_visible(self):
        for body, status in (({}, 400), ({"run_id": "run-1", "day": "20261008"}, 400),
                             ({"run_id": "run-1", "day": DAY}, 500)):
            with self.subTest(body=body), patch.object(worker, "settle_day", create=True, side_effect=RuntimeError("not ready")):
                request = Request(self.url + "/settle", data=json.dumps(body).encode(),
                                  headers={"Content-Type": "application/json"})
                with self.assertRaises(HTTPError) as caught:
                    urlopen(request)
                self.assertEqual(caught.exception.code, status)
                caught.exception.close()
