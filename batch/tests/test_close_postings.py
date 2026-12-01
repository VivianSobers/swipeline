import copy
import json
import unittest
from unittest.mock import patch

from batch import postings, worker
from batch.tests.test_close_day import CloseTable, TARGET

DAY = "2026-10-08"
TX = {"transaction_id": "tx-1", "run_id": "run-1", "issuer_bank_id": "A",
      "acquirer_bank_id": "B", "currency": "USD", "authorized_amount": 10000,
      "authorization_date": DAY}
CLEAR = {"event_id": "clear", "event_type": "CLEAR", "logical_seq": 2,
         "payload": {"close_day": DAY}}
REVERSE = {"event_id": "reverse", "event_type": "REVERSE", "logical_seq": 3,
           "payload": {"close_day": "2026-10-09"}}
POSTING = {"posting_id": "e0a675b061c606a0c231f88f48a85ae8513128909fce81867ef874a7a4dee9ba", "posting_revision": 1,
           "event_id": "clear", "transaction_id": "tx-1", "run_id": "run-1",
           "issuer_bank_id": "A", "acquirer_bank_id": "B", "currency": "USD",
           "signed_principal": 10000, "signed_interchange": 150,
           "fee_schedule_version": "150bps-v1", "original_business_date": DAY,
           "posting_date": DAY, "adjustment_reason": None, "batch_id": "original"}


class TestExpectedPostings(unittest.TestCase):
    def verify(self, actual, day=DAY, states=None, chains=None):
        return postings.verify_day_postings("run-1", day, states if states is not None else {"tx-1": TX},
                                           chains if chains is not None else {"tx-1": [CLEAR, REVERSE]}, actual)

    def test_match_ignores_transport_metadata_and_other_partitions(self):
        actual = dict(POSTING, batch_id="retry", _hoodie_commit_time="instant")
        other = dict(POSTING, run_id="other", signed_principal=999)
        tomorrow = dict(POSTING, posting_date="2026-10-09")
        summary = self.verify([other, tomorrow, actual])
        self.assertEqual(summary["count"], 1)
        self.assertEqual(len(summary["sum"]), 64)
        self.assertEqual(summary, self.verify([actual, tomorrow, other]))

    def test_missing_extra_duplicate_and_changed_business_content_block(self):
        for actual in ([], [POSTING, dict(POSTING, posting_id="extra")],
                       [POSTING, POSTING], [dict(POSTING, signed_interchange=149)],
                       [dict(POSTING, signed_principal=9999)],
                       [dict(POSTING, posting_id="wrong")],
                       [dict(POSTING, issuer_bank_id="wrong")],
                       [dict(POSTING, adjustment_reason="REVERSAL")],
                       [dict(POSTING, posting_date="2026-10-09")]):
            with self.subTest(actual=actual):
                with self.assertRaisesRegex(ValueError, "Posting mismatch"):
                    self.verify(actual)

    def test_next_day_adjustment_uses_original_amount_and_fee(self):
        actual = dict(POSTING, posting_id="2bdeec668dcc0abecdbaeaaba4f594c6199f955563cb92fb86b5b8d429281249", event_id="reverse",
                      signed_principal=-10000, signed_interchange=-150,
                      posting_date="2026-10-09", adjustment_reason="REVERSAL")
        self.assertEqual(self.verify([POSTING, actual], "2026-10-09")["count"], 1)
        with self.assertRaisesRegex(ValueError, "Posting mismatch"):
            self.verify([dict(actual, signed_interchange=0)], "2026-10-09")

    def test_empty_and_non_monetary_chains(self):
        self.assertEqual(self.verify([], states={}, chains={}), {"count": 0, "sum": "0" * 64})
        reverse_before_clear = dict(REVERSE, logical_seq=2)
        self.assertEqual(self.verify([], chains={"tx-1": [reverse_before_clear]})["count"], 0)


def journal_rows():
    auth = {"event_id": "auth", "event_type": "AUTH_DECISION", "logical_seq": 1,
            "payload": dict(TX, amount=10000, decision="APPROVE")}
    rows = {}
    for event in (auth, CLEAR, REVERSE):
        event = dict(event, run_id="run-1", transaction_id="tx-1", source_seq=1,
                     event_time_ms=1, payload_hash="hash")
        rows[event["event_id"]] = {"event_id": event["event_id"], "run_id": "run-1",
                                 "transaction_id": "tx-1", "validation_state": "VALID",
                                 "first_ingest_time_ms": 1, "payload_json": json.dumps(event)}
    return rows


class TestClosePostingGate(unittest.TestCase):
    def setUp(self):
        client = patch.object(worker, "HudiPostingTable")
        client.start().return_value.latest_instant.return_value = "instant"
        self.addCleanup(client.stop)

    def test_poll_reconstructs_journal_and_persists_mismatch_under_lock(self):
        for actual, ready in (({}, False), ({POSTING["posting_id"]: POSTING}, True)):
            with self.subTest(ready=ready):
                table = CloseTable()
                table.day["canonical_offsets"] = copy.deepcopy(TARGET)
                table.completed = copy.deepcopy(TARGET)
                reasons = []

                def block(run_id, day, reason):
                    self.assertTrue(table.locked)
                    self.assertEqual((run_id, day), ("run-1", DAY))
                    reasons.append(reason)

                table.block_close_day = block

                def snapshot(spark, path, tx_ids, key, **kwargs):
                    return {worker.TABLE_LEDGER_EVENTS: journal_rows(),
                            worker.TABLE_TRANSACTIONS: {}, worker.TABLE_SETTLEMENT_POSTINGS: actual}[path]

                with patch.object(worker, "read_snapshot", side_effect=snapshot):
                    result = worker.poll_close_days(None, table)
                self.assertEqual(result, [("run-1", DAY)] if ready else [])
                self.assertEqual(len(reasons), 0 if ready else 1)
                if reasons:
                    self.assertIn("Posting mismatch", reasons[0])
                self.assertFalse(table.locked)

    def test_unavailable_snapshot_releases_lock_without_returning_ready_day(self):
        table = CloseTable()
        table.day["canonical_offsets"] = TARGET
        table.completed = TARGET
        with patch.object(worker, "read_snapshot", side_effect=RuntimeError("unavailable")):
            with self.assertRaisesRegex(RuntimeError, "unavailable"):
                worker.poll_close_days(None, table)
        self.assertFalse(table.locked)
