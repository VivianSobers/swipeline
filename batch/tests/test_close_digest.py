import json
from pathlib import Path
import unittest

from batch.close_digest import compute


class TestCloseDigest(unittest.TestCase):
    def test_shared_golden_vectors(self):
        path = Path(__file__).resolve().parents[2] / "schemas/testdata/close_digest.json"
        fixture = json.loads(path.read_text(encoding="utf-8"))
        self.assertGreaterEqual(len(fixture["vectors"]), 5)
        for vector in fixture["vectors"]:
            with self.subTest(vector=vector["name"]):
                self.assertEqual(
                    compute(vector["run_id"], vector["day"], vector["entries"]),
                    (vector["ids"], vector["content"]),
                )

    def test_rejects_changed_duplicate_in_either_order(self):
        entries = [
            {"kind": "decision", "id": "a", "payload_hash": "0" * 64},
            {"kind": "decision", "id": "a", "payload_hash": "f" * 64},
        ]
        for ordered in (entries, entries[::-1]):
            with self.subTest(entries=ordered):
                with self.assertRaisesRegex(ValueError, "conflicting payload hash"):
                    compute("run", "2026-10-08", ordered)

    def test_run_and_day_affect_only_id_digest_with_distinct_boundaries(self):
        entries = [{"kind": "decision", "id": "a", "payload_hash": "0" * 64}]
        base_ids, base_content = compute("ab", "c", entries)
        for run_id, day in (("a", "bc"), ("ab", "d"), ("cd", "c")):
            with self.subTest(run_id=run_id, day=day):
                ids, content = compute(run_id, day, entries)
                self.assertNotEqual(ids, base_ids)
                self.assertEqual(content, base_content)
