import copy
import unittest

from batch.positions import compute_positions


def posting(event="clear", principal=10000, fee=150):
    return dict(posting_id=f"posting-{event}", event_id=event,
                issuer_bank_id="A", acquirer_bank_id="B", currency="USD",
                signed_principal=principal, signed_interchange=fee)


def position(bank, currency="USD", gross_in=0, gross_out=0, fee_in=0,
             fee_out=0, net=0, count=0):
    return {"bank_id": bank, "currency": currency,
            "gross_receivable": gross_in, "gross_payable": gross_out,
            "interchange_receivable": fee_in, "interchange_payable": fee_out,
            "net_receivable": net, "posting_count": count}


class PositionTests(unittest.TestCase):
    def test_clearing_example_preserves_gross_and_fee(self):
        self.assertEqual(compute_positions([posting()], ["A", "B", "C"], ["USD"]), [
            position("A", gross_out=10000, fee_in=150, net=-9850, count=1),
            position("B", gross_in=10000, fee_out=150, net=9850, count=1),
            position("C"),
        ])

    def test_chargeback_reverses_both_components(self):
        rows = [posting("chargeback", -10000, -150)]
        self.assertEqual(compute_positions(rows, ["A", "B"], ["USD"]), [
            position("A", gross_in=10000, fee_out=150, net=9850, count=1),
            position("B", gross_out=10000, fee_in=150, net=-9850, count=1),
        ])

    def test_clearing_and_chargeback_keep_gross_but_cancel_net(self):
        rows = [posting(), posting("chargeback", -10000, -150)]
        self.assertEqual(compute_positions(rows, ["A", "B"], ["USD"]), [
            position("A", gross_in=10000, gross_out=10000, fee_in=150,
                     fee_out=150, count=2),
            position("B", gross_in=10000, gross_out=10000, fee_in=150,
                     fee_out=150, count=2),
        ])

    def test_on_us_legs_cancel_and_count_posting_once(self):
        row = dict(posting(), acquirer_bank_id="A")
        self.assertEqual(compute_positions([row], ["A", "B"], ["USD"]), [
            position("A", gross_in=10000, gross_out=10000, fee_in=150,
                     fee_out=150, count=1),
            position("B"),
        ])

    def test_currencies_balance_separately_and_results_are_order_independent(self):
        rows = [posting(), dict(posting("eur", -200, -3), currency="EUR")]
        original = copy.deepcopy(rows)
        expected = [
            position("A", "EUR", gross_in=200, fee_out=3, net=197, count=1),
            position("A", gross_out=10000, fee_in=150, net=-9850, count=1),
            position("B", "EUR", gross_out=200, fee_in=3, net=-197, count=1),
            position("B", gross_in=10000, fee_out=150, net=9850, count=1),
            position("C", "EUR"), position("C"),
        ]
        result = compute_positions(rows, ["C", "B", "A"], ["USD", "EUR"])
        self.assertEqual(result, expected)
        self.assertEqual(compute_positions(rows[::-1], ["A", "B", "C"], ["EUR", "USD"]), expected)
        self.assertEqual(rows, original)
        for currency in ("USD", "EUR"):
            group = [row for row in result if row["currency"] == currency]
            self.assertEqual(sum(row["net_receivable"] for row in group), 0)
            self.assertEqual(sum(row["gross_receivable"] + row["interchange_receivable"]
                                 for row in group),
                             sum(row["gross_payable"] + row["interchange_payable"]
                                 for row in group))

    def test_empty_day_emits_reference_bank_currency_zero_rows(self):
        self.assertEqual(compute_positions([], ["B", "A"], ["USD", "EUR"]), [
            position("A", "EUR"), position("A"),
            position("B", "EUR"), position("B"),
        ])

    def test_duplicate_event_or_posting_is_rejected(self):
        for duplicate in (posting(), dict(posting(), posting_id="other"),
                          dict(posting("other"), posting_id="posting-clear")):
            with self.subTest(duplicate=duplicate):
                with self.assertRaisesRegex(ValueError, "[Dd]uplicate"):
                    compute_positions([posting(), duplicate], ["A", "B"], ["USD"])

    def test_unknown_bank_or_currency_fails_closed(self):
        for field, value in (("issuer_bank_id", "unknown"),
                             ("acquirer_bank_id", "unknown"), ("currency", "EUR")):
            with self.subTest(field=field):
                with self.assertRaisesRegex(ValueError, "reference"):
                    compute_positions([dict(posting(), **{field: value})], ["A", "B"], ["USD"])

    def test_stored_fee_is_used_without_recalculation(self):
        result = compute_positions([posting(fee=123)], ["A", "B"], ["USD"])
        self.assertEqual([row["net_receivable"] for row in result], [-9877, 9877])

    def test_wide_accumulation_is_exact_and_output_overflow_is_rejected(self):
        limit = 2**63 - 1
        result = compute_positions([posting(principal=limit, fee=0)], ["A", "B"], ["USD"])
        self.assertEqual([row["net_receivable"] for row in result], [-limit, limit])
        for rows in ([posting(principal=limit, fee=0), posting("extra", 1, 0)],
                     [posting(principal=limit, fee=0), posting("reverse", -limit, 0),
                      posting("extra", 1, 0)]):
            with self.subTest(rows=rows):
                with self.assertRaises(OverflowError):
                    compute_positions(rows, ["A", "B"], ["USD"])

    def test_money_must_be_integer_minor_units(self):
        for field in ("signed_principal", "signed_interchange"):
            with self.subTest(field=field):
                with self.assertRaisesRegex(ValueError, "integer"):
                    compute_positions([dict(posting(), **{field: 1.5})], ["A", "B"], ["USD"])
