def compute_positions(postings, bank_ids, currencies):
    """Aggregate verified monetary postings against the frozen reference sets."""
    positions = {
        (bank, currency): {
            "bank_id": bank, "currency": currency,
            "gross_receivable": 0, "gross_payable": 0,
            "interchange_receivable": 0, "interchange_payable": 0,
            "net_receivable": 0, "posting_count": 0,
        }
        for bank in bank_ids for currency in currencies
    }
    event_ids, posting_ids = set(), set()
    for posting in postings:
        event_id, posting_id = posting["event_id"], posting["posting_id"]
        if event_id in event_ids or posting_id in posting_ids:
            raise ValueError("Duplicate monetary event or posting")
        event_ids.add(event_id)
        posting_ids.add(posting_id)
        issuer, acquirer = posting["issuer_bank_id"], posting["acquirer_bank_id"]
        currency = posting["currency"]
        principal, fee = posting["signed_principal"], posting["signed_interchange"]
        if type(principal) is not int or type(fee) is not int:
            raise ValueError("Money must be integer minor units")
        for bank, gross, interchange in ((issuer, -principal, fee),
                                         (acquirer, principal, -fee)):
            if (bank, currency) not in positions:
                raise ValueError("Bank or currency absent from reference snapshot")
            row = positions[bank, currency]
            row["gross_receivable"] += max(gross, 0)
            row["gross_payable"] += max(-gross, 0)
            row["interchange_receivable"] += max(interchange, 0)
            row["interchange_payable"] += max(-interchange, 0)
        for bank in {issuer, acquirer}:
            positions[bank, currency]["posting_count"] += 1

    balances = {}
    for row in positions.values():
        credit = row["gross_receivable"] + row["interchange_receivable"]
        debit = row["gross_payable"] + row["interchange_payable"]
        row["net_receivable"] = credit - debit
        for value in (row[key] for key in row if key not in ("bank_id", "currency")):
            if not -(2**63) <= value < 2**63:
                raise OverflowError("Position exceeds signed 64-bit range")
        totals = balances.setdefault(row["currency"], [0, 0, 0])
        totals[0] += row["net_receivable"]
        totals[1] += debit
        totals[2] += credit
    if any(net != 0 or debit != credit for net, debit, credit in balances.values()):
        raise ValueError("Unbalanced currency positions")
    return [positions[key] for key in sorted(positions)]
