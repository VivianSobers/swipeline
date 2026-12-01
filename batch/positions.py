import hashlib
import json


def _checksum(value):
    content = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(content.encode("utf-8")).hexdigest()


def rerun_complete_day(spark, coordinator, run_id, day, bank_ids, currencies,
                       posting_table=None, table_path=None):
    """Recompute a published day from verified frozen inputs without writing."""
    from batch.hudi_tables import HudiPostingTable

    if not coordinator.acquire_advisory_lock():
        raise RuntimeError("Settlement rerun lock is busy")
    try:
        manifest = coordinator.get_settlement_manifest(run_id, day)
        if manifest["state"] != "COMPLETE":
            raise RuntimeError("Settlement rerun requires a complete day")
        table = posting_table if posting_table is not None else HudiPostingTable(spark)
        postings = table.read_frozen(run_id, day, manifest["posting_instant"],
                                     manifest["posting_count"], manifest["posting_digest"])
        positions = compute_positions(postings, bank_ids, currencies)
        return write_positions(spark, coordinator, run_id, day, positions, table_path=table_path)
    finally:
        coordinator.release_advisory_lock()


def write_positions(spark, coordinator, run_id, day, positions, table_path=None):
    """Verify immutable keyed results before publishing the complete manifest."""
    from batch.hudi_tables import (
        HUDI_OPTIONS_SETTLEMENT_POSITIONS, SCHEMA_SETTLEMENT_POSITIONS,
        TABLE_SETTLEMENT_POSITIONS, is_hudi_table,
    )

    if not coordinator.acquire_advisory_lock():
        raise RuntimeError("Position writer lock is busy")
    try:
        manifest = coordinator.get_settlement_manifest(run_id, day)
        if manifest["state"] not in ("FROZEN", "COMPLETE"):
            raise RuntimeError("Positions require a frozen manifest")
        frozen = {key: value for key, value in manifest.items()
                  if key not in ("state", "positions_instant", "positions_checksum")}
        manifest_hash = _checksum(dict(frozen, run_id=run_id, day=day))
        rows = []
        keys = set()
        for position in sorted(positions, key=lambda row: (row["bank_id"], row["currency"])):
            key = (position["bank_id"], position["currency"])
            if key in keys:
                raise ValueError("Duplicate position key")
            keys.add(key)
            row = dict(position, position_id=_checksum([run_id, day, *key]),
                       run_id=run_id, settlement_date=day, result_revision=1,
                       manifest_hash=manifest_hash)
            row["business_checksum"] = _checksum(row)
            rows.append(row)
        if not rows:
            raise ValueError("Positions require reference rows")
        checksum = _checksum(rows)
        if manifest["state"] == "COMPLETE" and manifest["positions_checksum"] != checksum:
            raise RuntimeError("Conflicting complete day positions")
        path = table_path or TABLE_SETTLEMENT_POSITIONS

        def snapshot():
            if not is_hudi_table(spark, path):
                return []
            frame = spark.read.format("hudi").load(path)
            return [row.asDict() for row in frame.filter(
                (frame.run_id == run_id) & (frame.settlement_date == day)
            ).select(*SCHEMA_SETTLEMENT_POSITIONS.fieldNames(), "_hoodie_commit_time").collect()]

        existing = snapshot()
        if not existing and manifest["state"] == "FROZEN":
            frame = spark.createDataFrame(rows, SCHEMA_SETTLEMENT_POSITIONS)
            frame.write.format("hudi").options(**HUDI_OPTIONS_SETTLEMENT_POSITIONS).mode("append").save(path)
            existing = snapshot()
        actual = sorted(({key: value for key, value in row.items() if key != "_hoodie_commit_time"}
                         for row in existing), key=lambda row: (row["bank_id"], row["currency"]))
        if actual != rows:
            raise RuntimeError("Conflicting persisted positions")
        instants = {row["_hoodie_commit_time"] for row in existing}
        if len(instants) != 1 or not next(iter(instants)):
            raise RuntimeError("Conflicting position commit instants")
        instant = next(iter(instants))
        if manifest["state"] == "COMPLETE":
            if manifest["positions_instant"] != instant:
                raise RuntimeError("Conflicting complete day position instant")
        else:
            coordinator.complete_settlement(run_id, day, instant, checksum)
        return instant, checksum
    finally:
        coordinator.release_advisory_lock()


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
