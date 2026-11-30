import hashlib


def _hash_fields(*fields: str) -> int:
    digest = hashlib.sha256()
    for field in fields:
        encoded = field.encode("utf-8")
        digest.update(len(encoded).to_bytes(8, "big"))
        digest.update(encoded)
    return int.from_bytes(digest.digest(), "big")


def compute(run_id: str, day: str, entries: list[dict]) -> tuple[dict, dict]:
    """Reconcile unique typed IDs and reject conflicting immutable payload hashes."""
    seen = {}
    ids, content = 0, 0
    for entry in entries:
        kind, entry_id, payload_hash = entry["kind"], entry["id"], entry["payload_hash"]
        key = (kind, entry_id)
        if key in seen:
            if seen[key] != payload_hash:
                raise ValueError(f"conflicting payload hash for {kind} ID {entry_id!r}")
            continue
        seen[key] = payload_hash
        ids += _hash_fields(run_id, day, kind, entry_id)
        content += _hash_fields(entry_id, payload_hash)
    modulus = 1 << 256
    return (
        {"count": len(seen), "sum": f"{ids % modulus:064x}"},
        {"count": len(seen), "sum": f"{content % modulus:064x}"},
    )
