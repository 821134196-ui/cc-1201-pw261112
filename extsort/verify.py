"""Verification helpers: sortedness, stability and multiset equality."""

from __future__ import annotations


def load_rows(path):
    rows = []
    with open(path, "rb") as f:
        for raw in f:
            line = raw.decode("utf-8").rstrip("\n")
            key, _, payload = line.partition("\t")
            rows.append((key, payload))
    return rows


def verify_output(input_path, output_path, payload_index=True):
    """Check that output_path is a stable sort of input_path by key.

    Returns a dict with:
      ok             - exact match against a stable reference sort
      sorted         - keys are non-decreasing
      stable         - within equal keys, original input order is preserved
                       (uses the ``r<NNNNNNN>-`` index embedded in payloads
                       when payload_index is True)
      rows_in/rows_out, first_mismatch
    """
    rows = load_rows(input_path)
    expected = [f"{k}\t{p}" for k, p in sorted(rows, key=lambda r: r[0])]
    with open(output_path, "rb") as f:
        actual = [raw.decode("utf-8").rstrip("\n") for raw in f]

    first_mismatch = None
    for i, (e, a) in enumerate(zip(expected, actual)):
        if e != a:
            first_mismatch = i
            break
    exact = first_mismatch is None and len(expected) == len(actual)

    keys = [line.partition("\t")[0] for line in actual]
    is_sorted = all(keys[i] <= keys[i + 1] for i in range(len(keys) - 1))

    stable = True
    if payload_index:
        last_idx_for_key = {}
        for line in actual:
            key, _, payload = line.partition("\t")
            idx = payload.split("-", 1)[0]
            if idx.startswith("r") and idx[1:].isdigit():
                n = int(idx[1:])
                if n < last_idx_for_key.get(key, -1):
                    stable = False
                    break
                last_idx_for_key[key] = n

    return {
        "ok": exact and is_sorted,
        "exact_match": exact,
        "sorted": is_sorted,
        "stable": stable,
        "rows_in": len(expected),
        "rows_out": len(actual),
        "first_mismatch": first_mismatch,
    }
