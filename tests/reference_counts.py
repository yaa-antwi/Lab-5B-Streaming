"""Independent, read-only reference for a small, stopped Lab 5B file capture.

Run from the project root with Python 3.10 or newer. This checks the proposed
counting rules on source files. It does not test Spark or PostgreSQL.
"""

import argparse
import csv
import re
import subprocess
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from event_generator import (
    BUY_SPELLINGS, CART_SPELLINGS, CATEGORIES, HEADER, VIEW_SPELLINGS,
)

ACTIONS = {
    **dict.fromkeys(VIEW_SPELLINGS, "view"),
    **dict.fromkeys(CART_SPELLINGS, "add_to_cart"),
    **dict.fromkeys(BUY_SPELLINGS, "purchase"),
}
CATALOGUE = dict(enumerate(
    (category for category, products in CATEGORIES.items() for _ in products), 9001
))
LABELS = {name.lower(): name for name in CATEGORIES}


def parse_time(text):
    """Return the UTC instant, or None when a reporting minute is unknown."""
    try:
        if re.fullmatch(r"[0-9]{13}", text):
            return datetime.fromtimestamp(int(text) / 1000, timezone.utc)
        if re.fullmatch(r"[0-9]{2}/[0-9]{2}/[0-9]{4} [0-9]{2}:[0-9]{2}", text):
            return datetime.strptime(text, "%d/%m/%Y %H:%M").replace(tzinfo=timezone.utc)
        if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}", text):
            return datetime.fromisoformat(text).replace(tzinfo=timezone.utc)
        if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}[+-][0-9]{2}:[0-9]{2}", text):
            return datetime.fromisoformat(text).astimezone(timezone.utc)
    except (ValueError, OverflowError, OSError):
        return None
    return None


def source_rows(paths, counts):
    """Read one record per physical line, as emitted by the simulator."""
    for path in paths:
        widths = (12, 13)
        with path.open(encoding="utf-8-sig", newline="") as source:
            for number, line in enumerate(source, 1):
                counts["lines"] += 1
                try:
                    fields = next(csv.reader([line], strict=True))
                except csv.Error:
                    counts["structural"] += 1
                    continue
                if number == 1 and fields in (HEADER, HEADER + ["ab_variant"]):
                    counts["headers"] += 1
                    widths = (len(fields),)
                    continue
                if number == 1 and ("event_id" in fields or len(set(fields) & set(HEADER)) >= 2):
                    raise ValueError(f"Unrecognised header in {path.name}. Review the layout.")
                if len(fields) not in widths:
                    counts["structural"] += 1
                    continue
                yield tuple(fields[:12])  # Experiment assignment is not event identity.


def reference(paths):
    """Compare all versions before counting. No dependence on file arrival order."""
    counts = Counter()
    versions = defaultdict(set)
    for fields in source_rows(paths, counts):
        eid = fields[0]
        if not re.fullmatch(r"e-[0-9a-f]{13}", eid):
            counts["invalid_key"] += 1
        elif fields in versions[eid]:
            counts["repeat"] += 1
        else:
            versions[eid].add(fields)

    eligible = {}
    purchases = defaultdict(list)
    for eid, variants in versions.items():
        if len(variants) > 1:
            counts["conflict"] += len(variants)
            continue
        fields = next(iter(variants))
        _, time_text, _, _, product, label, action, *_ = fields
        stamp = parse_time(time_text)
        kind = ACTIONS.get(action)
        category = LABELS.get(label.strip().lower().replace("&", "and"))
        if re.fullmatch(r"[0-9]{4}", product):
            category = CATALOGUE.get(int(product), category)
        if stamp is None or not kind or not category:
            counts["unclassifiable"] += 1
            continue

        minute = stamp.replace(second=0, microsecond=0).isoformat()
        eligible[eid] = (minute, category, kind)
        if kind == "purchase":
            purchases[fields[1:]].append(eid)

    # Identical purchases with independent surviving IDs require review.
    for ids in purchases.values():
        if len(ids) > 1:
            for eid in ids:
                del eligible[eid]
                counts["ambiguous_purchase"] += 1

    buckets = Counter(eligible.values())
    counts["counted"] = len(eligible)
    classified = sum(value for key, value in counts.items() if key != "lines")
    if counts["lines"] != classified or sum(buckets.values()) != len(eligible):
        raise RuntimeError("Source lines or scoreboard counts do not reconcile")
    return counts, eligible, buckets


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path, nargs="?", default=ROOT / "landing")
    parser.add_argument("--check-replay", action="store_true",
                        help="Run the lab generator's replay in a temporary folder")
    args = parser.parse_args()
    paths = sorted(p for p in args.folder.glob("*.csv")
                   if p.is_file() and not p.name.startswith((".", "_")))
    if not paths:
        raise SystemExit("No CSV files in the selected folder")
    counts, events, buckets = reference(paths)
    if not counts["lines"]:
        raise SystemExit("The selected files are empty")

    def check(label, inputs):
        _, other_events, other_buckets = reference(inputs)
        if other_events != events or other_buckets != buckets:
            raise RuntimeError(f"{label} changed event membership or a minute bucket")
        print(f"PASS {label} ({len(events)} event IDs, {len(buckets)} non-empty buckets)")

    print(f"Files: {len(paths)}")
    for name, count in sorted(counts.items()):
        print(f"{name}: {count}")
    totals = Counter()
    for (_, category, action), count in buckets.items():
        totals[category, action] += count
    print("Category | Views | Cart adds | Purchases")
    actions = ("view", "add_to_cart", "purchase")
    for category in CATEGORIES:
        print(category, *(totals[category, a] for a in actions), sep=" | ")
    overall = Counter(kind for _, _, kind in events.values())
    print("All categories", *(overall[a] for a in actions), sep=" | ")
    check("reverse file order", paths[::-1])
    check("repeat all files in memory", paths + paths)
    if args.check_replay:
        with TemporaryDirectory(prefix="lab5b-replay-") as tmp:
            subprocess.run(
                [sys.executable, str(ROOT / "event_generator.py"),
                 "--replay", str(args.folder.resolve()), "--out", tmp],
                check=True, stdout=subprocess.DEVNULL,
            )
            copies = sorted(Path(tmp).glob("events_*.csv"))
            if not copies or {p.name for p in copies} & {p.name for p in paths}:
                raise RuntimeError("Expected replay files with new names")
            check(f"generator replay of {len(copies)} renamed files", paths + copies)


if __name__ == "__main__":
    main()
