"""Lab 5B CSV parser. One physical line per record in the supplied feed."""
import csv
import hashlib
import re
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from urllib.parse import unquote, urlparse

from event_generator import HEADER, CATEGORIES, VIEW_SPELLINGS, CART_SPELLINGS, BUY_SPELLINGS

ACTIONS = {**dict.fromkeys(VIEW_SPELLINGS, "view"),
           **dict.fromkeys(CART_SPELLINGS, "add_to_cart"),
           **dict.fromkeys(BUY_SPELLINGS, "purchase")}
PRODUCTS = {str(i): category for i, category in enumerate(
    (c for c, products in CATEGORIES.items() for _ in products), 9001)}
LABELS = {c.lower(): c for c in CATEGORIES}


def parse_time(value):
    try:
        if re.fullmatch(r"[0-9]{13}", value):
            return datetime.fromtimestamp(int(value) / 1000, timezone.utc)
        if re.fullmatch(r"[0-9]{2}/[0-9]{2}/[0-9]{4} [0-9]{2}:[0-9]{2}", value):
            return datetime.strptime(value, "%d/%m/%Y %H:%M").replace(tzinfo=timezone.utc)
        if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}", value):
            return datetime.fromisoformat(value).replace(tzinfo=timezone.utc)
        if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}[+-][0-9]{2}:[0-9]{2}", value):
            return datetime.fromisoformat(value).astimezone(timezone.utc)
    except (ValueError, OverflowError, OSError):
        pass
    return None


def normalise(fields):
    _, timestamp, session, _, product, label, action, qty, price, currency, device, city = fields[:12]
    flags = []
    supplied = LABELS.get(label.strip().lower().replace("&", "and"))
    category = PRODUCTS.get(product, supplied)
    if product not in PRODUCTS:
        flags.append("unknown_product" if product else "missing_product")
    elif supplied != category:
        flags.append("category_mismatch")
    if not session:
        flags.append("missing_session")
    if not device or not city:
        flags.append("missing_device_or_city")
    if len(fields) == 13 and fields[12] not in ("", "A", "B"):
        flags.append("unexpected_ab_variant")

    quantity = int(qty) if re.fullmatch(r"[0-9]{1,10}", qty) else None
    if not quantity or quantity > 2147483647:
        quantity = None
        flags.append("invalid_quantity")

    amount = None
    if currency not in ("GHS", "GHp"):
        flags.append("unknown_currency")
    elif not re.fullmatch(r"[0-9]{1,16}(?:\.[0-9]{1,2})?", price) or Decimal(price) <= 0:
        flags.append("invalid_price" if price else "missing_price")
    elif currency == "GHp" and "." in price:
        flags.append("fractional_pesewa_format")
    else:
        amount = Decimal(price) / (100 if currency == "GHp" else 1)
    return parse_time(timestamp), category, ACTIONS.get(action), quantity, amount, flags


def parse_file(row):
    path = Path(unquote(urlparse(row.path).path))
    # The generator sometimes copies to the final name before removing its partial file.
    stat = path.stat()
    if (path.with_name("." + path.name + ".partial").exists()
            or stat.st_size != row.length or row.length != len(row.content)
            or stat.st_mtime_ns // 1000000 != row.mtime_ms):
        raise RuntimeError(f"File still changing. Retry this checkpoint: {path.name}")
    if not row.content:
        raise ValueError(f"Empty file: {path.name}")
    digest = hashlib.sha256(row.content).digest()
    landed = datetime.fromtimestamp(row.mtime_ms / 1000, timezone.utc)
    lines = bytes(row.content).decode("utf-8-sig").splitlines()
    if not lines:
        raise ValueError(f"No physical records: {path.name}")
    widths = (12, 13)
    records = []
    for number, raw in enumerate(lines, 1):
        try:
            fields = next(csv.reader([raw], strict=True))
        except csv.Error:
            fields = []
        prefix = (path.name, number, digest, landed, raw)
        if number == 1 and fields in (HEADER, HEADER + ["ab_variant"]):
            widths = (len(fields),)
            kind = "header"
        elif number == 1 and ("event_id" in fields or len(set(fields) & set(HEADER)) >= 2):
            raise ValueError(f"Unexpected CSV header: {path.name}")
        elif len(fields) not in widths:
            kind = "malformed"
        else:
            records.append(prefix + ("data", fields[:12]) + normalise(fields))
            continue
        records.append(prefix + (kind, None, None, None, None, None, None, []))
    return len(lines), records
