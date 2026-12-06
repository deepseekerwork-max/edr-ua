#!/usr/bin/env python3
# Test CLI for edr.db: lookup by EDRPOU or name (normalized / transliterated).
import json
import os
import re
import sqlite3
import sys

DB = os.path.join(os.path.expanduser("~"), "venture", "edr", "edr.db")

if not os.path.exists(DB):
    print("edr.db not built yet")
    sys.exit(1)

q = " ".join(sys.argv[1:]).strip()
if not q:
    print("usage: lookup.py <edrpou | name>")
    sys.exit(1)

conn = sqlite3.connect(DB)
conn.row_factory = sqlite3.Row

PUNCT = re.compile(r"[^\w\s]+", re.U)
qn = re.sub(r"\s+", " ", PUNCT.sub(" ", q.lower())).strip()
qt = re.sub(r"\s+", " ", PUNCT.sub(" ", q.lower().translate(str.maketrans({
    "є": "ie", "ї": "i", "й": "i", "ю": "iu", "я": "ia", "ж": "zh", "х": "kh",
    "ц": "ts", "ч": "ch", "ш": "sh", "щ": "shch", "а": "a", "б": "b", "в": "v",
    "г": "h", "ґ": "g", "д": "d", "е": "e", "з": "z", "и": "y", "і": "i",
    "к": "k", "л": "l", "м": "m", "н": "n", "о": "o", "п": "p", "р": "r",
    "с": "s", "т": "t", "у": "u", "ф": "f", "ь": "",
})))).strip()

rows = []
if re.fullmatch(r"\d{8,10}", qn):
    rows = conn.execute("SELECT * FROM company WHERE edrpou=?", (qn.lstrip("0") or qn,)).fetchall()
    if not rows:
        rows = conn.execute("SELECT * FROM company WHERE edrpou LIKE ?", (f"%{qn}%",)).fetchall()
if not rows:
    like = f"%{qn}%"
    rows = conn.execute(
        """SELECT * FROM company
           WHERE name_norm LIKE ? OR name_translit LIKE ?
           ORDER BY CASE WHEN name_norm = ? THEN 0
                        WHEN name_norm LIKE ? THEN 1 ELSE 2 END, name_norm
           LIMIT 10""",
        (like, f"%{qt}%", qn, f"{qn}%")).fetchall()

if not rows:
    print(f"no matches for '{q}'")
    sys.exit(2)

for r in rows[:10]:
    out = dict(r)
    for k in ("founders_json", "beneficiaries_json", "signatories_json"):
        if out.get(k):
            try:
                out[k.replace("_json", "")] = json.loads(out.pop(k))
            except Exception:
                out.pop(k)
        else:
            out.pop(k)
    print(json.dumps(out, ensure_ascii=False, indent=1))
print(f"total: {len(rows[:10])}")
