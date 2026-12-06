#!/usr/bin/env python3
# EDR ETL: download the Ukrainian state company-register dump (data.gov.ua, CC BY 4.0)
# and build edr.db (SQLite). Field map follows the official UO_schema / edr-tools.
import html
import json
import os
import re
import sqlite3
import sys
import time
import urllib.request
import zipfile
from datetime import datetime, timezone

HOME = os.path.expanduser("~")
BASE = os.path.join(HOME, "venture", "edr")
DATA = os.path.join(BASE, "data")
DB_PATH = os.path.join(BASE, "edr.db")
DB_NEW = os.path.join(BASE, "edr_new.db")
DATASET = "a1799820-195b-4982-8141-6e84f58103e7"
UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) edr-etl/1.0"}
CHUNK = 1 << 23  # 8 MB

def log(msg):
    print(f"{datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')} {msg}", flush=True)

# ── sources ─────────────────────────────────────────────────────────────────
# Primary: HuggingFace mirror of the official dump (automation-friendly, no WAF).
# Fallback: data.gov.ua stable resource URL (Cloudflare may 403 non-browser clients).
SOURCES = [
    ("huggingface-mirror",
     "https://huggingface.co/datasets/JoTalbot/ua-open-data/resolve/main/edr/UO.zip"),
    ("data.gov.ua-stable",
     "https://data.gov.ua/dataset/03cc1239-3988-4451-aa0d-aadb77448714/resource/d40cc921-39bb-44fd-be06-dc02589f45c6/download/uo.zip"),
]

def download(url, dest):
    req = urllib.request.Request(url, headers=UA)
    t0 = time.time()
    with urllib.request.urlopen(req, timeout=600) as r, open(dest, "wb") as f:
        total = 0
        while True:
            b = r.read(CHUNK)
            if not b:
                break
            f.write(b)
            total += len(b)
    dt = time.time() - t0
    log(f"downloaded {total/1e6:.0f} MB in {dt:.0f}s ({total/1e6/max(dt,1):.1f} MB/s)")
    return total

# ── record parsing (flat, attribute-less records; split on </SUBJECT>) ───────
def one(chunk, tag):
    m = re.search(rf"<{tag}>(.*?)</{tag}>", chunk, re.S)
    if not m:
        return None
    return html.unescape(m.group(1)).strip() or None

def many(chunk, tag):
    return [html.unescape(x).strip() for x in re.findall(rf"<{tag}>(.*?)</{tag}>", chunk, re.S) if x.strip()]

PUNCT = re.compile(r"[^\w\s]+", re.U)

def norm_name(s):
    if not s:
        return None
    s2 = PUNCT.sub(" ", s.lower())
    return re.sub(r"\s+", " ", s2).strip() or None

# Ukrainian passport transliteration (approximation for search)
TRANS = [
    ("є", "ie"), ("ї", "i"), ("й", "i"), ("ю", "iu"), ("я", "ia"),
    ("ж", "zh"), ("х", "kh"), ("ц", "ts"), ("ч", "ch"), ("ш", "sh"), ("щ", "shch"),
    ("а", "a"), ("б", "b"), ("в", "v"), ("г", "h"), ("ґ", "g"), ("д", "d"), ("е", "e"),
    ("з", "z"), ("и", "y"), ("і", "i"), ("к", "k"), ("л", "l"), ("м", "m"), ("н", "n"),
    ("о", "o"), ("п", "p"), ("р", "r"), ("с", "s"), ("т", "t"), ("у", "u"), ("ф", "f"), ("ь", ""),
]
TRANS_MAP = str.maketrans({k: v for k, v in TRANS})

def translit(s):
    if not s:
        return None
    t = s.lower().translate(TRANS_MAP)
    t = PUNCT.sub(" ", t)
    return re.sub(r"\s+", " ", t).strip() or None

def parse_record(chunk):
    edrpou = one(chunk, "EDRPOU")
    if not edrpou:
        return None
    reg = one(chunk, "REGISTRATION") or ""
    m = re.match(r"(\d{2}\.\d{2}\.\d{4})", reg)
    reg_date = m.group(1) if m else None
    director = one(chunk, "SIGNER") or one(chunk, "BOSS")
    if director:
        director = director.split(";")[0].strip() or None
    founders = many(chunk, "FOUNDER")
    beneficiaries = many(chunk, "BENEFICIARY")
    signatories = many(chunk, "SIGNER")
    name = one(chunk, "NAME")
    return (
        edrpou,
        name,
        norm_name(name),
        translit(name),
        one(chunk, "SHORT_NAME"),
        one(chunk, "OPF"),
        one(chunk, "STAN"),
        reg_date,
        director,
        json.dumps(founders, ensure_ascii=False) if founders else None,
        json.dumps(beneficiaries, ensure_ascii=False) if beneficiaries else None,
        json.dumps(signatories, ensure_ascii=False) if signatories else None,
        one(chunk, "RECORD"),
    )

COLS = ("edrpou, name, name_norm, name_translit, short_name, form, status, reg_date, "
        "director, founders_json, beneficiaries_json, signatories_json, record_id")
Q = 13

def init_db(path):
    if os.path.exists(path):
        os.remove(path)
    conn = sqlite3.connect(path)
    conn.executescript("""
    PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF;
    CREATE TABLE company(
      edrpou TEXT PRIMARY KEY,
      name TEXT, name_norm TEXT, name_translit TEXT, short_name TEXT,
      form TEXT, status TEXT, reg_date TEXT, director TEXT,
      founders_json TEXT, beneficiaries_json TEXT, signatories_json TEXT,
      record_id TEXT
    );
    """)
    return conn

def stream_records(zip_path):
    with zipfile.ZipFile(zip_path) as z:
        entry = next(n for n in z.namelist() if n.lower().endswith(".xml"))
        log(f"zip entry: {entry}")
        with z.open(entry) as f:
            buf = b""
            while True:
                b = f.read(CHUNK)
                if not b:
                    break
                buf += b
                # keep a tail to avoid cutting the separator
                parts = buf.split(b"</SUBJECT>")
                for p in parts[:-1]:
                    yield p
                buf = parts[-1] if parts else b""
            if buf.strip():
                yield buf

def main():
    os.makedirs(DATA, exist_ok=True)
    dest = os.path.join(DATA, "uo.zip")
    if os.path.exists(dest) and os.path.getsize(dest) > 100_000_000:
        log(f"using existing uo.zip ({os.path.getsize(dest)/1e6:.0f} MB), skipping download")
    else:
        ok = False
        for name, url in SOURCES:
            try:
                log(f"downloading from {name}: {url}")
                download(url, dest)
                if os.path.getsize(dest) > 100_000_000:
                    ok = True
                    break
                log(f"{name}: file too small ({os.path.getsize(dest)} bytes), trying next source")
            except Exception as e:
                log(f"{name} failed: {e}")
        if not ok:
            log("FATAL: could not download the UO dump from any source")
            sys.exit(1)

    conn = init_db(DB_NEW)
    ins = f"INSERT OR REPLACE INTO company ({COLS}) VALUES ({','.join('?'*Q)})"
    n = bad = 0
    t0 = time.time()
    batch = []
    for raw in stream_records(dest):
        try:
            chunk = raw.decode("cp1251", "replace")
        except Exception:
            bad += 1
            continue
        rec = parse_record(chunk)
        if rec is None:
            bad += 1
            continue
        batch.append(rec)
        if len(batch) >= 10000:
            conn.executemany(ins, batch)
            n += len(batch)
            batch = []
            if n % 200000 == 0:
                log(f"parsed {n} records ({n/(time.time()-t0):.0f}/s)")
    if batch:
        conn.executemany(ins, batch)
        n += len(batch)
    log(f"indexing {n} records...")
    conn.executescript(
        "CREATE INDEX ix_company_norm ON company(name_norm);"
        "CREATE INDEX ix_company_translit ON company(name_translit);"
        "CREATE INDEX ix_company_status ON company(status);")
    conn.commit()
    conn.close()
    os.replace(DB_NEW, DB_PATH)
    db_mb = os.path.getsize(DB_PATH) / 1e6
    log(f"DONE: {n} companies, {bad} skipped, db {db_mb:.0f} MB, "
        f"{(time.time()-t0)/60:.1f} min parse time")

if __name__ == "__main__":
    main()
