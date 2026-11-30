"""A replay-safe, single-host queue for extracting terms from UTF-8 text."""
import argparse
import hashlib
import json
import re
import sqlite3
import time
import uuid
from collections import Counter
from contextlib import closing
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS documents(
    id TEXT PRIMARY KEY, body BLOB NOT NULL, state TEXT NOT NULL DEFAULT 'pending',
    owner TEXT, expires REAL, attempts INTEGER NOT NULL DEFAULT 0, result TEXT, error TEXT
)
"""


def connect(path):
    db = sqlite3.connect(path, timeout=10)
    db.row_factory = sqlite3.Row
    db.execute(SCHEMA)
    return db


def enqueue(db, body):
    if len(body) > 1_000_000:
        raise ValueError("Maximum document size is 1 MB")
    key = hashlib.sha256(body).hexdigest()
    with db:
        db.execute("INSERT OR IGNORE INTO documents(id, body) VALUES (?, ?)", (key, body))
    return key


def claim(db, now, ttl=30):
    with db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("""SELECT id, body FROM documents
            WHERE state='pending' OR (state='running' AND expires<=?)
            ORDER BY rowid LIMIT 1""", (now,)).fetchone()
        if row is None:
            return None
        owner = uuid.uuid4().hex
        db.execute("""UPDATE documents SET state='running', owner=?, expires=?, attempts=attempts+1
            WHERE id=?""", (owner, now + ttl, row["id"]))
        return row["id"], bytes(row["body"]), owner


def finish(db, key, owner, result=None, error=None):
    with db:
        cursor = db.execute("""UPDATE documents SET state=?, result=?, error=?, owner=NULL, expires=NULL
            WHERE id=? AND owner=? AND state='running'""",
            ("failed" if error else "done", json.dumps(result) if result is not None else None, error, key, owner))
        return cursor.rowcount == 1


def process_one(db):
    job = claim(db, time.time())
    if job is None:
        return False
    key, body, owner = job
    try:
        words = re.findall(r"[^\W_]+", body.decode("utf8").casefold())
    except UnicodeDecodeError:
        finish(db, key, owner, error="invalid_utf8")
    else:
        result = {"word_count": len(words), "top_terms": sorted(Counter(words).items(), key=lambda x: (-x[1], x[0]))[:5]}
        finish(db, key, owner, result=result)
    return True


def status(db):
    rows = db.execute("SELECT id, state, attempts, result, error FROM documents ORDER BY rowid")
    return [{**dict(row), "result": json.loads(row["result"]) if row["result"] else None} for row in rows]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", default="ingest.sqlite3")
    subs = parser.add_subparsers(dest="action", required=True)
    subs.add_parser("submit").add_argument("paths", nargs="+", type=Path)
    subs.add_parser("drain")
    subs.add_parser("status")
    args = parser.parse_args()
    with closing(connect(args.db)) as db:
        if args.action == "submit":
            for path in args.paths:
                with path.open("rb") as handle:
                    print(enqueue(db, handle.read(1_000_001)), path)
        elif args.action == "drain":
            while process_one(db):
                pass
        else:
            print(json.dumps(status(db), indent=2))


if __name__ == "__main__":
    main()
