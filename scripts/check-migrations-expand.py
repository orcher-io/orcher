#!/usr/bin/env python3
"""Refuse a migration that contracts the schema the previous release runs on.

An upgrade runs the new migrations while engines of the previous release are
still serving, and a one-release rollback puts those engines back on the new
schema without a restore. Both hold only if a migration expands the schema:
it adds tables, nullable columns, columns with a default, and indexes, and
leaves alone everything the previous release reads or writes. A migration
that drops, renames or narrows something broke exactly that before: V121
dropped the unique constraint that 0.7.17's cron start named in ON CONFLICT,
so every 0.7.17 engine refused cron starts on the 0.7.18 schema.

So every migration added since the newest release is read here, and a
statement that contracts the schema is refused unless the line before it
says why it is safe:

    -- contract: <why the previous release no longer uses this>

The rule it stands for: drop or narrow something only one release after the
code stopped using it, so the release before can't meet it. A migration that
a release already shipped is never changed, since it has run everywhere.

    scripts/check-migrations-expand.py [--base TAG]   # default: newest v* tag
"""

import argparse
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MIGRATIONS = "crates/storage/src/migrations/sql/postgres"

# Statements that take away or narrow something an older engine may use.
CONTRACTING = [
    (r"\bDROP\s+TABLE\b", "drops a table"),
    (r"\bDROP\s+COLUMN\b", "drops a column"),
    (r"\bRENAME\b", "renames a table or column"),
    (r"\bALTER\s+COLUMN\s+\S+\s+(SET\s+DATA\s+)?TYPE\b", "changes a column's type"),
    (r"\bSET\s+NOT\s+NULL\b", "makes a column NOT NULL"),
    (r"\bDROP\s+CONSTRAINT\b", "drops a constraint an older engine may name"),
    (r"\bDROP\s+(UNIQUE\s+)?INDEX\b", "drops an index an older engine may rely on"),
    (r"\bADD\s+(CONSTRAINT\s+\S+\s+)?(UNIQUE|CHECK|FOREIGN\s+KEY|PRIMARY\s+KEY|EXCLUDE)\b",
     "adds a constraint older engines' writes may break"),
    (r"\bCREATE\s+UNIQUE\s+INDEX\b", "adds a unique index older engines' writes may break"),
    (r"\bDROP\s+(FUNCTION|TRIGGER|TYPE|VIEW|SEQUENCE)\b", "drops an object an older engine may use"),
]

ADD_COLUMN_NOT_NULL = re.compile(r"\bADD\s+COLUMN\b(?P<rest>[^,;]*)", re.I | re.S)
ALLOW = re.compile(r"--\s*contract:\s*\S")


def git(*args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(ROOT), *args], check=True, capture_output=True, text=True
    ).stdout


def newest_release() -> str:
    tags = git("ls-remote", "--tags", "--refs", "origin", "v*").split()
    versions = [t.rsplit("/", 1)[1] for t in tags if t.startswith("refs/tags/v")]

    def key(tag: str):
        return [int(p) if p.isdigit() else p for p in re.split(r"[.-]", tag[1:])]

    stable = [v for v in versions if re.fullmatch(r"v\d+\.\d+\.\d+", v)]
    if not stable:
        sys.exit("check-migrations: no release tag found")
    return max(stable, key=key)


def released_files(tag: str) -> dict:
    """The migration files the release shipped, by name, with their blob ids."""
    try:
        git("rev-parse", "--verify", "-q", f"refs/tags/{tag}")
    except subprocess.CalledProcessError:
        git("fetch", "-q", "--depth=1", "origin", f"refs/tags/{tag}:refs/tags/{tag}")
    listing = git("ls-tree", f"{tag}:{MIGRATIONS}")
    files = {}
    for line in listing.splitlines():
        meta, name = line.split("\t", 1)
        files[name] = meta.split()[2]
    return files


def statements(sql: str):
    """Each statement with the comment lines right before it."""
    out, buf, notes = [], [], []
    for line in sql.splitlines():
        stripped = line.strip()
        if stripped.startswith("--"):
            notes.append(stripped)
            continue
        code = line.split("--", 1)[0]
        if not buf and not code.strip():
            notes = [] if not stripped else notes
            continue
        buf.append(code)
        if code.rstrip().endswith(";"):
            out.append((" ".join(buf), list(notes)))
            buf, notes = [], []
    if buf:
        out.append((" ".join(buf), list(notes)))
    return out


def problems(sql: str):
    found = []
    for statement, notes in statements(sql):
        if any(ALLOW.search(n) for n in notes):
            continue
        reasons = [why for pattern, why in CONTRACTING if re.search(pattern, statement, re.I)]
        for add in ADD_COLUMN_NOT_NULL.finditer(statement):
            rest = add.group("rest")
            if re.search(r"\bNOT\s+NULL\b", rest, re.I) and not re.search(r"\bDEFAULT\b", rest, re.I):
                reasons.append("adds a NOT NULL column without a default, which older engines' inserts leave out")
        if reasons:
            found.append((" ".join(statement.split())[:160], reasons))
    return found


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", help="release tag to compare with (default: the newest)")
    args = parser.parse_args()
    base = args.base or newest_release()
    shipped = released_files(base)

    failed = False
    for path in sorted((ROOT / MIGRATIONS).glob("*.sql")):
        name = path.name
        if name in shipped:
            blob = git("hash-object", str(path)).strip()
            if blob != shipped[name]:
                print(f"{name}: changed since {base}, which shipped it; add a new migration instead")
                failed = True
            continue
        for statement, reasons in problems(path.read_text()):
            failed = True
            print(f"{name}: {'; '.join(reasons)}:\n    {statement}")
    if failed:
        print(
            f"\nA migration added since {base} must keep the schema {base} runs on: "
            "an upgrade runs it under engines of that release, and a rollback puts them back on it. "
            "Drop or narrow something only a release after the code stopped using it, and say so on "
            f"the line before the statement: -- contract: <why {base} no longer uses it>",
            file=sys.stderr,
        )
        return 1
    print(f"check-migrations: migrations since {base} only expand the schema")
    return 0


if __name__ == "__main__":
    sys.exit(main())
