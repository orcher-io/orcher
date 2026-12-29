#!/usr/bin/env python3
"""Gather the upgrade notes into UPGRADING.md under the version being released.

Each change adds its note as a file of its own in `upgrading.d/`, so two pull
requests never edit the same lines and never conflict over their notes. The
release pull request gets one more commit, like the lockfile's: every note
file goes, in file-name order, into a section named with the version
release-please wrote into [workspace.package], and the files are removed.

Notes still written under "## Unreleased" in UPGRADING.md, as changes did
before the note files, go first in that section, so a branch opened before
then needs no change.

Doing it by hand was forgotten: 0.7.16's and 0.7.17's notes were both still
"Unreleased" after both had shipped.

Prints what it did and exits 0 when there is nothing to gather.
"""

from __future__ import annotations

import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from sync_lockfile_version import ROOT, workspace_version  # noqa: E402

HEADING = "## Unreleased"
NOTES = "upgrading.d"
# The folder's own guide, not a note.
GUIDE = "README.md"


def note_files(folder: pathlib.Path) -> list[pathlib.Path]:
    """The note files in `folder`, in the order they are gathered."""
    if not folder.is_dir():
        return []
    return sorted(
        path for path in folder.iterdir() if path.suffix == ".md" and path.name != GUIDE
    )


def gather(upgrading: str, version: str, notes: list[str]) -> str | None:
    """`upgrading` with its Unreleased notes and then `notes` under a section
    named `version`, or None when there is nothing to put there.

    The section goes where Unreleased was, or else before the first release's
    section. An empty Unreleased section is dropped.
    """
    lines = upgrading.split("\n")
    unreleased: list[str] = []
    at = None
    if HEADING in lines:
        at = lines.index(HEADING)
        end = next(
            (i for i in range(at + 1, len(lines)) if lines[i].startswith("## ")),
            len(lines),
        )
        unreleased = lines[at + 1 : end]
        del lines[at:end]
    body = "\n".join(unreleased).strip("\n")
    gathered = [note.strip("\n") for note in notes if note.strip()]
    parts = ([body] if body.strip() else []) + gathered
    if not parts:
        return "\n".join(lines) if at is not None else None
    if f"## {version}" in lines:
        sys.exit(f"UPGRADING.md already has a section for {version}, and new notes too")
    if at is None:
        at = next((i for i, line in enumerate(lines) if line.startswith("## ")), len(lines))
    section = [f"## {version}", ""] + "\n".join(parts).split("\n") + [""]
    lines[at:at] = section
    return "\n".join(lines)


def main() -> None:
    version = workspace_version((ROOT / "Cargo.toml").read_text())
    path = ROOT / "UPGRADING.md"
    files = note_files(ROOT / NOTES)
    gathered = gather(path.read_text(), version, [f.read_text() for f in files])
    if gathered is None:
        print("No upgrade notes to gather")
        return
    path.write_text(gathered)
    for f in files:
        f.unlink()
    print(f"UPGRADING.md: {len(files)} note files and any Unreleased notes are now under {version}")


if __name__ == "__main__":
    main()
