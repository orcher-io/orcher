#!/usr/bin/env python3
"""Give UPGRADING.md's "## Unreleased" section the version being released.

Changes land with their upgrade notes under "## Unreleased", and a release
moves them under its own version, so a reader can tell what each release
changes. Done by hand, it was forgotten: 0.7.16's and 0.7.17's notes were both
still "Unreleased" after both had shipped. The release pull request now gets
it as one more commit, like the lockfile, from the version release-please
wrote into [workspace.package].

Prints what it did and exits 0 when there is nothing to name.
"""

from __future__ import annotations

import pathlib
import re
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from sync_lockfile_version import ROOT, workspace_version  # noqa: E402

HEADING = "## Unreleased"


def name_release(upgrading: str, version: str) -> str | None:
    """`upgrading` with its Unreleased section named `version`, or None when
    it has no Unreleased section or that section is empty."""
    lines = upgrading.split("\n")
    try:
        start = lines.index(HEADING)
    except ValueError:
        return None
    end = next(
        (i for i in range(start + 1, len(lines)) if lines[i].startswith("## ")),
        len(lines),
    )
    if not any(line.strip() for line in lines[start + 1 : end]):
        # An empty section is dropped rather than named.
        del lines[start:end]
        return "\n".join(lines)
    if f"## {version}" in lines:
        sys.exit(f"UPGRADING.md already has a section for {version}, and Unreleased notes too")
    lines[start] = f"## {version}"
    return "\n".join(lines)


def main() -> None:
    version = workspace_version((ROOT / "Cargo.toml").read_text())
    path = ROOT / "UPGRADING.md"
    named = name_release(path.read_text(), version)
    if named is None:
        print("UPGRADING.md has no Unreleased notes")
        return
    path.write_text(named)
    print(f"UPGRADING.md: Unreleased is now {version}")


if __name__ == "__main__":
    main()
