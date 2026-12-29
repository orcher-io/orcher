"""Tests for name_upgrading_release.py. Run: python3 -m unittest discover .github/scripts"""

import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from name_upgrading_release import gather, note_files  # noqa: E402

HEAD = "# Upgrading\n\nIntro.\n"
OLD = "## 0.7.23\n\n- An old note.\n"


class Gather(unittest.TestCase):
    def test_note_files_go_under_the_version_before_older_releases(self):
        out = gather(HEAD + "\n" + OLD, "0.8.0", ["- First.\n", "- Second.\n"])
        self.assertEqual(out, HEAD + "\n## 0.8.0\n\n- First.\n- Second.\n\n" + OLD)

    def test_unreleased_notes_come_first_and_the_heading_goes(self):
        upgrading = HEAD + "\n## Unreleased\n\n- Written in place.\n\n" + OLD
        out = gather(upgrading, "0.8.0", ["- From a file.\n"])
        self.assertEqual(
            out, HEAD + "\n## 0.8.0\n\n- Written in place.\n- From a file.\n\n" + OLD
        )
        self.assertNotIn("Unreleased", out)

    def test_unreleased_alone_is_named(self):
        upgrading = HEAD + "\n## Unreleased\n\n- Written in place.\n\n" + OLD
        out = gather(upgrading, "0.8.0", [])
        self.assertEqual(out, HEAD + "\n## 0.8.0\n\n- Written in place.\n\n" + OLD)

    def test_an_empty_unreleased_section_is_dropped(self):
        out = gather(HEAD + "\n## Unreleased\n\n" + OLD, "0.8.0", [])
        self.assertEqual(out, HEAD + "\n" + OLD)

    def test_nothing_to_gather(self):
        self.assertIsNone(gather(HEAD + "\n" + OLD, "0.8.0", ["\n"]))

    def test_a_version_already_there_is_refused(self):
        with self.assertRaises(SystemExit):
            gather(HEAD + "\n## 0.8.0\n\n- x\n", "0.8.0", ["- y\n"])

    def test_files_are_read_in_name_order_without_the_guide(self):
        with tempfile.TemporaryDirectory() as d:
            for name in ["b.md", "a.md", "README.md", "c.txt"]:
                (pathlib.Path(d) / name).write_text("- x\n")
            self.assertEqual([f.name for f in note_files(pathlib.Path(d))], ["a.md", "b.md"])


if __name__ == "__main__":
    unittest.main()
