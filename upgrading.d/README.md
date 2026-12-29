# Upgrade notes waiting for a release

A change that alters what an existing deployment or client sees adds its
upgrade note here, as a file of its own, instead of editing UPGRADING.md.
Two pull requests then never edit the same lines, so their notes never
conflict.

- Name the file after the change, such as `actor-call-timeout.md`.
- Write it as it should read in UPGRADING.md: one or more list items, a
  bold first sentence for a change that needs action. Use no headings: a
  line starting with `#` would end the release's section.
- Don't add notes under `## Unreleased` in UPGRADING.md any more. The
  release still gathers them, but after the next release has gone out, a
  branch's leftover Unreleased note would land in that already released
  section without a warning.
- The release pull request moves every file here, in file-name order, into
  UPGRADING.md under the version being released, and removes the files
  (`.github/scripts/name_upgrading_release.py`).
