# Upgrade notes waiting for a release

A change that alters what an existing deployment or client sees adds its
upgrade note here, as a file of its own, instead of editing UPGRADING.md.
Two pull requests then never edit the same lines, so their notes never
conflict.

- Name the file after the change, such as `actor-call-timeout.md`.
- Write it as it should read in UPGRADING.md: one or more list items, a
  bold first sentence for a change that needs action.
- The release pull request moves every file here, in file-name order, into
  UPGRADING.md under the version being released, and removes the files
  (`.github/scripts/name_upgrading_release.py`).
