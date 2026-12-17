# History rewrite, 2026-12-17

The history of this repository was rewritten and force-pushed on 2026-12-17.
Every commit id changed. Branch and tag names did not.

What changed in a commit: its author and committer metadata was normalised,
and a commit id quoted in a commit message now names the new commit.
No file content changed: every new commit has the same tree as the commit it
replaces, so the tree id in the map holds for both.
Dates, parents and messages are otherwise as they were.

Commit ids written down before that date refer to the old history. That
includes ids inside this repository's own records, ledgers and evidence
files, which were not edited, and ids recorded in other repositories.

`history-rewrite-2026-12.map` translates them, one commit per line:

    <old id> <new id> <tree id>

To translate an id, full or abbreviated:

    grep '^<old id>' docs/history-rewrite-2026-12.map

A lock file or workflow that pins this repository by commit id needs the new
id; the old commits are no longer part of any branch or tag.
