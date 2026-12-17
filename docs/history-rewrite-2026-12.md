# History rewrite, 2026-12-17

The history of this repository was rewritten and force-pushed on 2026-12-17.
Every commit id changed. Branch and tag names did not.

What changed in a commit: its author and committer metadata was normalised,
and where a commit message quotes a commit id of this repository, it now
quotes the new id. Commit signatures were not carried over.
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

## Ids the map does not cover

Three ids cited in `docs/durable-pilot/closeout-nuc.json` and
`docs/durable-pilot/report.md` have no line in the map:
`375feb4568632f931c1800fdecdff764c4b9b842`, `7ce0492` and `d1f4387`. They
are commits of the branch behind pull request #37. That pull request was
merged by squash and its branch deleted, so when the history was rewritten
those commits were on no branch or tag: they were not rewritten and have no
new id. The squash commit of #37, which carries the branch's changes onto
`main`, is in the map. The evidence files were left as written.
