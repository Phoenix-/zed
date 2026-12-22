# Gorynych Nightly

The default branch is a buildable checkout. Nightly composes the latest stable
Zed release with the commits in [patches.json](patches.json) in order on a
GitHub-hosted runner. The first patch carries the shared session integration and
Windows packaging. Later patches may depend on earlier ones. Only the change
against each commit's single parent is applied. The fork owns `.github/workflows`
and `.github/gorynych` independently of the series.

## Updating the series

1. Prepare a single commit on a branch in the fork. For a new feature, start at
   the current composed source. For a replacement, base the patch on the state
   immediately before the old patch, without including the old change twice.
   Publish the branch (normally `patch/<name>`) and keep pinned commits reachable.
2. Change the ordered full commit IDs in `patches.json` on `gorynych`. Keep source
   changes on patch branches. Direct source changes on the default branch fail
   the lock check to prevent silently overwriting them.
3. In a clone with the upstream release tag and patch commits available, run
   `python .github/gorynych/compose.py v1.33.0` with the desired stable tag.
   This reads the working manifest and prints a candidate commit without moving
   branches or touching the checkout. Use a separate worktree to inspect it.
4. Push the manifest change. The workflow runs on push, manual dispatch and a
   four-hour schedule. It fast-forwards the default branch to the composed
   source and [lock.json](lock.json) when needed. The same run builds that
   commit, including when the Actions token does not trigger a push workflow.

Conflicts, empty patches, moved release tags and downgrades stop composition.
Inspect the named patch, port it or remove a change confirmed upstream, and
update the manifest. The lock is generated. The source hash excludes the two
fork control directories. Revision numbers reset on a new stable release and
advance on a changed series for the same release. The app keeps the upstream
version and Dev channel. Nightly retains the existing per-run installer IDs.

The Windows runner builds only after composition. A failed build can leave
the default branch ahead of the published Nightly. Manual dispatch rebuilds
even if the tag is current. The schedule skips an already published commit.
