# Release record

Every release folder built since this landed holds `.release-record.json`, written by `scripts/release_record.py`
from `scripts/deploy_build_hook.sh` after the PWA build and before any migration. Git ignores it. The deploy run's
summary shows the short form.

| Field | What it says |
|---|---|
| `commit`, `tree`, `parents` | the exact source that was built |
| `build.sha256`, `build.files` | a digest over every file in `pwa_dist`; the same source, Node, npm and environment give the same digest |
| `build.tools` | the Node and npm versions |
| `untracked_pwa_files` | files under `pwa` that the commit doesn't hold but the build could have used |
| `packages.system`, `packages.py314` | what each interpreter had installed when the release was built |
| `review` | the reviewer that the merge commit claims, and whether they reviewed the head that was merged |

```bash
python3 scripts/release_record.py verify  <release folder>              # commit, build and tracked files still match?
python3 scripts/release_record.py compare <release folder> <other one>  # what differs, packages included
```

Before a rollback, `compare` the live release with the one to go back to: releases share their interpreters, so the
packages stay at the newer versions.

## Naming the reviewer

Every review comment is posted from the owner's account, so GitHub can't say who reviewed. The merge names them, as two
lines of the merge commit's message (`commit_message` in the merge call):

```
Reviewed-by: Codex
Reviewed-head: <full commit id that was reviewed>
```

They must be the message's last paragraph, as git trailers are. Without them the record says `not_recorded` and the deploy shows a warning; it doesn't stop. `other_head` means that the
review was of another commit than the one merged. This is the merger's claim, not an
authenticated review.

## When it fails

The hook checks that the folder is exactly the commit, builds the PWA, installs the Python packages, writes the record,
then migrates. A failure anywhere leaves the live release in place. The package installs are different: they change
interpreters that the running services share, so once they ran, a later failure does not undo them.

## What it does not cover

Which release a process runs (`scripts/deploy_verify_release_tree.sh`), the packages installed now, the database schema,
and releases built before the record existed.
