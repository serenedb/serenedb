# Branching, commits, PRs

## serenedb PRs

- Branch from `main` as `<author>/<topic>`, one focused change per PR.
- PRs are squash-merged: the title becomes the commit subject and the description its body, so branch commits can say anything.
- **Title:** a conventional prefix (`feat`, `fix`, `perf`, `refactor`, `chore`, `docs`, `test`, `ci`, `build`, `style`, `misc`; ask if none fits) and the exact thing changed (`fix: jobs and text search dictionaries in nested schemas`), not `fix: bugs`.
- **Description:** why, not what. The problem and who hits it (for a fix, the failing behaviour and the root cause); the approach, and the alternative it beat when that isn't obvious; the tests; for `perf:`, end-to-end numbers against main with the build and the machine load; the `docs/` page changed; the companion fork PRs. One line per paragraph, no hard wraps.
- **Links:** our own repositories link as `owner/repo#N`, and a PR and its fork PRs link each other. Another project's issues and PRs are plain text (`duckdb/duckdb PR 123`) or a `redirect.github.com` link: GitHub notifies the target of every `owner/repo#N` and `github.com` link. Code is linked by commit SHA, never by branch.
- `pre-commit` runs on every push; `serenedb | build & test` runs when **Trigger Jobs** is ticked in the PR's "CI Triggers" comment ([ci.md](ci.md)). Claude ticks **Dev only** with **Trigger Jobs** on its own PR, without asking, whenever a change needs more than the tests that cover it (other suites, the whole build, a broad sweep): CI runs them instead of the shared dev machine. The full run (**Trigger Jobs** without **Dev only**) and the other boxes only when the user asks, after the change passes.
- serenedb PRs are merged by a maintainer, after an approval and a green `build & test`, or by the landing queue: an approved PR with a green pre-commit and a green **Dev only** run on its last commit gets the label `land`, and the queue does the full run and the merge ([ci.md](ci.md), "The landing queue"). A PR that comes back with `land-failed` has a comment that says why; solve it and set `land` again. PRs that change a workflow or a fork stay out of it.

## Forks

Every submodule under `third_party/` is our fork, except the upstream ones `scripts/check_submodule_pointers.py` excludes (`cmocka`, `postgres`, `yaclib`); the in-tree directories there are ordinary serenedb code.

- A fork change is a PR into the fork's current version branch (`vYYYY.MM.DD`, the one main's gitlink is on), and the serenedb PR points the gitlink at that PR's head: CI builds both together. Both PRs may come from the author's own forks of the two repositories, as an outside contributor's do; `.gitmodules` keeps our fork's URL. Until the fork PR lands, the PR has a pending `pre-commit` status, which blocks the merge; `scripts/check_submodule_pointers.py` runs the same check locally (exit 3: pending).
- An upstream update rebases our commits onto the new upstream head, never a merge, dropping the ones upstream now covers (a commit that leaves files out is made again, and `llvm-project` imports instead: [third_party/README.md](../../third_party/README.md), "Updating"), and pushes them to `vYYYY.MM.DD-wip`, dated after the current version branch: it cannot fast-forward that branch, so it has no fork PR. The serenedb PR points the gitlink at the `-wip` head, its `pre-commit` status stays pending, and `scripts/land.sh` turns the branch into `vYYYY.MM.DD`, the fork's new default branch, when the PR lands.
- Headers a dependency's configure generates are regenerated on every update by running that configure, never ported by hand: `third_party/jemalloc-cmake/README.md`.
- Fork PRs land by fast-forward, so their commits, with the hashes CI built, are the fork history reviewers keep: one concern per commit, complete across every path it spans, a conventional subject with a scope (`fix(planner): ...`), every message final.
- A fix to lines one of our fork commits introduced is a `fixup! <that commit's subject>` commit, found by blaming those lines, so the next update folds it into its commit.
- Land only when the user says to, with `scripts/land.sh <serenedb PR>`: a dry run prints the plan, `--yes` fast-forwards each version branch to its fork PR's head, creates each `vYYYY.MM.DD` at its `-wip` branch's head, turns the PR's `pre-commit` status green, squash-merges the PR and deletes the `-wip` branches. It stops when a fork PR no longer fast-forwards its version branch: rebase the fork PR onto it and usually the serenedb PR onto main, point the gitlink at the new head and run CI again: a green run proves only the tree it built.

## Pushing

- Push a branch by name (`git push origin <branch>`), from a local branch tracking `origin/<branch>`.
- Never push `main` or a version branch, except a merge the user asked for, and never rewrite one unless the user orders it.
- Force-push a feature branch only on purpose, knowing why its history changes, with `--force-with-lease=<branch>:<the head you started from>`: a push someone made meanwhile then fails yours instead of disappearing.
