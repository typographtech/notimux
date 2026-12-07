#!/usr/bin/env bash
# Fork-rebase drift check (FORK.md): cherry-pick the fork's full delta
# onto the latest upstream go-sdk release tag and run the fork's tests.
# Failures here are the weekly drift signal — a notification, not an
# incident.
#
# The delta is the append-only commit range on the fork branch (no
# force-pushes, ever — FORK.md), so the whole range is picked, not just
# the tip: a script that cherry-picked only the last commit would let
# the primitive rot beneath a green check.

set -euo pipefail

FORK_REPO="${FORK_REPO:-https://github.com/typographtech/go-sdk}"
FORK_BRANCH="${FORK_BRANCH:-notimux/v1.9.0-notify}"
UPSTREAM_REPO="${UPSTREAM_REPO:-https://github.com/modelcontextprotocol/go-sdk}"
# The upstream release tag the fork branch is based on. Bump this when
# the fork is rebased onto a newer release and retagged.
FORK_BASE_TAG="${FORK_BASE_TAG:-v1.9.0}"

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

echo "==> cloning fork"
git clone --quiet --branch "$FORK_BRANCH" "$FORK_REPO" "$work/fork"
cd "$work/fork"

echo "==> fetching upstream tags"
git remote add upstream "$UPSTREAM_REPO"
git fetch --quiet upstream 'refs/tags/v*:refs/tags/v*' --no-tags

if ! git rev-parse --quiet --verify "refs/tags/$FORK_BASE_TAG" >/dev/null; then
	echo "FORK_BASE_TAG $FORK_BASE_TAG not found; update it in scripts/fork-rebase-check.sh after the next fork rebase."
	exit 1
fi

delta="$(git rev-list --reverse "refs/tags/$FORK_BASE_TAG..HEAD")"
count="$(echo "$delta" | wc -l)"
echo "==> fork delta: $count commit(s) over $FORK_BASE_TAG"
if [ "$count" -eq 0 ]; then
	echo "No delta found — FORK_BASE_TAG is wrong or the branch was rebased onto it already."
	exit 1
fi

latest="$(git tag -l 'v[0-9]*' | grep -v -- '-' | sort -V | tail -1)"
echo "==> latest upstream release: $latest"

echo "==> cherry-picking the delta onto $latest"
git checkout --quiet -B rebase-check "tags/$latest"

# A commit identity for the cherry-picks: CI runners have none by
# default ("fatal: empty ident name"), and local machines do — the
# exact divergence that broke the first CI runs. Env vars, not
# git config, so nothing is written into the throwaway clone.
export GIT_AUTHOR_NAME="notimux fork-rebase-check"
export GIT_AUTHOR_EMAIL="ci@notimux.invalid"
export GIT_COMMITTER_NAME="notimux fork-rebase-check"
export GIT_COMMITTER_EMAIL="ci@notimux.invalid"

# Fail fast on the first bad pick: an if-wrapped loop would suppress
# set -e inside its condition and stumble into the next cherry-pick
# with a dirty tree, masking the real error.
pick_failed=0
while read -r c; do
	if ! git cherry-pick --quiet "$c"; then
		pick_failed=1
		break
	fi
done <<<"$delta"

if [ "$pick_failed" -ne 0 ]; then
	echo "REBASE CONFLICT: the fork delta does not apply cleanly onto $latest"
	echo "Manual rebase needed — see FORK.md."
	git cherry-pick --abort 2>/dev/null || true
	exit 1
fi

echo "==> building and testing the fork on $latest"
go build ./...
go test ./mcp/ -count=1 -run 'TestNotifyCustomNotifications|TestRequestID|TestCustomMethods'

echo "OK: fork delta ($count commits) applies cleanly onto $latest and its tests pass."
echo "Next step when convenient: rebase $FORK_BRANCH onto $latest, retag, bump notimux's replace directive."
