#!/usr/bin/env bash
# Fork-rebase drift check (FORK.md): cherry-pick notimux's single fork
# commit onto the latest upstream go-sdk release tag and run the fork's
# tests. Failures here are the weekly drift signal — a notification, not
# an incident.

set -euo pipefail

FORK_REPO="${FORK_REPO:-https://github.com/typographtech/go-sdk}"
FORK_BRANCH="${FORK_BRANCH:-notimux/v1.9.0-notify}"
UPSTREAM_REPO="${UPSTREAM_REPO:-https://github.com/modelcontextprotocol/go-sdk}"

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

echo "==> cloning fork"
git clone --quiet --branch "$FORK_BRANCH" "$FORK_REPO" "$work/fork"
cd "$work/fork"

echo "==> fetching upstream tags"
git remote add upstream "$UPSTREAM_REPO"
git fetch --quiet upstream 'refs/tags/v*:refs/tags/v*' --no-tags

# Our delta: the single commit on the fork branch, excluding the base
# release commit it was branched from.
base="$(git rev-list --max-parents=0 HEAD 2>/dev/null || true)"
fork_commit="$(git log --format=%H --no-merges -1 HEAD)"
echo "==> fork commit: $fork_commit"

latest="$(git tag -l 'v[0-9]*' | grep -v -- '-' | sort -V | tail -1)"
echo "==> latest upstream release: $latest"

echo "==> cherry-picking onto $latest"
git checkout --quiet -B rebase-check "tags/$latest"
if ! git cherry-pick --quiet "$fork_commit"; then
	echo "REBASE CONFLICT: the fork commit does not apply cleanly onto $latest"
	echo "Manual rebase needed — see FORK.md."
	git cherry-pick --abort 2>/dev/null || true
	exit 1
fi

echo "==> building and testing the fork on $latest"
go build ./... 
go test ./mcp/ -count=1 -run 'TestNotifyCustomNotifications|TestRequestID|TestCustomMethods'

echo "OK: fork applies cleanly onto $latest and its tests pass."
echo "Next step when convenient: rebase $FORK_BRANCH onto $latest, retag, bump notimux's replace directive."
