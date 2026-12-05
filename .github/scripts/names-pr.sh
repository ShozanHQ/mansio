#!/usr/bin/env bash
# The hygiene check of a pull request: names.sh on its title, its body, the
# message of each of its commits and the tree of each. Run from the root of
# the checkout as
#
#   names-pr.sh event <out>    takes the pull request from the event of a
#                              pull_request run ($GITHUB_EVENT_PATH)
#   names-pr.sh lookup <out>   takes the one open pull request whose head is
#                              the branch $GITHUB_REF_NAME, with gh, for a
#                              workflow_dispatch run; it fails when there is
#                              none or more than one
#   names-pr.sh check <file>   runs the check on what either of them wrote
#
# The file holds {title, body, base, head}: the commits checked are those in
# base..head. The title and the body are text of anyone who can open a pull
# request; they go through files and the environment, never into a command.
set -euo pipefail

names=$PWD/.github/scripts/names.sh
mode=${1:-}
file=${2:?usage: names-pr.sh event|lookup|check <file>}

case "$mode" in
  event)
    jq '.pull_request | {title, body: (.body // ""), base: .base.sha, head: .head.sha}' \
      "${GITHUB_EVENT_PATH:?}" >"$file"
    ;;
  lookup)
    branch=${GITHUB_REF_NAME:?}
    # A fork's branch can carry the same name; only this repository's counts.
    prs=$(gh pr list --head "$branch" --state open \
      --json number,title,body,baseRefName,isCrossRepository \
      --jq '[.[] | select(.isCrossRepository | not)]')
    n=$(jq length <<<"$prs")
    if [ "$n" -ne 1 ]; then
      echo "::error::expected one open pull request with the head branch $branch, found $n"
      exit 1
    fi
    base_ref=$(jq -r '.[0].baseRefName' <<<"$prs")
    base=$(git rev-parse --verify "refs/remotes/origin/$base_ref^{commit}")
    head=$(git rev-parse --verify "HEAD^{commit}")
    jq --arg base "$base" --arg head "$head" \
      '.[0] | {title, body: (.body // ""), base: $base, head: $head}' <<<"$prs" >"$file"
    echo "pull request #$(jq -r '.[0].number' <<<"$prs"), commits $base..$head"
    ;;
  check)
    failed=0
    jq -r '.title' "$file" | bash "$names" text "the pull request title" || failed=1
    jq -r '.body' "$file" | bash "$names" text "the pull request body" || failed=1
    base=$(jq -r '.base' "$file")
    head=$(jq -r '.head' "$file")
    commits=$(git rev-list "$base..$head")
    for commit in $commits; do
      git log -1 --format=%B "$commit" | bash "$names" text "commit $commit" || failed=1
      # The tree of each commit, since merges keep every commit in main.
      bash "$names" tree "$commit" || failed=1
    done
    exit "$failed"
    ;;
  *)
    echo "usage: names-pr.sh event|lookup|check <file>" >&2
    exit 2
    ;;
esac
