#!/usr/bin/env bash
set -euo pipefail

pr_run_wait_seconds="${CI_TEST_GATE_PR_RUN_WAIT_SECONDS:-60}"
pr_run_poll_seconds="${CI_TEST_GATE_PR_RUN_POLL_SECONDS:-3}"
if ! [[ "$pr_run_wait_seconds" =~ ^[0-9]+$ && "$pr_run_poll_seconds" =~ ^[0-9]+$ ]]; then
  pr_run_wait_seconds=60
  pr_run_poll_seconds=3
fi

workflow_runs() {
  gh api --method GET "repos/$GITHUB_REPOSITORY/actions/workflows/test.yml/runs" \
    -f event=pull_request -f "head_sha=$GITHUB_SHA" --paginate --slurp
}

matching_pull_request_run() {
  local runs=$1
  local pr_number=$2
  local base_sha=$3
  jq -e --arg repo "$GITHUB_REPOSITORY" --arg branch "$GITHUB_REF_NAME" --arg sha "$GITHUB_SHA" --arg base "$base_sha" --argjson pr "$pr_number" \
    'any(.[].workflow_runs[]; .event == "pull_request" and .head_sha == $sha and .head_branch == $branch and .head_repository.full_name == $repo and (.status == "queued" or .status == "in_progress" or (.status == "completed" and .conclusion == "success")) and any(.pull_requests[]; .number == $pr and .base.sha == $base))' \
    <<< "$runs" >/dev/null
}

has_pull_request_run() {
  local runs=$1
  jq -e --arg sha "$GITHUB_SHA" \
    'any(.[].workflow_runs[]; .event == "pull_request" and .head_sha == $sha)' \
    <<< "$runs" >/dev/null
}

# An open PR alone cannot replace tests: conflicted PRs may have no CI run.
run_tests=true
if [[ "$GITHUB_EVENT_NAME" == push && "$GITHUB_REF_TYPE" == branch && "$GITHUB_REF_NAME" != main ]]; then
  if pulls=$(gh api --method GET "repos/$GITHUB_REPOSITORY/pulls" \
    -f state=open -f "head=$GITHUB_REPOSITORY_OWNER:$GITHUB_REF_NAME" \
    --paginate --slurp) \
    && matching_prs=$(jq -ce --arg repo "$GITHUB_REPOSITORY" --arg branch "$GITHUB_REF_NAME" --arg sha "$GITHUB_SHA" \
      '[.[][] | select(.state == "open" and .head.repo.full_name == $repo and .head.ref == $branch and .head.sha == $sha) | .number | select(type == "number")] | select(length > 0)' \
      <<< "$pulls"); then
    pr_run_deadline=$((SECONDS + pr_run_wait_seconds))
    for pr_number in $(jq -r '.[]' <<< "$matching_prs"); do
      # Mergeability can be unknown while GitHub recalculates it. Keep tests.
      if ! detail=$(gh api --method GET "repos/$GITHUB_REPOSITORY/pulls/$pr_number") \
        || ! base_sha=$(jq -er --arg repo "$GITHUB_REPOSITORY" --arg branch "$GITHUB_REF_NAME" --arg sha "$GITHUB_SHA" \
          'select(.state == "open" and .mergeable == true and .head.repo.full_name == $repo and .head.ref == $branch and .head.sha == $sha) | .base.sha | select(type == "string" and length > 0)' <<< "$detail"); then
        continue
      fi
      if runs=$(workflow_runs); then
        if matching_pull_request_run "$runs" "$pr_number" "$base_sha"; then
          run_tests=false
          break
        fi
        # The pull_request event run can appear after this changes job starts.
        if ! has_pull_request_run "$runs"; then
          while (( SECONDS < pr_run_deadline )); do
            sleep "$pr_run_poll_seconds"
            if ! runs=$(workflow_runs); then
              break
            fi
            if matching_pull_request_run "$runs" "$pr_number" "$base_sha"; then
              run_tests=false
              break
            fi
            if has_pull_request_run "$runs"; then
              break
            fi
          done
          if [[ "$run_tests" == false ]]; then
            break
          fi
        fi
      fi
    done
  fi
fi
printf 'run_tests=%s\n' "$run_tests" >> "$GITHUB_OUTPUT"
