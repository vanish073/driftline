#!/usr/bin/env bash
# The cumulative simulator seed count (DESIGN §17, D85): every campaign shard's summary, from GitHub Actions artifacts
# and from the committed local campaigns, added up by scripts/seed-count.py.
#
#   scripts/seed-count.sh [out-dir]       default docs/results; writes seed-count.json and seed-count.md
#
# Needs `gh` logged in. Lists the runs of ci.yml and nightly.yml, downloads each run's `sim-summary-*` artifacts
# (runs before Shift 10 have none, and artifacts expire after 90 days: the committed seed-count.json keeps the record),
# and fails if two summaries cover the same seeds.
set -euo pipefail
cd "$(dirname "$0")/.."
OUTDIR=${1:-docs/results}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/artifacts" "$OUTDIR/sim-summaries"
for wf in ci.yml nightly.yml; do
    gh run list --workflow "$wf" --limit 1000 \
        --json databaseId,workflowName,createdAt,headSha,headBranch,event,conclusion > "$work/runs-$wf.json"
done
python3 -I -c '
import json, sys
print(json.dumps(json.load(open(sys.argv[1])) + json.load(open(sys.argv[2]))))
' "$work/runs-ci.yml.json" "$work/runs-nightly.yml.json" > "$work/runs.json"
# A run with no summary artifact (before Shift 10, or expired) is skipped; a run that has some must yield all of them,
# so a failed download (GitHub's API is sometimes refused or cut off) is tried again and then fails the count, rather
# than silently leaving the run out.
for id in $(python3 -I -c 'import json, sys; [print(r["databaseId"]) for r in json.load(open(sys.argv[1]))]' \
        "$work/runs.json"); do
    want=$(gh api "repos/{owner}/{repo}/actions/runs/$id/artifacts?per_page=100" \
        --jq '[.artifacts[] | select((.name | startswith("sim-summary-")) and (.expired | not))] | length')
    [ "$want" -eq 0 ] && continue
    for attempt in 1 2 3 4; do
        rm -rf "$work/artifacts/$id"
        gh run download "$id" --pattern 'sim-summary-*' --dir "$work/artifacts/$id" > /dev/null 2>&1 || true
        # one summary.json per artifact (a lone artifact lands straight in the run's directory)
        got=$(find "$work/artifacts/$id" -name summary.json 2> /dev/null | wc -l)
        [ "$got" -eq "$want" ] && break
        [ "$attempt" -eq 4 ] && { echo "seed-count: run $id: $got of $want summaries downloaded" >&2; exit 1; }
        sleep $((attempt * 15))
    done
done
python3 scripts/seed-count.py "$work/runs.json" "$work/artifacts" "$OUTDIR/sim-summaries" \
    "$OUTDIR/seed-count.json" "$OUTDIR/seed-count.md"
