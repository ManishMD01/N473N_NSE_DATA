#!/usr/bin/env bash
# Commit (and optionally watch) generated pipeline data to GitHub.
# Usage:
#   ./scripts/commit_data.sh [BRANCH]                # one-shot commit+push
#   ./scripts/commit_data.sh --watch [BRANCH] [SEC]  # loop every SEC seconds (default 60)
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
REPO_ROOT="$(cd "$PROJECT_DIR/.." && pwd)"

WATCH=0
if [ "${1:-}" = "--watch" ] || [ "${1:-}" = "watch" ]; then
    WATCH=1; shift
fi
BRANCH="${1:-$(cd "$REPO_ROOT" && git rev-parse --abbrev-ref HEAD)}"
INTERVAL="${2:-60}"

if [ "$WATCH" = "1" ] && ! [[ "$INTERVAL" =~ ^[1-9][0-9]*$ ]]; then
    echo "ERROR: watch interval must be a positive number of seconds" >&2
    exit 2
fi

cd "$REPO_ROOT"

commit_once() {
    if [ -z "$(git config user.email || true)" ]; then git config user.email "pipeline@nse.local"; fi
    if [ -z "$(git config user.name || true)" ]; then git config user.name "NSE Pipeline"; fi

    git add -f -A -- nse_realtime_pipeline/data 2>/dev/null || true

    if git diff --cached --quiet; then
        echo "No data changes to commit."
    else
        TIMESTAMP="$(date -u +'%Y-%m-%dT%H:%M:%SZ')"
        git commit -m "Auto-backup generated data ($TIMESTAMP)" >/dev/null
    fi

    for i in 1 2 3; do
        if git push origin "$BRANCH"; then
            echo "Generated data sync complete for origin/$BRANCH"
            return 0
        fi
        if [ "$i" -lt 3 ]; then
            echo "Push attempt $i failed; pulling and retrying..."
            git pull --rebase origin "$BRANCH" || true
        fi
    done
    echo "ERROR: failed to push data after retries" >&2
    return 1
}

if [ "$WATCH" = "1" ]; then
    echo "Auto-commit watcher started (interval=${INTERVAL}s). Ctrl+C to stop."
    while true; do
        commit_once || true
        sleep "$INTERVAL"
    done
else
    commit_once
fi
