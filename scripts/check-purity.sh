#!/bin/sh
# Content purity scan (the vocabulary gate). Single source of truth:
# called by CI and by the pre-push hook. This script is gate tooling and
# is itself exempt from the scan (see ALLOW below).
set -e
cd $(git rev-parse --show-toplevel)
ALLOW='^(\.github/workflows/(ci|gitleaks)\.yml|\.gitignore|\.agents/skills/.*|scripts/(bootstrap|check-purity)\.sh|scripts/hooks/pre-push|pdp-server/|watchdog/|Cargo\.(toml|lock))$'
PAT='R-NX[0-9]+|recon-(image|docs)|watchdog|planner|judge|writer-(core|authz|sync|test|docs|perf|sec|clean)|copybara seat|wave-?[0-9]|tam-quyen|ledger (msg|room|item|seat|council)|opencode|reverse-engineering|/root/lab'
hits=0
for f in $(git ls-files | grep -Ev '\.(png|jpg|json\.gz)$'); do
  if echo "$f" | grep -qE "$ALLOW"; then continue; fi
  m=$(grep -HnEi "$PAT" "$f" | head -5 | sed "s|^$f:||; s|^|$f:|")
  if [ -n "$m" ]; then echo "$m"; hits=1; fi
done
if [ "$hits" -eq 1 ]; then
  echo 'INTERNAL PROCESS VOCABULARY FOUND IN TRACKED FILES - rewrite to production-neutral wording'
  exit 1
fi
echo 'purity scan clean'
