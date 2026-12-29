#!/usr/bin/env bash
# Lint the Helm chart, render it with each set of values in charts/orcher/ci,
# and check that values that cannot work are refused with a message.
set -euo pipefail
cd "$(dirname "$0")/../charts/orcher"
helm=${HELM:-helm}

for values in ci/*-values.yaml; do
  echo "== $values"
  "$helm" lint --strict . -f "$values"
  "$helm" template orcher . -f "$values" > /dev/null
done

refused() {
  local expect=$1
  shift
  local out
  if out=$("$helm" template orcher . -f ci/default-values.yaml "$@" 2>&1); then
    echo "not refused: $*" >&2
    exit 1
  fi
  if ! grep -q -- "$expect" <<<"$out"; then
    echo "refused without naming '$expect': $*" >&2
    echo "$out" >&2
    exit 1
  fi
  echo "refused as expected: $*"
}

refused "database.existingSecret is required" --set database.existingSecret=
refused "connections to PostgreSQL at peak" --set autoscaling.maxReplicas=7
refused "connections to PostgreSQL at peak" --set database.shardCount=1
refused "engine.drainSecs" --set engine.drainSecs=30
refused "auth.insecure" --set auth.mode=none
refused "needs tls.enabled" --set auth.mode=mtls
refused "tls.existingSecret" --set tls.enabled=true
refused "podDisruptionBudget.minAvailable" --set podDisruptionBudget.minAvailable=3
refused "format" --set engine.log.format=text
# Without hooks, a change to the Job's settings must give it a new name: its
# pod template can't be changed in place.
job_name() {
  "$helm" template orcher . -f ci/default-values.yaml --set migrations.useHelmHooks=false "$@" |
    grep -A12 '^kind: Job' | sed -n 's/^  name: //p' | head -1
}
if [ "$(job_name)" = "$(job_name --set migrations.resources.limits.cpu=1)" ]; then
  echo "the migration Job kept its name when its settings changed" >&2
  exit 1
fi
echo "the migration Job is renamed when its settings change"
echo "chart checks passed"
