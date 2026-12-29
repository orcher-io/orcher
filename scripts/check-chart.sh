#!/usr/bin/env bash
# Lint the Helm chart, render it with each set of values in charts/orcher/ci,
# and check that values that cannot work are refused with a message.
set -euo pipefail
cd "$(dirname "$0")/../charts/orcher"
helm=${HELM:-helm}

# The chart installs the engine it is released with: the release PR moves
# appVersion with the workspace version (release-please-config.json).
engine=$(sed -n 's/^version = "\(.*\)"$/\1/p' ../../Cargo.toml | head -1)
# Quoted or not, with or without a comment after it.
app=$(sed -n 's/^appVersion:[[:space:]]*"\{0,1\}\([^"[:space:]#]*\)"\{0,1\}.*$/\1/p' Chart.yaml)
if [[ "$app" != "$engine" ]]; then
  echo "Chart.yaml appVersion is $app, but the engine is $engine" >&2
  exit 1
fi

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
refused "additional properties 'enable' not allowed" --set tls.enable=true
refused "additional properties 'mod' not allowed" --set auth.mod=mtls
refused "additional properties 'caller' not allowed" --set networkPolicy.caller=x
refused "additional properties 'replicas' not allowed" --set replicas=4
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

# ORCHER_INSECURE goes only with auth.mode none.
if "$helm" template orcher . -f ci/default-values.yaml --set auth.insecure=true | grep -q ORCHER_INSECURE; then
  echo "auth.insecure set ORCHER_INSECURE with api-key authentication" >&2
  exit 1
fi
echo "auth.insecure sets nothing unless auth.mode is none"
echo "chart checks passed"
