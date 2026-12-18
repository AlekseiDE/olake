#!/bin/bash
set -euo pipefail

known=$(make -s print.drivers)

# A PR and its merge queue entry select alike, from the files changed between BASE_SHA and HEAD_SHA.
if [ -z "$BASE_SHA" ] || [ "${BASE_REF#refs/heads/}" = master ]; then
  selected="$known"
else
  # Only files Tests' paths filter matches count, since merge_group runs ignore that filter.
  # A README beside driver code then selects just that driver, and a docs-only change selects none.
  filter=$(yq 'explode(.) | .on.pull_request.paths[] | ":(glob)" + .' .github/workflows/tests.yml)
  pathspecs=()
  while read -r spec; do pathspecs+=("$spec"); done <<<"$filter"
  selected=""
  changed=$(git diff --name-only --no-renames "$BASE_SHA...$HEAD_SHA" -- "${pathspecs[@]}")
  for file in $changed; do
    case "$file" in
      drivers/*/*|tests/*/*) d=${file#*/}; d=${d%%/*} ;;
      *) d="" ;;
    esac
    case " $known " in *" $d "*) selected="$selected $d"; continue ;; esac
    selected="$known"
    break
  done
fi

drivers=$(printf '%s\n' $selected | sort -u | jq -Rc '[., inputs] | map(select(. != ""))')
echo "drivers=$drivers" >> "$GITHUB_OUTPUT"
echo "Affected drivers: $drivers"
