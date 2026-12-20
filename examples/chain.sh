#!/usr/bin/env bash
# Keep both invocation IDs so the chain can be inspected on either node.
set -euo pipefail
first=$(target/was -node "$1" invoke inc "$3")
second=$(target/was -node "$2" invoke square "$(jq -er .output <<< "$first")")
jq -n --argjson first "$first" --argjson second "$second" '[$first, $second]'
