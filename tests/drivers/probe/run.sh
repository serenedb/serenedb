#!/bin/bash
# run.sh: only the lookups of the hash table alone, no queries
[[ -f $PROBE_OUT/armbench.txt ]] || bash "$(dirname "$0")/armbench/run.sh" >"$PROBE_OUT/armbench.txt" 2>&1
echo "1 1 main 1 1 1" >"$PROBE_OUT/tries.txt"
