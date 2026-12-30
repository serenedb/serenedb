#!/bin/bash
# run.sh <rounds> <tries> <query>... -- <side>...: into how many parts a late read should divide its columns: parts.py, on the data that the benchmark has loaded
here=$(cd "$(dirname "$0")" && pwd)
./stop
python3 -u "$here/parts.py" "$PWD/db" "$1" "$2" 2>&1 | tee "$PROBE_OUT/parts.txt"
