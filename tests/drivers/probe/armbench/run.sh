#!/bin/bash
# run.sh: on an ARM machine, about a minute, one thread. The lookups of one table alone, nanoseconds per row, main's loops -> the new one, by how full the table is.
# lookups-now is 2d6b9031e9, lookups-neon is 3ad2228f21 (few/slots-neon). First number of a line: slots of the table (2^14 = 128 KB, 2^17 = 1 MB, 2^19 = 4 MB)
cd "$(dirname "$0")"; uname -m; grep -m1 "CPU part" /proc/cpuinfo
for round in 1 2; do for bits in 14 17 19; do for known in 0 50 90; do for v in now neon; do echo "$(printf '%-5s' $v) $(taskset -c 3 ./lookups-$v $bits $known)"; done; done; done; done
