#!/bin/bash
# run.sh: on an ARM machine, about two minutes, one thread. Finding the slots of a chunk of 2048 rows in one table that is kept at one fill level, every candidate beside main's two loops.
# A line: log2 of the slots, percent of known keys, length of runs of equal keys, candidate, then "percent full:nanoseconds per row". Five rounds; the reader takes the median (six/hang/few/look/grid/read.py).
# main; now = 2d6b9031e9; neon = 3ad2228f21; store = neon, noting without a jump, every row stores; later = neon, noting without a jump, new keys are stored by a second loop;
# own = neon, the own slot first at every fill level; own-whole = the same with the comparison of 2d6b9031e9; own45 = the own slot first up to 45%; slots = one slot after the other, no vectors; +later = with the second loop
cd "$(dirname "$0")"; uname -m; grep -m1 "CPU part" /proc/cpuinfo
for round in 1 2 3 4 5; do for run in 1 10; do for bits in 14 17 19; do for known in 0 25 50 75 90 100; do taskset -c 3 ./grid $bits $known $run 48; done; done; done; done
