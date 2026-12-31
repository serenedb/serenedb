#!/bin/bash
# run.sh: on an ARM machine, about two minutes, one thread. Like armbench2, with the candidates that are left and with runs of 1, 3 and 10 equal keys.
# main; own = own slot first, then the line compared with the ARM form; own-whole = the same with the comparison for all processors;
# same3 = own-whole, and a row whose own slot is taken asks first whether the row before had the same hash; same3-neon = the same with the ARM form; same = asks for the row before always;
# tree = the function as it stands in the pull request (it should be same3)
cd "$(dirname "$0")"; uname -m; grep -m1 "CPU part" /proc/cpuinfo
for round in 1 2 3 4 5; do for run in 1 3 10; do for bits in 14 17 19; do for known in 0 25 50 75 90 100; do taskset -c 3 ./grid $bits $known $run 48; done; done; done; done
