#!/bin/bash
# run-metal.sh <rounds> <tries> <query>... -- <side>...: where the time of counting first goes. Every query on a fresh server with an
# empty page cache, the sides in turns; the first query on all sides, the others only on the sides main and 5233-way-c. Of every try: ms, new pages, user and kernel time
# of the server, and for the measuring branch the phases (TIMELINE=1, marks in server.log). A side's name says its environment:
# -way-c / -way-m, -lines1 (entries go to their part through a line of 64 bytes), -lines2 (the same with stores past the caches), -partsN (at most N parts), -stepsN (divided in two steps, first into N), -thp (huge pages), -keep (jemalloc gives nothing back), -fit8 (freed areas up to 256 times as large serve a request). At the end, where perf can be had, a profile of each side with the kernel in it
root=${PROBE_SUDO-sudo -n}
mapfile -t sql <probe.sql
rounds=$1 tries=$2
shift 2
queries=()
while [[ $1 != -- ]]; do
	queries+=("$1")
	shift
done
shift
sides=("$@")
client=(psql -h 127.0.0.1 -p 7890 -U postgres -qAt)
echo "probe: $(($(awk '/^MemTotal/ {print $2}' /proc/meminfo) / 1024)) MB of memory, $(nproc) CPUs, kernel $(uname -r), $(lscpu | awk '/^NUMA node\(s\)/ {print $3}') NUMA nodes, huge pages $(cat /sys/kernel/mm/transparent_hugepage/enabled), perf_event_paranoid $(cat /proc/sys/kernel/perf_event_paranoid)"
start() {
	local side=$1
	unset WAY TIMELINE MALLOC_CONF LINES PARTS STEPS
	[[ ! $side =~ -way-([cm]) ]] || export WAY=${BASH_REMATCH[1]} TIMELINE=1
	[[ ! $side =~ -steps([0-9]+) ]] || export STEPS=${BASH_REMATCH[1]}
	[[ ! $side =~ -lines([12]) ]] || export LINES=${BASH_REMATCH[1]}
	[[ ! $side =~ -parts([0-9]+) ]] || export PARTS=${BASH_REMATCH[1]}
	[[ $side != *-thp* ]] || export MALLOC_CONF=thp:always
	[[ $side != *-keep* ]] || export MALLOC_CONF=dirty_decay_ms:-1,muzzy_decay_ms:-1
	[[ $side != *-fit8* ]] || export MALLOC_CONF=lg_extent_max_active_fit:8
	./stop
	while ./check >/dev/null 2>&1; do sleep 0.5; done
	sync
	[[ -z $root ]] || echo 3 | $root tee /proc/sys/vm/drop_caches >/dev/null
	cat "$PROBE_SIDES/$side/serened" >/dev/null
	PROBE_SERVER="$PROBE_SIDES/$side/serened" ./start
	for _ in $(seq 60); do
		./check >/dev/null 2>&1 && break
		sleep 1
	done
}
ask() { printf '%s\n' '\timing on' "$1" | "${client[@]}" 2>&1 | sed -n 's/^Time: \([0-9.]*\) ms.*/\1/p' | tail -n 1; }
used() { awk '{sub(/^.*\) /, ""); print $8, $12 * 10, $13 * 10}' "/proc/$(cat server.pid)/stat"; }
phases() {
	awk '/^at / {t = $2; $1 = $2 = ""; if ($3 ~ /^[0-9]+$/) $3 = ""; sub(/^ +/, "")
		if ($0 == "trial starts") {out(); n++; passes = 0; split("", a); split("", z); s = t}
		if ($0 == "pass is over") passes++
		if (!($0 in a)) a[$0] = t - s; z[$0] = t - s}
		function out() {if (n && ("freed" in a)) printf "run %d: looked %.1f, chosen %.1f, read 1 %.1f-%.1f to %.1f, divided once %.1f, divided %.1f (%d passes), winners %.1f, read 2 %.1f to %.1f, freed %.1f; ", n, a["looked"] / 1e3, a["chosen"] / 1e3,
			a["thread starts the first read"] / 1e3, z["thread starts the first read"] / 1e3, a["first read is over"] / 1e3, a["divided once"] / 1e3, a["divided"] / 1e3, passes, a["winners are known"] / 1e3, a["thread starts the second read"] / 1e3, a["second read is over"] / 1e3, a["freed"] / 1e3}' server.log
}
for round in $(seq "$rounds"); do
	for q in "${queries[@]}"; do
		for i in "${!sides[@]}"; do
			((round % 2)) || i=$((${#sides[@]} - 1 - i))
			side=${sides[$(((i + (round - 1) / 2) % ${#sides[@]}))]}
			[[ $q == "${queries[0]}" || $side == main || $side == 5233-way-c ]] || continue
			start "$side"
			times=() more=
			for _ in $(seq "$tries"); do
				read -r f0 u0 k0 < <(used)
				times+=("$(ask "${sql[q]}")")
				read -r f1 u1 k1 < <(used)
				more+=" $(((f1 - f0) / 1000))K/$((u1 - u0))/$((k1 - k0))"
			done
			ask "${sql[q]}" >/dev/null
			echo "$round $q $side ${times[*]}" >>"$PROBE_OUT/tries.txt"
			echo "$round $q $side | new pages/user ms/kernel ms:$more" >>"$PROBE_OUT/per-try.txt"
			echo "$round $q $side | $(phases)" >>"$PROBE_OUT/phases.txt"
			echo "probe: round $round Q$q $side: ${times[*]} ms |$more"
			((round > 1)) || echo "probe: $(phases)"
		done
	done
done
if [[ -n $root ]]; then
	command -v perf >/dev/null || { $root apt-get update -qq && $root apt-get install -y -qq "linux-tools-$(uname -r)" || $root apt-get install -y -qq linux-tools-common linux-tools-aws linux-perf; } >perf-install.txt 2>&1
	$root sysctl -q kernel.perf_event_paranoid=-1 kernel.kptr_restrict=0
fi
perf=$(command -v perf || ls /usr/lib/linux-tools/*/perf 2>/dev/null | head -n 1)
if [[ -n $perf ]] && $perf record -o /dev/null -- true >/dev/null 2>&1; then
	for q in "${queries[0]}"; do
		for side in "${sides[@]}"; do
			[[ $side == *-keep* || $side == *-fit8* || $side == *-thp* || $side == *-parts* ]] && continue
			start "$side"
			for _ in 1 2 3 4; do ask "${sql[q]}" >/dev/null; done
			$perf record -q -F 499 -g -p "$(cat server.pid)" -o perf.data >/dev/null 2>&1 &
			sleep 1
			for _ in $(seq 8); do ask "${sql[q]}" >/dev/null; done
			$root pkill -INT -x perf || pkill -INT -x perf
			wait
			{
				echo "=== Q$q $side: share of the samples by function"
				$perf report -i perf.data --stdio --no-children -g none --percent-limit 0.4 -F overhead,sym 2>/dev/null | grep -v '^#' | grep -v '^$' | cut -c1-150 | head -45
				echo "--- callers of the kernel's first ones"
				$perf report -i perf.data --stdio --no-children -g caller,0.5,callee --percent-limit 3 -F overhead,sym 2>/dev/null | grep -v '^#' | grep -v '^$' | cut -c1-130 | head -90
			} >>"$PROBE_OUT/profile.txt"
			echo "probe: profile of Q$q $side taken"
		done
	done
else
	echo "probe: no perf here: $(tail -n 2 perf-install.txt 2>/dev/null | tr '\n' ' ')"
fi
./stop
