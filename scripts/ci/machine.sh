#!/bin/bash

set -uo pipefail

mode="${1:-}"
shift
dir="${SDB_MACHINE_LOCKS:-/mnt/data/sdb-ci/locks}"
if ! { mkdir -p "$dir" && touch "$dir/gate" "$dir/machine"; } 2>/dev/null; then
	exec "$@"
fi
chmod 0666 "$dir/gate" "$dir/machine" 2>/dev/null || true
exec {gate}<>"$dir/gate" {machine}<>"$dir/machine"
case "$mode" in
shared)
	flock "$gate"
	flock -s "$machine"
	flock -u "$gate"
	;;
exclusive)
	flock "$gate"
	if ! flock -n -x "$machine"; then
		echo "waiting for the other CI jobs of this machine to finish" >&2
		flock -x "$machine"
	fi
	;;
*)
	echo "usage: $0 shared|exclusive command [args...]" >&2
	exit 2
	;;
esac
exec "$@"
