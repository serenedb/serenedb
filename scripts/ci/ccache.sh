#!/bin/bash

CCACHE_PORT=8641
CCACHE_CONF=/usr/local/etc/ccache.conf
CCACHE_CACHE=/mnt/data/.ccache
CI_SLICE=/etc/systemd/system/ci.slice

on_aws() {
	[[ "$(cat "${CCACHE_HOST_VENDOR:-/sys/class/dmi/id/sys_vendor}" 2>/dev/null)" == "Amazon EC2" ]]
}

ccache_s3() {
	if [[ ! "$1" =~ ^s3://([a-z0-9.-]+)(/[^?]+)?\?region=([a-z0-9-]+)$ ]]; then
		echo "expecting s3://<bucket>[/<prefix>]?region=<region>" >&2
		return 1
	fi
	local host="${BASH_REMATCH[1]}.s3.${BASH_REMATCH[3]}.amazonaws.com" region="${BASH_REMATCH[3]}"
	local prefix="${BASH_REMATCH[2]%/}"
	CCACHE_S3_REMOTE="http://127.0.0.1:$CCACHE_PORT$prefix/ccache @operation-timeout=60000"
	CCACHE_S3_SERVER=(
		public.ecr.aws/aws-observability/aws-sigv4-proxy:1.14@sha256:50649d3d72940dddc8d71c48563355bb31605a7df0b8c16ed15cc572258478b6
		--port "127.0.0.1:$CCACHE_PORT" --name s3 --region "$region" --host "$host"
		--transport.max-idle-conns-per-host 64
	)
}

ccache_container() {
	local conf="${CCACHE_HOST_CONF:-$CCACHE_CONF}" dir="${CCACHE_HOST_DIR:-$CCACHE_CACHE}" remotes=()
	mkdir -p "$dir"
	CCACHE_ARGS=(-v "$dir:$CCACHE_CACHE" -e "CCACHE_DIR=$CCACHE_CACHE")
	if [[ -f "$conf" ]]; then
		CCACHE_ARGS+=(-v "$conf:$CCACHE_CONF:ro")
		mapfile -t remotes < <(sed -n 's/^remote_storage = \(..*\)/\1/p' "$conf")
	else
		CCACHE_ARGS+=(-e CCACHE_MAXSIZE=100GB)
	fi
	if [[ -n "${CCACHE_S3_REMOTE:-}" ]]; then
		remotes+=("$CCACHE_S3_REMOTE")
	fi
	CCACHE_ARGS+=(-e "CCACHE_REMOTE_STORAGE=${remotes[*]}")
}

ci_slice() {
	SLICE_ARGS=()
	if [[ -f "${CI_HOST_SLICE:-$CI_SLICE}" ]]; then
		SLICE_ARGS=(--cgroup-parent "${CI_SLICE##*/}")
	fi
}
