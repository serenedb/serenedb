#!/bin/bash
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=scripts/ci/ccache.sh
source "$here/ci/ccache.sh"
size=""
name=serenedb-build-cache
nginx=nginx:1.30.9-alpine-slim@sha256:2192246648c6f5e77d39051cc572201eca0eb006a4bad0347eeab4768415b682

usage() {
	cat <<EOF
usage: sudo $0 --peers <address,...> [--max-size <size>] [--yes]
       sudo $0 --s3 's3://<bucket>?region=<region>' [--max-size <size>] [--yes]
       sudo $0 [--max-size <size>] [--yes]

Gives a machine one compiler cache for all its users and CI, $CCACHE_CACHE. What it lacks,
ccache asks from the caches of the --peers, our other machines, which this one lets read its
own; or, on an AWS machine, from S3, with the role of the machine. Every machine takes the same
--peers: its own address is left out. With neither, the machine keeps to its own cache, as one
on another network should. Without --max-size the cache takes what leaves 200 GB of the disk
free, between 100 and 200 GB.
Prints what it would do; --yes does it.
EOF
}

yes=false
peers=()
s3=""
while (($#)); do
	case "$1" in
	--yes) yes=true ;;
	--peers)
		IFS=, read -ra peers <<<"${2:?--peers takes a list}"
		shift
		;;
	--s3)
		s3=${2:?--s3 takes the bucket}
		shift
		;;
	--max-size)
		size=${2:?--max-size takes a size}
		shift
		;;
	-h | --help)
		usage
		exit
		;;
	*)
		usage >&2
		exit 2
		;;
	esac
	shift
done
if [[ -n "$s3" ]] && { ((${#peers[@]})) || ! ccache_s3 "$s3"; }; then
	usage >&2
	exit 2
fi
if [[ "$yes" == true && $EUID -ne 0 ]]; then
	echo "run it with sudo" >&2
	exit 1
fi

run() {
	echo "+ $*"
	if [[ "$yes" == true ]]; then
		"$@"
	fi
}

write() {
	local content
	content=$(cat)
	echo "+ write $1"
	sed 's/^/    /' <<<"$content"
	if [[ "$yes" == true ]]; then
		install -D -m 0644 /dev/stdin "$1" <<<"$content"
	fi
}

others() {
	local peer
	for peer in "${peers[@]}"; do
		if [[ -z "$(ip -o addr show to "$peer")" ]]; then
			echo "$peer"
		fi
	done
}
mapfile -t peers < <(others | awk '!seen[$0]++')

if [[ -z "$size" ]]; then
	disk=$CCACHE_CACHE
	while [[ ! -d "$disk" ]]; do
		disk=$(dirname "$disk")
	done
	free=$(df --output=avail -B1G "$disk" | tail -1)
	used=$(CCACHE_DIR=$CCACHE_CACHE ccache --print-stats 2>/dev/null | sed -n 's/^cache_size_kibibyte\t//p' || true)
	all=$((free + ${used:-0} / 1024 / 1024))
	size=$((all - 200))
	least=$((all / 2 < 100 ? all / 2 : 100))
	size=$((size < least ? least : size > 200 ? 200 : size))GiB
fi

echo "== ccache"
run "$here/ci/install_ccache.sh"
if dpkg-query -W -f '${db:Status-Abbrev}' ccache 2>/dev/null | grep -q '^ii'; then
	run env DEBIAN_FRONTEND=noninteractive apt-get purge -y -qq ccache
fi
while IFS= read -r link; do
	run rm "$link"
done < <(find /usr/local/bin -maxdepth 1 -lname '*ccache' ! -name ccache)

echo "== the cache"
run install -d -m 2777 "$CCACHE_CACHE"
run find "$CCACHE_CACHE" -type d ! -perm -0777 -exec chmod 2777 {} +
remote=()
for peer in "${peers[@]}"; do
	remote+=("http://$peer:$CCACHE_PORT read-only @operation-timeout=2000")
done
if [[ -n "$s3" ]]; then
	remote=("$CCACHE_S3_REMOTE")
fi
write "$CCACHE_CONF" <<EOF
cache_dir = $CCACHE_CACHE
max_size = $size
umask = 000
remote_storage = ${remote[*]}
EOF

echo "== what serves it"
server=()
if [[ -n "$s3" ]]; then
	server=("${CCACHE_S3_SERVER[@]}")
elif ((${#peers[@]})); then
	conf=${CCACHE_CONF%/*}/$name.conf
	write "$conf" <<EOF
worker_processes 4;
pid /tmp/nginx.pid;
events {}
http {
	access_log off;
	log_not_found off;
	sendfile on;
	aio threads;
	client_body_temp_path /tmp/body;
	proxy_temp_path /tmp/proxy;
	fastcgi_temp_path /tmp/fastcgi;
	uwsgi_temp_path /tmp/uwsgi;
	scgi_temp_path /tmp/scgi;
	server {
		listen $CCACHE_PORT;
		root /cache;
$(printf '\t\tallow %s;\n' 127.0.0.1 "${peers[@]}")
		deny all;
		location / {
			deny all;
		}
		location ~ "^/([0-9a-f])([0-9a-f])/([0-9a-f])([0-9a-f])([0-9a-f]{36})\$" {
			limit_except GET {
				deny all;
			}
			try_files /\$1/\$2/\$3\$4\$5 /\$1/\$2/\$3/\$4\$5 /\$1/\$2/\$3/\$4/\$5 =404;
		}
	}
}
EOF
	if grep -qsx 'ENABLED=yes' /etc/ufw/ufw.conf; then
		for peer in "${peers[@]}"; do
			run ufw allow proto tcp from "$peer" to any port "$CCACHE_PORT" comment "$name"
		done
	fi
	server=(-v "$CCACHE_CACHE:/cache:ro" -v "$conf:/etc/nginx/nginx.conf:ro" "$nginx")
fi
if docker container inspect "$name" >/dev/null 2>&1; then
	run docker rm -f "$name"
fi
if ((${#server[@]})); then
	run docker run -d --name "$name" --restart unless-stopped --network host --read-only --tmpfs /tmp "${server[@]}"
fi

for peer in "${peers[@]}"; do
	key=00/$(printf '0%.0s' {1..38})
	case "$(curl -s -o /dev/null --max-time 2 -w '%{http_code}' "http://$peer:$CCACHE_PORT/$key")" in
	404) echo "$peer lets this machine read its cache" ;;
	403) echo "$peer refuses this machine: its --peers lack it" ;;
	*) echo "$peer does not answer: run this there" ;;
	esac
done
