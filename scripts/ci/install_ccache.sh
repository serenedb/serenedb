#!/bin/bash
set -euo pipefail

version=4.14.4
arch=$(uname -m)
case "$arch" in
x86_64) sha256=239cfd2344a3de92629c7a517fea55f6d81f72bfcfae16075e6415628a57202a ;;
aarch64) sha256=03e7145f444b74be668ab85b71810ab8b561fb48f12aa2e7703b090d2f3aed00 ;;
*)
	echo "ccache $version has no Linux release for $arch" >&2
	exit 1
	;;
esac

ccache=${CCACHE_BIN:-/usr/local/bin}/ccache
if [[ -L "$ccache" || "$("$ccache" --version 2>/dev/null | head -1)" != "ccache version $version" ]]; then
	name=ccache-$version-linux-$arch-glibc
	tmp=$(mktemp -d)
	trap 'rm -rf "$tmp"' EXIT
	curl -fsSL --retry 3 -o "$tmp/ccache.tar.gz" \
		"https://github.com/ccache/ccache/releases/download/v$version/$name.tar.gz"
	echo "$sha256  $tmp/ccache.tar.gz" | sha256sum --check --quiet -
	tar -xf "$tmp/ccache.tar.gz" -C "$tmp" "$name/ccache"
	install -m 0755 "$tmp/$name/ccache" "$ccache"
fi

"$ccache" --version | head -1
