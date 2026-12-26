#!/bin/bash
set -euo pipefail

version=23.1.8
case "$(uname -m)" in
x86_64)
	asset=X64
	sha256=d14d3b1a4aa77813d489e79ea27c9dd8f9d560f6be416ece307dffaf8e3a4c0b
	;;
aarch64)
	asset=ARM64
	sha256=788ba56506544d98bb5a29e59ac1c80055d879faeb5b1c6c74c199a39ad68f38
	;;
*)
	echo "LLVM $version has no Linux release for $(uname -m)" >&2
	exit 1
	;;
esac

tools=(
	clang clang++ clang-apply-replacements clang-format clang-include-cleaner
	clang-scan-deps clang-tidy clangd git-clang-format ld.lld llc lld
	llvm-addr2line llvm-ar llvm-cov llvm-cxxfilt llvm-dis llvm-dwarfdump
	llvm-dwp llvm-mc llvm-mca llvm-nm llvm-objcopy llvm-objdump llvm-profdata
	llvm-ranlib llvm-readelf llvm-readobj llvm-size llvm-strings llvm-strip
	llvm-symbolizer opt run-clang-tidy
)
major=${version%%.*}
root=${LLVM_ROOT:-/opt}
bin=${LLVM_BIN:-/usr/bin}
dir=$root/llvm-$version

if [[ ! -x "$dir/bin/clang" ]]; then
	mkdir -p "$root"
	tmp=$(mktemp -d "$root/.llvm-XXXXXX")
	trap 'rm -rf "$tmp"' EXIT
	curl -fsSL --retry 3 -o "$tmp/llvm.tar.zst" \
		"https://github.com/llvm/llvm-project/releases/download/llvmorg-$version/LLVM-$version-Linux-$asset.tar.zst"
	echo "$sha256  $tmp/llvm.tar.zst" | sha256sum --check --quiet -
	members=("*/bin/clang-$major" '*/lib/clang/*')
	for tool in "${tools[@]}"; do
		members+=("*/bin/$tool")
	done
	mkdir "$tmp/llvm"
	zstd -dc --long=30 "$tmp/llvm.tar.zst" |
		tar -x -C "$tmp/llvm" --strip-components=1 --no-same-owner --wildcards "${members[@]}"
	chmod -R a+rX "$tmp/llvm"
	rm -rf "$dir"
	mv "$tmp/llvm" "$dir"
fi

for tool in "${tools[@]}"; do
	ln -sfn "$dir/bin/$tool" "$bin/$tool"
	ln -sfn "$dir/bin/$tool" "$bin/$tool-$major"
done

for old in "$root"/llvm-*; do
	if [[ "$old" != "$dir" && "$old" =~ /llvm-[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
		rm -rf "$old"
	fi
done

"$bin/clang" --version | head -1
