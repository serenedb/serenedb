#!/bin/bash
set -euo pipefail

major=23
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=scripts/ci/ccache.sh
source "$here/ci/ccache.sh"
files=(setup_dev_toolchain.sh setup_build_cache.sh ci/install_llvm.sh ci/install_ccache.sh ci/ccache.sh)

usage() {
	cat <<EOF
usage: sudo $0 --peers <address,...> [--max-size <size>] [--force] [--yes]
       sudo $0 --s3 's3://<bucket>?region=<region>' [--max-size <size>] [--force] [--yes]
       sudo $0 [--max-size <size>] [--force] [--yes]
       $0 --hosts <address,...> [--max-size <size>] [--force] [--yes]

Gives a machine the one compiler and the one compiler cache that all its users and CI share, lets
everyone else's work go before CI's builds, and removes every other LLVM and every user's own
ccache. Prints what it would do; --yes does it.
--peers, --s3 and --max-size are those of setup_build_cache.sh; a machine on another network
takes neither of the first two and keeps to its own cache.
--hosts runs it on each address in turn over ssh, with those of the same architecture as the
cache's peers, and asks for the sudo password there.
--force does not wait for running builds: they can fail and have to be started again.
EOF
}

yes=false
force=false
hosts=()
cache=()
while (($#)); do
	case "$1" in
	--yes) yes=true ;;
	--force) force=true ;;
	--hosts)
		IFS=, read -ra hosts <<<"${2:?--hosts takes a list}"
		shift
		;;
	--peers | --s3 | --max-size)
		cache+=("$1" "${2:?$1 takes a value}")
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

if ((${#hosts[@]})); then
	for host in "${hosts[@]}"; do
		if [[ ! "$host" =~ ^[0-9.]+$|: ]]; then
			echo "$host is a name: the caches let each other in by address" >&2
			exit 2
		fi
	done
	declare -A arch
	for host in "${hosts[@]}"; do
		arch[$host]=$(ssh "$host" uname -m)
	done
	[[ "$yes" == false ]] || cache+=(--yes)
	[[ "$force" == false ]] || cache+=(--force)
	for host in "${hosts[@]}"; do
		echo "=== $host"
		peers=()
		for peer in "${hosts[@]}"; do
			[[ "${arch[$peer]}" != "${arch[$host]}" ]] || peers+=("$peer")
		done
		args=(--peers "$(
			IFS=,
			echo "${peers[*]}"
		)" "${cache[@]}")
		remote=$(ssh "$host" mktemp -d)
		tar -C "$here" -cf - "${files[@]}" | ssh "$host" "tar -C '$remote' -xf -"
		code=0
		ssh -t "$host" "sudo '$remote/setup_dev_toolchain.sh' ${args[*]@Q}" || code=$?
		ssh "$host" "rm -rf '$remote'"
		((code == 0)) || exit "$code"
	done
	exit
fi

if [[ $EUID -ne 0 ]]; then
	if [[ "$yes" == true ]]; then
		echo "run it with sudo" >&2
		exit 1
	fi
	echo "without sudo the plan leaves out what other users' home directories hold"
fi

run() {
	echo "+ $*"
	if [[ "$yes" == true ]]; then
		"$@"
	fi
}

running_builds() {
	local namespace process exe
	namespace=$(readlink /proc/self/ns/mnt)
	for process in /proc/[0-9]*; do
		exe=$(readlink "$process/exe" 2>/dev/null) || continue
		if [[ "$exe" =~ ^/usr/lib/llvm-[0-9]+/bin/(clang|lld)$ &&
			"$(readlink "$process/ns/mnt" 2>/dev/null)" == "$namespace" ]]; then
			echo "  $(stat -c %U "$process" 2>/dev/null) $exe"
		fi
	done | sort | uniq -c
}

llvm_packages() {
	dpkg-query -W -f '${db:Status-Abbrev}${Package}\n' | sed -n 's/^ii *//p' |
		grep -E '^(python3-|lib)?(bolt|c\+\+|c\+\+abi|clang|clangd|clc|flang|fuzzer|lld|lldb|llvm|mlir|omp|polly|unwind)[a-z0-9+]*(-[a-z]+)*-?[1-9][0-9](t64)?(-[a-z-]+)*$' |
		grep -vxE "(python3-|lib)?lldb-$major" | sort -u || true
}

also_removed() {
	comm -23 \
		<(apt-get -s purge "$@" 2>/dev/null | awk '/^(Purg|Remv) / {print $2}' | sort -u) \
		<(printf '%s\n' "$@" | sort -u)
}

removable() {
	local -a packages=("$@") extra kept
	while ((${#packages[@]})); do
		mapfile -t extra < <(also_removed "${packages[@]}")
		((${#extra[@]})) || break
		mapfile -t kept < <(comm -23 <(printf '%s\n' "${packages[@]}" | sort -u) \
			<(apt-cache depends --installed "${extra[@]}" | awk '/Depends:/ {print $NF}' | sort -u))
		if ((${#kept[@]} == ${#packages[@]})); then
			echo "removing LLVM would also remove: ${extra[*]}" >&2
			return 1
		fi
		packages=("${kept[@]}")
	done
	((${#packages[@]} == 0)) || printf '%s\n' "${packages[@]}"
}

old_links() {
	local link target
	while IFS= read -r link; do
		target=$(readlink "$link")
		if [[ "$target" =~ (^|/)(clang|ld\.lld|lld|llvm)[^/]*-([0-9]+)$ || "$target" =~ (/usr/lib/llvm-)()([0-9]+)/ ]] &&
			[[ "${BASH_REMATCH[3]}" != "$major" ]] && ! dpkg -S "$link" >/dev/null 2>&1; then
			echo "$link"
		fi
	done < <(find /usr/bin /usr/local/bin -maxdepth 1 -type l)
}

user_caches() {
	local home dir
	while IFS=: read -r _ _ _ _ _ home _; do
		if [[ "$home" != /root && "$home" != /home/* ]]; then
			continue
		fi
		for dir in "$home/.cache/ccache" "$home/.ccache" "$home/.config/ccache"; do
			if [[ -d "$dir" && ! -L "$dir" ]]; then
				echo "$dir"
			fi
		done
	done < <(getent passwd | sort -t: -k6,6 -u)
}

busy=$(running_builds)
if [[ -n "$busy" ]]; then
	echo "builds are running with the compilers this removes:"
	echo "$busy"
	if [[ "$yes" == true && "$force" == false ]]; then
		echo "run it again when they are done, or with --force, which can make them fail" >&2
		exit 1
	fi
fi

echo "== the compiler, and lldb from apt.llvm.org"
source /etc/os-release
repo="deb http://apt.llvm.org/$VERSION_CODENAME/ llvm-toolchain-$VERSION_CODENAME-$major main"
key=/etc/apt/trusted.gpg.d/apt.llvm.org.asc
if ! grep -rqsxF "$repo" /etc/apt/sources.list /etc/apt/sources.list.d; then
	if [[ ! -s "$key" ]]; then
		run curl -fsSL https://apt.llvm.org/llvm-snapshot.gpg.key -o "$key"
	fi
	run sh -c "echo '$repo' > /etc/apt/sources.list.d/llvm-$major.list"
fi
run apt-get update -qq
run apt-get install -y -qq --no-install-recommends ca-certificates curl zstd "lldb-$major"
run "$here/ci/install_llvm.sh"

echo "== other LLVM packages"
mapfile -t llvm < <(llvm_packages)
removed=$(removable "${llvm[@]}")
if [[ -n "$removed" ]]; then
	mapfile -t old <<<"$removed"
	run env DEBIAN_FRONTEND=noninteractive apt-get purge -y -qq "${old[@]}"
fi
needed=$(comm -23 <(printf '%s\n' "${llvm[@]}") <(sort <<<"$removed") | paste -sd' ')
[[ -z "$needed" ]] || echo "kept, other packages need them: $needed"
while IFS= read -r list; do
	if grep -E 'apt\.llvm\.org' "$list" | grep -qvE "llvm-toolchain-[a-z]+-$major( |$)"; then
		run sed -i -E "/apt\.llvm\.org/{/llvm-toolchain-[a-z]+-$major( |\$)/!d}" "$list"
	fi
done < <(grep -rlsE 'apt\.llvm\.org' /etc/apt/sources.list /etc/apt/sources.list.d --include='*.list')
while IFS= read -r group; do
	run update-alternatives --remove-all "$group"
done < <(update-alternatives --get-selections |
	awk '$3 ~ "(^/usr/lib/llvm-|/(clang|lld|llvm)[^/]*-[0-9]+$)" {print $1}')
while IFS= read -r link; do
	run rm "$link"
done < <(old_links)
run "$here/ci/install_llvm.sh"
run ln -sfn "lldb-$major" /usr/bin/lldb

if [[ "$yes" == true ]]; then
	cache+=(--yes)
fi
"$here/setup_build_cache.sh" "${cache[@]}"

echo "== CI's builds take the CPU that everyone else leaves"
run sh -c "printf '[Slice]\nCPUWeight=10\n' > $CI_SLICE"
run systemctl daemon-reload

echo "== every user's own ccache"
while IFS= read -r dir; do
	echo "$(du -sh "$dir" 2>/dev/null | cut -f1) in $dir"
	run rm -rf --one-file-system -- "$dir" || echo "a build still writes to $dir: remove it later"
done < <(user_caches)
grep -HnsE '^[^#]*CCACHE_' /etc/environment /etc/profile /etc/profile.d/* /etc/bash.bashrc /etc/zsh/* \
	/root/.*rc /home/*/.*rc /home/*/.profile /home/*/.zshenv /home/*/.zprofile |
	sed 's/^/overrides the shared cache, its owner has to remove it: /' || true

if [[ "$yes" == true ]]; then
	echo "== done"
	for tool in clang clang++ clangd lld lldb; do
		if path=$(command -v "$tool"); then
			echo "$tool is $(readlink -f "$path")"
		else
			echo "$tool is missing"
		fi
	done
	echo "Everyone reconfigures their build directories once: cmake --preset <preset> --fresh"
fi
