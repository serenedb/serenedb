#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")"
version=8.1.2
mkdir -p lambdas
while read -r sha name; do
	file="lambdas/$name.zip"
	if [[ -f "$file" ]] && echo "$sha  $file" | sha256sum -c --quiet - 2>/dev/null; then
		continue
	fi
	curl -fsSL -o "$file.part" \
		"https://github.com/github-aws-runners/terraform-aws-github-runner/releases/download/v$version/$name.zip"
	echo "$sha  $file.part" | sha256sum -c --quiet -
	mv "$file.part" "$file"
done <<'EOF'
7b572bd5c13158f103decf6d2df7e9db3cfa44be5734905d87552f906b479427 webhook
4520c85c42473e6d42a124817af0ab526eab4e9782938b5bedc16a12c6d16fc1 runners
1ecb44ebece049d99fb17524238debcec2bfdcd812e76c8fb13391595a36065d runner-binaries-syncer
EOF
