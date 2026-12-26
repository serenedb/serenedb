#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")"
: "${AWS_PROFILE:?set AWS_PROFILE to the CI account profile}"
region=eu-central-1
private=$(mktemp -d)
trap 'rm -rf "$private"' EXIT
for name in backend.hcl ci.tfvars; do
	aws ssm get-parameter --region "$region" --name "/ci/tofu/$name" --with-decryption \
		--query Parameter.Value --output text >"$private/$name"
done
mkdir -p build
python3 - <<'PYTHON'
import zipfile
with zipfile.ZipFile("build/runners.zip", "w") as package:
    for path in ("runners.py", "runners.json", "../bench_machines.json"):
        entry = zipfile.ZipInfo(path.rsplit("/", 1)[-1])
        entry.external_attr = 0o644 << 16
        with open(path) as source:
            package.writestr(entry, source.read())
PYTHON
if ! tofu init -input=false -reconfigure -backend-config="$private/backend.hcl" >"$private/init.log" 2>&1; then
	cat "$private/init.log" >&2
	exit 1
fi
case "${1:-}:${*: -1}" in
apply:*.tfplan) tofu "$@" ;;
plan:* | apply:* | destroy:* | import:* | refresh:* | console:*) tofu "$@" -var-file="$private/ci.tfvars" ;;
*) tofu "$@" ;;
esac
