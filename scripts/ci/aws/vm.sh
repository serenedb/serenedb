#!/bin/bash

set -euo pipefail

exec > >(tee /var/log/vm.log | logger -t vm -s 2>/dev/console) 2>&1
trap 'echo "the VM is done, exit code $?"; sleep 5; shutdown -h now' EXIT

name="@NAME@"
user=ubuntu
idle_minutes=15

imds() {
	curl -fsS --retry 5 --retry-connrefused -H "X-aws-ec2-metadata-token: $token" "http://169.254.169.254/latest/meta-data/$1"
}

pull_images() {
	local checkout
	checkout=$(mktemp -d)
	git clone -q --depth 1 --filter=blob:none --sparse https://github.com/serenedb/serenedb "$checkout"
	git -C "$checkout" sparse-checkout set scripts/ci tests/drivers tests/sqllogic/fixtures
	python3 "$checkout/scripts/ci/ci.py" "$1" | xargs -P 8 -n 1 docker pull -q
	rm -rf "$checkout"
}

token=$(curl -fsS --retry 5 --retry-connrefused -X PUT -H "X-aws-ec2-metadata-token-ttl-seconds: 600" \
	http://169.254.169.254/latest/api/token)
instance=$(imds instance-id)
region=$(imds placement/region)
export AWS_DEFAULT_REGION="$region"

systemctl stop unattended-upgrades apt-daily.service apt-daily-upgrade.service apt-daily.timer apt-daily-upgrade.timer || true
systemctl mask unattended-upgrades apt-daily.service apt-daily-upgrade.service apt-daily.timer apt-daily-upgrade.timer || true
while fuser /var/lib/dpkg/lock-frontend >/dev/null 2>&1; do
	sleep 1
done

downloads=$(mktemp -d)
curl -fsSL --retry 5 -o "$downloads/aws.zip" "https://awscli.amazonaws.com/awscli-exe-linux-$(uname -m).zip" &
aws_download=$!
curl -fsSL --retry 5 -o "$downloads/agent.deb" \
	"https://s3.amazonaws.com/amazoncloudwatch-agent/ubuntu/$(dpkg --print-architecture)/latest/amazon-cloudwatch-agent.deb" &
agent_download=$!
export DEBIAN_FRONTEND=noninteractive
apt-get -o Acquire::Retries=5 -q update
apt-get -o Acquire::Retries=5 install -q -y ca-certificates curl docker-buildx docker.io git jq \
	libicu74 libkrb5-3 liblttng-ust1t64 unzip zstd
systemctl enable --now docker
usermod -a -G docker "$user"
git config --system submodule.fetchJobs 16
install -d -o "$user" -g "$user" /mnt/data /mnt/data/sdb-ci /mnt/data/.ccache /opt/hostedtoolcache /opt/actions-runner

wait "$agent_download"
dpkg -i -E "$downloads/agent.deb"
jq -n --arg group "/$name/vms" '[
	{file: "/var/log/vm.log", name: "vm"},
	{file: "/var/log/syslog", name: "syslog"},
	{file: "/opt/actions-runner/_diag/Runner_**.log", name: "runner"}
] | map({file_path: .file, log_group_name: $group, log_stream_name: "{instance_id}/\(.name)"})
| {logs: {logs_collected: {files: {collect_list: .}}}}' >"$downloads/agent.json"
amazon-cloudwatch-agent-ctl -a fetch-config -m ec2 -s -c "file:$downloads/agent.json"

wait "$aws_download"
unzip -q "$downloads/aws.zip" -d "$downloads"
"$downloads/aws/install"

for _ in $(seq 120); do
	config=$(aws ssm get-parameter --name "/$name/runners/$instance" --with-decryption --query Parameter.Value --output text 2>/dev/null) && break
	sleep 1
done
if [[ -z "$config" ]]; then
	echo "nobody registered this VM"
	exit 1
fi
aws ssm delete-parameter --name "/$name/runners/$instance"
bash -c "$(jq -r .setup <<<"$config")"
pull=$(jq -r '.pull // empty' <<<"$config")
if [[ -n "$pull" ]]; then
	pull_images "$pull" &
fi

cd /opt/actions-runner
curl -fsSL --retry 5 -o "$downloads/runner.tar.gz" "$(jq -r .runner.url <<<"$config")"
echo "$(jq -r .runner.sha256 <<<"$config")  $downloads/runner.tar.gz" | sha256sum -c -
tar xzf "$downloads/runner.tar.gz"
./bin/Runner.Listener --version || ./bin/installdependencies.sh
chown -R "$user:$user" /opt/actions-runner
rm -rf "$downloads"

sudo -u "$user" -- ./run.sh --jitconfig "$(jq -r .jit <<<"$config")" &
runner=$!
for _ in $(seq $((idle_minutes * 60))); do
	if pgrep -u "$user" -x Runner.Worker >/dev/null || ! kill -0 "$runner" 2>/dev/null; then
		wait "$runner"
		exit 0
	fi
	sleep 1
done
echo "no job came in $idle_minutes minutes"
