#!/bin/bash
set -eo pipefail

# Wait for systemd to boot
systemctl is-system-running --wait || true

# Drop the base-image policy-rc.d stub (exit 101) so the package maintainer
# scripts manage the service through systemd like on a real host
rm -f /usr/sbin/policy-rc.d

# Install the .deb (postinst auto-starts serenedb on the default endpoint)
apt-get update -qq
apt-get install -y /workspace/"$DEB_PACKAGE"

systemctl stop serenedb
groupmod -o -g "$DOCKER_GID" serenedb
usermod -o -u "$DOCKER_UID" serenedb
mkdir -p /etc/systemd/system/serenedb.service.d
printf '[Service]\nWorkingDirectory=/workspace\n' >/etc/systemd/system/serenedb.service.d/rta.conf
systemctl daemon-reload

# Under CI load catalog-DDL bursts can starve new connections' startup/auth past
# the 30s slowloris deadline, which closes them without a log line and fails the
# sqllogic step with `connection closed` -- every test serened runs with 600s.
echo '--auth_timeout=600s' >>/etc/serenedb/serened.conf

systemctl start serenedb

# Give the bootstrap superuser the password the sqllogictest runner sends by
# default ("postgres").
command -v psql >/dev/null 2>&1 ||
	apt-get install -y --no-install-recommends postgresql-client
for _ in $(seq 1 30); do
	if psql -h 127.0.0.1 -p 7890 -U postgres -d postgres -c 'SELECT 1;' \
		>/dev/null 2>&1; then
		break
	fi
	sleep 1
done
psql -v ON_ERROR_STOP=1 -h 127.0.0.1 -p 7890 -U postgres -d postgres \
	-c "ALTER ROLE postgres PASSWORD 'postgres';" \
	-c "SET GLOBAL fsync_mode = none;"
