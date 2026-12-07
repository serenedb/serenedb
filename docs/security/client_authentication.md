---
title: Client Authentication
sidebar_position: 5
split: page
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

Before a connection may act as a role, it must prove it is entitled to. SereneDB uses PostgreSQL's model: a **host-based authentication (HBA) ruleset** decides, per connection, *how* the client must authenticate — by password, by an explicit trust rule, or not at all (rejected). The role's stored password is the material for that check, not the check itself.

## The default posture

Out of the box, without any configuration:

- The bootstrap superuser `postgres` can **always connect locally** (unix socket and loopback TCP): without a password while it has none, with its password once it has one. This is the anti-lockout guarantee: whoever administers the machine can always reach the server and can never be locked out by a bad configuration.
- **Everyone else authenticates with a password** (SCRAM-SHA-256), locally and remotely alike.
- A role with **no password cannot log in at all** — a password rule never silently degrades to trust. This also means an unknown role and a wrong password produce the same generic error, so role names cannot be probed from the network.

The default is equivalent to this ruleset:

```text
local all postgres           trust
host  all postgres 127.0.0.1/32 trust
host  all postgres ::1/128      trust
local all all                scram-sha-256
host  all all 0.0.0.0/0      scram-sha-256
host  all all ::0/0          scram-sha-256
```

Note the last lines: unlike PostgreSQL's packaged default, password authentication is already enabled for every address. Exposing the server (`--listen postgres://0.0.0.0:7890`) is therefore the only step between you and working remote connections — no ruleset editing required, but every remote client must present a valid password.

## Passwords

Passwords are stored as SCRAM-SHA-256 verifiers, or as MD5 hashes when `password_encryption` is `md5`, never in cleartext. `ENCRYPTED PASSWORD` means the same as `PASSWORD`, and `UNENCRYPTED PASSWORD` is refused. A password given already hashed, such as the one psql's `\password` command sends, is stored as it is. An empty password, or the hash of one, clears the password instead, with the notice `empty string is not a valid password, clearing password`. Renaming a role clears an MD5 password, because the hash includes the role name: the role needs a new password to log in. Set one at creation or rotate it later:

<SqlLogicTest id="security/client_authentication/example_001" />

`PASSWORD NULL` clears the password — after which the role cannot log in again until it gets a new one (or a trust rule covers it):

<SqlLogicTest id="security/client_authentication/example_002" />

`VALID UNTIL` puts an expiry on the password; an expired password is refused at login:

<SqlLogicTest id="security/client_authentication/example_003" />

For containers and provisioning, the `POSTGRES_PASSWORD` environment variable seeds the superuser's password when the server directory is first created:

```sh
POSTGRES_PASSWORD=a-strong-password serened /data --listen postgres://0.0.0.0:7890
```

<DocCallout type="tip" title="Forgot the superuser password?">

Stop the server, put `host all postgres 127.0.0.1/32 trust` as the first line of its rules file and start the server again: `pg_hba.conf` in the server directory, or the file the `--hba_config` flag names. Then connect with `psql -h 127.0.0.1 -p 7890 -U postgres`, run `ALTER ROLE postgres PASSWORD '...'` and take the line out again: with `SET hba` or `RESET hba` for `pg_hba.conf`, by editing the `--hba_config` file otherwise. A password past its `VALID UNTIL` comes back the same way, with `ALTER ROLE postgres VALID UNTIL 'infinity'`.

The container image writes its rules file from `SERENEDB_HOST_AUTH_METHOD` at every start, so there start the container with `SERENEDB_HOST_AUTH_METHOD=trust`. That lets every connection in as any role, so keep the port unreachable from other hosts and containers until the container runs with its usual value again: for example, start it with `--network none` and connect with `docker exec <container> psql -h 127.0.0.1 -p 7890 -U postgres`. With the Helm chart, put the line first in the `config.hba` value and restore the value afterwards.

</DocCallout>

## The HBA ruleset

The ruleset is a server setting in PostgreSQL's `pg_hba.conf` grammar, managed with SQL. Setting it requires superuser; it is persisted to `pg_hba.conf` in the server directory and takes effect immediately:

```sql
SET hba = '
host all all 10.0.0.0/8   trust
host all all 0.0.0.0/0    scram-sha-256';
```

`SHOW hba` returns the ruleset as it was set, also after a restart; `pg_hba_file_rules` lists the rules in effect, the safety rules included. `RESET hba`, or a value with no rules, restores [the default ruleset](#the-default-posture).

Rules are matched first-to-last against the connection's type (`local` or `host`), database, role, and client address; the first match decides the method. For example, the ruleset above trusts every client from the private `10.0.0.0/8` network and requires a password from everywhere else.

| Method | Effect |
|---|---|
| `trust` | Connection is accepted with no credential check. |
| `reject` | Connection is refused outright. |
| `scram-sha-256` | Password authentication via SCRAM (the default and recommended method). |
| `md5` | Legacy MD5 password exchange, for old clients. |
| `password` | Cleartext password exchange (use only over TLS). |

The remaining PostgreSQL methods — `peer`, `ident`, `cert`, `ldap`, `gss` — are accepted by the parser for compatibility but refuse the connection if matched.

The same rules decide a Basic login to the HTTP APIs, such as the [Elasticsearch API](../clients/elasticsearch-api.md#authentication): the request's client address, its role and the listener's database pick the rule, and the password in the `Authorization` header is checked against the role's stored password. `trust` accepts the request whatever the password, `scram-sha-256` needs a SCRAM-SHA-256 password, `md5` and `password` accept either stored form, and every other method refuses it with `401`. Basic sends the password in cleartext, so expose an HTTP listener only over `https://` or a trusted network.

<DocCallout type="attention" title="The superuser cannot be locked out">

Whatever ruleset you install, the bootstrap superuser keeps its local access — an un-droppable safety rule is checked first. It lets `postgres` in without a password while it has none; once it has one, the rule asks for it, unless the first rule of your ruleset that matches the connection is `trust`. A configuration mistake can never cut off local administrative access; to restrict the superuser, restrict where the server listens instead.

</DocCallout>

## Connections through a proxy

A listener behind a load balancer or proxy that sends the PROXY protocol header (versions 1 and 2) can take the client's address from that header, so the HBA rules match the client instead of the proxy. Two endpoint parameters set it up:

- `proxy_protocol`: `off` (the default), `optional` or `require`. With `require`, a connection from a trusted proxy that does not start with a PROXY header is closed; with `optional`, it keeps the address it connected from.
- `proxy_from`: the address or CIDR block of a proxy trusted to send a client's address; repeat it for several proxies. A connection from any other address never has its header read: with `optional` it keeps the address it connected from, and with `require` it is closed.

```bash
serened /data --listen 'postgres://0.0.0.0:7890?proxy_protocol=require&proxy_from=10.0.0.5&proxy_from=10.0.1.0/24'
```

A TCP listener with `proxy_protocol` needs `proxy_from`, and `proxy_from` needs `proxy_protocol`: the server does not start without them. A unix socket listener takes `proxy_protocol` but not `proxy_from`: every client that can open the socket is trusted to send a client's address, so give such a socket only to the proxy.

## Notes

- A misconfigured ruleset is rejected as a whole (`SET hba` fails and the previous ruleset stays active) — the server never ends up between two configurations.
- At start, the rules file (`pg_hba.conf` in the server directory, or the file `--hba_config` names) is read only when the server's own user or root owns it and not every user can write it; otherwise the start logs an error and keeps the default ruleset.
- IPv4-mapped IPv6 rules (`::ffff:a.b.c.d/128`) match the corresponding IPv4 clients, as in PostgreSQL.
- A connection that matches no rule is refused with the PostgreSQL-compatible `no pg_hba.conf entry` error.

## See also

- [Database roles](roles.md) — the identities being authenticated
- [ALTER ROLE](../sql/statements/alter_role/index.md) — passwords and expiry
- [Security overview](index.md) — the model end to end
