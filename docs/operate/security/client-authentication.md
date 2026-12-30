---
redirect_from:
    - /docs/security/client_authentication
title: Client Authentication
description: "Set up client authentication in SereneDB with pg_hba.conf rules managed by SET hba. Methods include SCRAM-SHA-256 passwords, client certificates and LDAP."
sidebar_position: 1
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

Passwords are stored as SCRAM-SHA-256 verifiers, or as MD5 hashes when `password_encryption` is `md5`, never in cleartext. `ENCRYPTED PASSWORD` means the same as `PASSWORD`, and `UNENCRYPTED PASSWORD` is refused. A password given already hashed, such as the one psql's `\password` command sends, is stored as it is. An empty password, or the hash of one, clears the password instead, with the notice `empty string is not a valid password, clearing password`. Renaming a role clears an MD5 password, because the hash includes the role name: the role needs a new password to log in. A password that is not plain ASCII is normalized with SASLprep (RFC 4013) before its SCRAM-SHA-256 verifier is computed and whenever a login checks it, as PostgreSQL clients normalize the password they send: non-ASCII spaces such as the no-break space become spaces, characters such as the soft hyphen are dropped, and the rest is NFKC-normalized. A password SASLprep refuses, such as one with a control character or one that mixes right-to-left and left-to-right letters, is used as it is. Set one at creation or rotate it later:

<SqlLogicTest id="operate/security/client-authentication/example_001" />

`PASSWORD NULL` clears the password — after which the role cannot log in again until it gets a new one (or a trust rule covers it):

<SqlLogicTest id="operate/security/client-authentication/example_002" />

`VALID UNTIL` puts an expiry on the password; an expired password is refused at login:

<SqlLogicTest id="operate/security/client-authentication/example_003" />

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

Each line is a rule of fields separated by spaces. A field lists several values with commas and no space before them (`alice,bob` or `alice, bob`); a value with a space, a comma or a `#` is double-quoted, with `""` for a quote inside (`"sales team"`); `#` starts a comment, and a line that ends in `\` continues on the next one.

Rules are matched first-to-last against the connection's type, database, role, and client address; the first match decides the method. For example, the ruleset above trusts every client from the private `10.0.0.0/8` network and requires a password from everywhere else.

The connection types are `local` (a unix socket), `host` (TCP, with or without TLS), `hostssl` (TCP with TLS) and `hostnossl` (TCP without TLS). `hostgssenc` rules are accepted and never match, since SereneDB has no GSSAPI encryption; `hostnogssenc` matches like `host`. [TLS](../../get-started/connect.md#tls) shows how the server and its clients set up connections with TLS.

| Method | Effect |
|---|---|
| `trust` | Connection is accepted with no credential check. |
| `reject` | Connection is refused outright. |
| `scram-sha-256` | Password authentication via SCRAM (the default and recommended method). |
| `md5` | Legacy MD5 password exchange, for old clients. |
| `password` | Cleartext password exchange (use only over TLS). |
| `peer` | Only on `local` rules: the operating system user of the client process, mapped to the role. |
| `ident` | The user name the client host's ident server (RFC 1413, port 113) reports for the connection, mapped to the role. On a `local` rule it means `peer`. |
| `cert` | Only on `hostssl` rules: the client certificate, verified against `--tls_ca`, whose common name (or distinguished name) is mapped to the role. |
| `ldap` | The password the client sends, checked by binding to an LDAP server. |
| `radius` | The password the client sends, checked by a RADIUS server. |
| `oauth` | An OAuth 2.0 bearer token (SASL `OAUTHBEARER`), checked against the issuer's signing keys; its subject is mapped to the role. |
| `jwt` | A JWT the client sends as its password, checked against a key set; one of its claims is mapped to the role. |

`gss`, `sspi`, `pam` and `bsd` are not supported: a ruleset that uses one is refused with `invalid authentication method "gss": not supported by this build`.

A connection whose first matching rule is `reject` is refused with `pg_hba.conf rejects connection for host "10.1.2.3", user "alice", database "sales", SSL encryption`, and one that matches no rule with `no pg_hba.conf entry for host ...` and the same details; a unix socket shows as `[local]`. A method that fails names itself, as in `Peer authentication failed for user "alice"`, and the server log tells why.

After a successful login, `system_user` returns the method and the identity it proved, such as `peer:alice`, `ldap:uid=alice,ou=people,dc=example,dc=com`, `cert:CN=alice` or `scram-sha-256:alice`; it is `NULL` after `trust`.

### Addresses

The address of a `host` rule is one of:

- An IPv4 or IPv6 address with a CIDR prefix (`10.0.0.0/8`, `fd00::/8`), or an address followed by a netmask as the next field (`10.0.0.0 255.0.0.0`).
- `all`, which matches every address.
- `samehost`, which matches any of the server's own addresses, and `samenet`, which matches any address in a network the server is directly connected to.
- A host name, which matches a client whose address resolves back to that name, provided the name resolves forward to the client's address again. A name that starts with a dot matches every name with that suffix: `.example.com` matches `db.example.com`. Names compare without regard to case, and `pg_stat_activity.client_hostname` shows the name a host name rule looked up.

A host name rule looks the client up in DNS when a connection reaches it, so a slow DNS server slows down those logins.

### Method options

Options follow the method as `name=value` fields:

| Option | Methods | Effect |
|---|---|---|
| `map` | `ident`, `peer`, `cert`, `oauth`, `jwt` | The [user name map](#user-name-maps) the identity goes through. Without it, the identity must be the role's name. |
| `clientcert` | any, on `hostssl` rules | `verify-ca` requires a client certificate signed by a trusted CA; `verify-full` also requires its common name (or distinguished name) to be the role's name. `cert` always implies `verify-full`. |
| `clientname` | `hostssl` rules | `CN` (the default) or `DN`: which part of the certificate `cert` and `clientcert=verify-full` check. The distinguished name is in RFC 2253 form, such as `CN=alice,OU=dev,O=example`. |
| `ldapserver` | `ldap` | The LDAP server's host names, separated by spaces, tried in order. Required. |
| `ldapport` | `ldap` | The port; `389`, or `636` with `ldapscheme=ldaps`, by default. |
| `ldapscheme` | `ldap` | `ldap` or `ldaps` (LDAP over TLS). |
| `ldaptls` | `ldap` | `1` starts TLS on an `ldap` connection before the password is sent. |
| `ldapprefix`, `ldapsuffix` | `ldap` | Simple bind: the server binds as the prefix, the role's name and the suffix, with the client's password. |
| `ldapbasedn` | `ldap` | Search and bind: where to search for the user. |
| `ldapbinddn`, `ldapbindpasswd` | `ldap` | Search and bind: whom to search as; anonymous without them. |
| `ldapsearchattribute` | `ldap` | Search and bind: the attribute that holds the user name (`uid` by default). |
| `ldapsearchfilter` | `ldap` | Search and bind: a search filter where `$username` stands for the role's name, such as `(&(objectClass=person)(uid=$username))`. |
| `ldapurl` | `ldap` | All of the above as an RFC 4516 URL: `ldap[s]://host[:port]/basedn[?[attribute][?[scope][?[filter]]]]`, where the scope is `base` (the default), `one` or `sub`. |
| `radiusservers` | `radius` | The RADIUS servers' host names or addresses, separated by commas, tried in order. Required. |
| `radiussecrets` | `radius` | The secret shared with each server, separated by commas, or one secret for all of them. Required. |
| `radiusports` | `radius` | The UDP port of each server, or one port for all of them; `1812` by default. |
| `radiusidentifiers` | `radius` | The `NAS-Identifier` the requests to each server carry, or one for all of them; `postgresql` by default. |
| `issuer` | `oauth` | The token issuer, whose OpenID discovery document (`<issuer>/.well-known/openid-configuration`, or the issuer itself when it names a `/.well-known/` document) gives its signing keys. Required. |
| `scope` | `oauth` | The space-separated scopes a token must grant. Required. |
| `audience` | `oauth` | The audience a token must be issued for: its `aud` claim is or lists this value. Without it, a token the issuer issued for any of its audiences is accepted, so set it when the issuer serves other applications too. |
| `jwt_jwks_url` | `jwt` | The URL of the key set (JWKS) that signs the tokens, fetched over `https` (plain `http` only from a loopback address). It or `jwt_jwks_path` is required. A rule with both uses the URL and ignores the file. |
| `jwt_jwks_path` | `jwt` | A file with the key set, relative to the file the rule is in (the server directory for `SET hba`). Besides public keys it may hold shared secrets (`"kty": "oct"`) for HS256, HS384 and HS512 tokens, which a URL's key set may not. |
| `jwt_issuers` | `jwt` | The issuers whose tokens are accepted, separated by commas and quoted as one value: a token's `iss` must be one of them. Required. |
| `jwt_audiences` | `jwt` | The audiences tokens must be issued for, separated by commas and quoted as one value: a token's `aud` must be or list one of them. Required. |
| `jwt_matching_claim_key` | `jwt` | The claim whose value is the identity the map checks; `sub` by default. A claim that is an array of strings, such as `groups`, logs in when the map accepts any of them. |
| `password_method` | `oauth`, `jwt` | `scram-sha-256`, its only value: a role that has a password logs in with it, by this method, and only a role without one logs in with a token. |

An option a method does not take is refused with PostgreSQL's message, such as `authentication option "map" is only valid for authentication methods ident, peer, gssapi, sspi, cert, oauth, and jwt`. The `validator` and `delegate_ident_mapping=1` options of `oauth` are refused: tokens are always checked as described below.

- **`peer`** looks the client process's user ID up in the system's user database. A release binary reads only `/etc/passwd` ([installation](../../get-started/install/index.md)), so there a user that only a directory service such as LDAP or sssd knows is not found, and the login fails.
- **`ldap`** needs the password in cleartext, so like `password` it is refused on a TCP connection without TLS. Search and bind refuses role names with `*`, `(`, `)`, `\` or `/`. The server verifies an LDAP server's certificate against the system's trusted CAs, which `SSL_CERT_FILE` and `SSL_CERT_DIR` in the server's environment can replace, and checks its name against `ldapserver`.
- **`radius`** needs the password in cleartext too, and refuses passwords longer than 128 bytes. Every request carries a `Message-Authenticator` attribute (RFC 3579), and a reply without a valid one is ignored, so the RADIUS server must sign its replies. A server that does not answer within 3 seconds is skipped for the next one; a rejection ends the login. An option with several values is quoted as one value: `radiusservers="10.0.0.5,10.0.0.6"`.
- **`ident`** queries the ident server on the client's address, so it works only for direct TCP connections, not through a proxy.
- **`oauth`** accepts a JWT signed with one of the issuer's keys (RS256, RS384, RS512, PS256, PS384, PS512, ES256, ES384, ES512 or EdDSA) whose `iss` is the issuer, which has not expired (`exp`, `nbf`), and whose `scope` or `scp` claim grants every scope of the rule. Its `sub` claim is the identity the map checks. A client that sends no token gets the discovery document's address and the scopes to ask for, as OAuth clients expect. The discovery document and the keys are fetched over `https` only (plain `http` only from a loopback address). The server keeps the issuer's keys for the `max-age` of the key set's `Cache-Control` header, but at least a minute (`no-cache`, `no-store` and a malformed `max-age` count as a minute), or ten minutes when the header names no `max-age`. Once they expire, the first login that uses them starts fetching them again in the background and goes on with the kept keys, as do the logins after it until the new keys arrive, so a slow or unreachable issuer holds up no login the kept keys can check. A token that names a key the server does not have fetches the keys while it waits, and so does the first login of all; any fetch runs at most once a minute. A key the issuer withdraws is refused once the keys fetched after expiry arrive, and a key the issuer adds is accepted within a minute; while a fetch fails, the server keeps the keys it has. An issuer that answers 429 or 503 is not asked again before the next minute, so a login never waits out its throttling. A key whose `use` is not `sig`, or whose `alg` does not fit its type and curve, is ignored, and a key with an `alg` checks only tokens signed with that algorithm. A token whose header lists critical extensions (`crit`) is refused, since the server supports none.
- **`jwt`** takes the token as the password, so any PostgreSQL driver can send it, and like `password` it is refused on a TCP connection without TLS: `psql "host=db.example.com user=alice password=$TOKEN sslmode=require"`. The token is checked as for `oauth`, against the rule's key set, issuers and audiences, with no scope; its `jwt_matching_claim_key` claim is the identity the map checks. A key set from a URL is kept and fetched again the same way; a key set file is read again when the rules are reloaded with `pg_reload_conf()` or `SET hba`, so a secret replaced in it takes effect then. For example:

  ```text
  hostssl all all 0.0.0.0/0 jwt map=okta jwt_jwks_url=https://example.okta.com/oauth2/v1/keys jwt_issuers=https://example.okta.com jwt_audiences=api://serenedb jwt_matching_claim_key=email
  ```

- **`password_method=scram-sha-256`** lets one `oauth` or `jwt` rule serve people, who log in with tokens, and applications, which keep a password: a role that has a password logs in with it, as under a `scram-sha-256` rule, and a role without one logs in with a token. No role takes both. `ALTER ROLE reports PASSWORD NULL` moves a role to tokens and `ALTER ROLE reports PASSWORD '...'` moves it back; sessions that are open go on. A password past its `VALID UNTIL` is refused, and so is one stored as MD5, which has to be set again; neither opens the role to tokens. The server asks for what the role takes, so anyone who can connect learns whether a role has a password.

  A role may set and clear its own password, and so may its members after `SET ROLE`. Someone who logs in with tokens can therefore give their role a password, which works without the issuer, even after the issuer has disabled them. To keep roles on tokens whatever password they have, make them members of a group and put a rule for it, without the option, first. Here the members of `staff` always need a token:

  ```text
  hostssl all +staff 0.0.0.0/0 oauth map=okta issuer=https://example.okta.com scope=openid audience=api://serenedb
  hostssl all all    0.0.0.0/0 oauth map=okta issuer=https://example.okta.com scope=openid audience=api://serenedb password_method=scram-sha-256
  ```

A login with a token, through `oauth` or `jwt`, also shows the token's claims to SQL as JSON in the setting `request.jwt.claims`, the name PostgREST and Supabase use, as in `current_setting('request.jwt.claims')::json->>'email'`; that session cannot change them. After any other login the setting is `NULL` until set, as an unset custom parameter is in PostgreSQL, and may be set, as PostgREST sets it with `set_config` for each request.

### User name maps

The `map` option names a map in the user name map file, `pg_ident.conf` in the server directory (or the file `--ident_config` names), managed like the ruleset with the `sdb_ident` setting:

```sql
SET sdb_ident = '
office  alice                  alice_admin
office  /^(.*)@example\.com$   \1
office  /^admin-.*$            +admins';
```

Each line is a map name, an identity and a role. An identity that starts with `/` is a regular expression; a `\1` in the role then stands for its first parenthesized part, so the second line above lets `bob@example.com` in as `bob`. The role may also be `all`, `+group` (any member of `group`) or a regular expression. A connection is accepted when some line of its map matches both its identity and its role. `pg_ident_file_mappings` lists the maps in effect.

### Rule files

Both files may pull in other files. A line `include <file>` reads that file's rules in its place, `include_if_exists <file>` does the same when the file exists, and `include_dir <directory>` reads every file of a directory whose name ends with `.conf` and does not start with `.`, in name order. In a database or role list, `@<file>` stands for the names in that file. A relative name is relative to the file that names it, and for `SET hba` and `SET sdb_ident` to the server directory. `pg_hba_file_rules` shows the file and line of each rule. Bytes that are not valid UTF-8 are read as Latin-1.

`SELECT pg_reload_conf()` reads both files again, so edits made to them directly take effect without a restart, and `SHOW hba` and `SHOW sdb_ident` show the new contents. A file with an error is not loaded: the previous rules or maps stay in effect, and `pg_reload_conf()` raises a warning with the error. It also reads the endpoints' [TLS](../../get-started/connect.md#tls) certificates again. Only superusers may run it, unless granted `EXECUTE` on it.

serened does not start when its `pg_hba.conf` or `pg_ident.conf` cannot be read or has an error: fix the file and start it again. Without the files, the default rules and no maps apply.

<DocCallout type="attention" title="The superuser cannot be locked out">

Whatever ruleset you install, the bootstrap superuser keeps its local access — an un-droppable safety rule is checked first. It lets `postgres` in without a password while it has none; once it has one, the rule asks for it, unless the first rule of your ruleset that matches the connection is `trust`. A configuration mistake can never cut off local administrative access; to restrict the superuser, restrict where the server listens instead.

</DocCallout>

## Logins to the HTTP APIs

The same rules decide a login to the HTTP APIs, such as the [Elasticsearch API](../../integrations/elasticsearch-api.md#authentication) and the [MCP endpoint](../../reference/http-apis/mcp.md#log-in), whose `Authorization` header carries a role and its password as base64 of `<role>:<password>` after `Basic`, `ApiKey` or `Bearer`: the request's client address, its role and the listener's database pick the rule, and the rule's method checks the password. `trust` accepts the request whatever the password, `scram-sha-256` needs a SCRAM-SHA-256 password, `md5` and `password` accept either stored form, `ldap` and `radius` check the password with their servers, `oauth` and `jwt` take the password as the token (with `password_method`, only for a role without a password), `ident` asks the client's host, and `cert` accepts an HTTPS request whose client certificate matches the role; `clientcert` and `map` options are checked as for PostgreSQL connections, `system_user` shows the method and identity in the same way, and a refused login gets `401`.

A token can also come alone, as OAuth clients send it: `Authorization: Bearer <token>`. Its role is then the one the first `oauth` or `jwt` rule for the request's address and database maps the token's identity to (`sub` for `oauth`, the `jwt_matching_claim_key` claim for `jwt`): the identity itself without a map, or the role the first map line matching the identity names; of an array claim, the first value that maps to a role. That role's own rule then decides the login, as for any other request; the token's role claim, as PostgREST reads it, is `jwt_matching_claim_key=role` with no map.

A request without credentials logs in too where a rule admits it. Over `https://`, a client certificate that a `cert` rule accepts logs the request in as the role the certificate's name maps to (through the rule's `map`, or the name itself). On a listener started with `anonymous_role=<role>`, any other request without credentials logs in as that role, as with PostgREST's anonymous role. Unlike PostgREST's, which its login role switches to, the role logs in itself: it needs `LOGIN`, and a rule must admit it, usually `trust`:

```bash
serened ./data --listen 'postgres://0.0.0.0:7890,http://0.0.0.0:9200?api=es&anonymous_role=web_anon'
```

A refused request gets `401` with `WWW-Authenticate: Basic realm="serenedb"`. Where an `oauth` rule applies to the request's address and database, a `Bearer` challenge follows with the rule's scope and `resource_metadata`, the address of the request's `/.well-known/oauth-protected-resource` document (RFC 9728), which names the issuer and the scopes: MCP clients find where to get a token this way. A `jwt` rule adds a plain `Bearer` challenge.

Every request carries its credentials, so every request is a login of its own. A connection keeps a checked `Authorization` header and accepts it again without the full check until a role, a role membership or a database changes, the rules or the user name maps change, the role's password passes its `VALID UNTIL`, or the token expires; other DDL, such as creating a table, keeps it. A keep-alive client therefore asks an LDAP or RADIUS server once until one of these happens, not on every request, and a changed password, rule, map, role or role membership takes effect on its next request. The header carries the password in cleartext, so expose an HTTP listener only over `https://` or a trusted network.

## Connections through a proxy

A listener behind a load balancer or proxy that sends the PROXY protocol header (versions 1 and 2) can take the client's address from that header, so the HBA rules match the client instead of the proxy. Two endpoint parameters set it up:

- `proxy_protocol`: `off` (the default), `optional` or `require`. With `require`, a connection from a trusted proxy that does not start with a PROXY header is closed; with `optional`, it keeps the address it connected from.
- `proxy_from`: the address or CIDR block of a proxy trusted to send a client's address; repeat it for several proxies. A connection from any other address never has its header read: with `optional` it keeps the address it connected from, and with `require` it is closed.

```bash
serened /data --listen 'postgres://0.0.0.0:7890?proxy_protocol=require&proxy_from=10.0.0.5&proxy_from=10.0.1.0/24'
```

A TCP listener with `proxy_protocol` needs `proxy_from`, and `proxy_from` needs `proxy_protocol`: the server does not start without them. A unix socket listener takes `proxy_protocol` but not `proxy_from`: every client that can open the socket is trusted to send a client's address, so give such a socket only to the proxy. HTTP and HTTPS listeners take the same two parameters; on an HTTPS listener the header comes before the TLS handshake, as a TCP proxy that passes TLS through sends it.

## Notes

- A misconfigured ruleset or map file is rejected as a whole (`SET hba` or `SET sdb_ident` fails and the previous one stays active) — the server never ends up between two configurations.
- IPv4-mapped IPv6 rules (`::ffff:a.b.c.d/128`) match the corresponding IPv4 clients, as in PostgreSQL.
- `inet_client_addr()`, `inet_client_port()`, `inet_server_addr()` and `inet_server_port()` return the addresses and ports of the current connection, and `NULL` on a unix socket.

## See also

- [Database roles](./roles.md) — the identities being authenticated
- [ALTER ROLE](../../reference/sql/statements/alter-role.md) — passwords and expiry
- [Security overview](./index.md) — the model end to end
