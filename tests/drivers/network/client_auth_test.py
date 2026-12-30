#!/usr/bin/env python3
"""client_auth_test

Runnable standalone:
    python3 tests/drivers/network/client_auth_test.py --serened ./build/bin/serened
"""

import argparse
import base64
import datetime
import hashlib
import hmac
import http.client
import http.server
import json
import os
import pwd
import shutil
import socket
import ssl
import struct
import subprocess
import sys
import tempfile
import threading
import time

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec, padding, rsa
from cryptography.hazmat.primitives.asymmetric.utils import \
    decode_dss_signature
from cryptography.x509.oid import NameOID

from hba_mask_test import _startup

sys.path.insert(0, os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "harness"))

from serened import Serened, reserve_port  # noqa: E402

PASSWORD = "su_pw"


class AuthServer(Serened):
    def __init__(self, binary, sockdir, extra_args=(), env=None):
        super().__init__(binary, prefix="client_auth_", extra_args=extra_args,
                         env=env,
                         http=("api=test", "api=test&anonymous_role=carol",
                               "api=es"))
        self.sockdir = sockdir
        self.reserved.append(reserve_port())
        self.https_port = self.reserved[-1].getsockname()[1]
        self.ports.append(self.https_port)
        self.reserved.append(reserve_port())
        self.es_https_port = self.reserved[-1].getsockname()[1]
        self.ports.append(self.es_https_port)

    def argv(self):
        argv = super().argv()
        argv[2] += (f",postgres://{self.sockdir}?port={self.port}"
                    f",https://127.0.0.1:{self.https_port}?api=test"
                    "&proxy_protocol=optional&proxy_from=127.0.0.1"
                    f",https://127.0.0.1:{self.es_https_port}?api=es")
        return argv


def psql(conninfo, sql, password=None):
    env = dict(os.environ, PGCONNECT_TIMEOUT="10")
    if password is not None:
        env["PGPASSWORD"] = password
    return subprocess.run(
        ["psql", conninfo, "-X", "-At", "-v", "ON_ERROR_STOP=1", "-w",
         "-c", sql], capture_output=True, text=True, env=env, timeout=60)


def recv_exact(sock, size):
    data = b""
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise ConnectionError("connection closed")
        data += chunk
    return data


def read_message(sock):
    header = recv_exact(sock, 5)
    return header[:1], recv_exact(sock, struct.unpack("!I", header[1:])[0] - 4)


def error_message(body):
    fields = dict((part[:1], part[1:].decode()) for part in body.split(b"\0")
                  if part)
    return fields.get(b"M", "")


def cleartext_login(path, user, password):
    with socket.socket(socket.AF_UNIX) as s:
        s.settimeout(10)
        s.connect(path)
        s.sendall(_startup(user, "postgres"))
        kind, body = read_message(s)
        if kind != b"R" or struct.unpack("!I", body[:4])[0] != 3:
            return "unexpected"
        s.sendall(b"p" + struct.pack("!I", 5 + len(password)) + password +
                  b"\0")
        kind, body = read_message(s)
        return error_message(body) if kind == b"E" else kind.decode()


def http_login(port, user, password, conn=None):
    own = conn is None
    if own:
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
    credentials = base64.b64encode(f"{user}:{password}".encode()).decode()
    try:
        conn.request("GET", "/test/system_user",
                     headers={"Authorization": f"Basic {credentials}"})
        response = conn.getresponse()
        return response.status, response.read().decode()
    finally:
        if own:
            conn.close()


def bearer_login(port, token, conn=None):
    own = conn is None
    if own:
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
    try:
        conn.request("GET", "/test/system_user",
                     headers={"Authorization": f"Bearer {token}"})
        response = conn.getresponse()
        return response.status, response.read().decode()
    finally:
        if own:
            conn.close()


def es_realm(response):
    body = json.loads(response.read())
    return (response.status, body.get("authentication_realm"),
            body.get("authentication_type"))


def es_authenticate(port, authorization):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
    try:
        conn.request("GET", "/_security/_authenticate",
                     headers={"Authorization": authorization})
        return es_realm(conn.getresponse())
    finally:
        conn.close()


def hs256_token(claims, secret, kid):
    signing = (b64url(json.dumps({"alg": "HS256", "kid": kid}).encode()) +
               "." + b64url(json.dumps(claims).encode()))
    signature = hmac.new(secret, signing.encode(), hashlib.sha256).digest()
    return f"{signing}.{b64url(signature)}"


def oauth_login(port, user, auth):
    with socket.create_connection(("127.0.0.1", port), timeout=10) as s:
        s.sendall(_startup(user, "postgres"))
        kind, body = read_message(s)
        if kind != b"R" or struct.unpack("!I", body[:4])[0] != 10:
            return "unexpected", body
        initial = b"n,,\x01auth=" + auth.encode() + b"\x01\x01"
        s.sendall(b"p" + struct.pack("!I", 4 + 12 + 4 + len(initial)) +
                  b"OAUTHBEARER\0" + struct.pack("!i", len(initial)) + initial)
        kind, body = read_message(s)
        if kind == b"R" and struct.unpack("!I", body[:4])[0] == 0:
            return "ok", b""
        if kind == b"E":
            return "error", error_message(body)
        challenge = body[4:]
        s.sendall(b"p" + struct.pack("!I", 5) + b"\x01")
        kind, body = read_message(s)
        return "challenged", (json.loads(challenge), error_message(body))


def b64url(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


class Issuer(http.server.ThreadingHTTPServer):
    def __init__(self):
        super().__init__(("127.0.0.1", 0), IssuerHandler)
        self.url = f"http://127.0.0.1:{self.server_address[1]}"
        self.key_fetches = 0
        self.rsa = rsa.generate_private_key(public_exponent=65537,
                                            key_size=2048)
        self.ec = ec.generate_private_key(ec.SECP256R1())
        numbers = self.rsa.public_key().public_numbers()
        point = self.ec.public_key().public_numbers()
        public = {"kty": "RSA", "n": b64url(numbers.n.to_bytes(256, "big")),
                  "e": b64url(numbers.e.to_bytes(3, "big"))}
        self.jwks = {"keys": [
            dict(public, kid="rsa", alg="RS256"),
            {"kty": "EC", "kid": "ec", "crv": "P-256",
             "x": b64url(point.x.to_bytes(32, "big")),
             "y": b64url(point.y.to_bytes(32, "big"))},
            dict(public, kid="rsa-enc", use="enc"),
            dict(public, kid="rsa-es", alg="ES256"),
            dict(public, kid="rsa-384", alg="RS384"),
        ]}
        self.cache_control = "max-age=600"
        self.key_status = 200
        self.stalling = False
        self.stalled = threading.Event()
        self.release = threading.Event()

    def stall(self):
        self.release.clear()
        self.stalled.clear()
        self.stalling = True

    def resume(self):
        self.stalling = False
        self.release.set()

    def token(self, claims, kid="rsa", **header):
        rsa_signed = kid.startswith("rsa")
        fields = {"alg": "RS256" if rsa_signed else "ES256", "kid": kid,
                  **header}
        signing = (b64url(json.dumps(fields).encode()) +
                   "." + b64url(json.dumps(claims).encode()))
        if rsa_signed:
            signature = self.rsa.sign(signing.encode(), padding.PKCS1v15(),
                                      hashes.SHA256())
        else:
            r, s = decode_dss_signature(
                self.ec.sign(signing.encode(), ec.ECDSA(hashes.SHA256())))
            signature = r.to_bytes(32, "big") + s.to_bytes(32, "big")
        return f"{signing}.{b64url(signature)}"


class IssuerHandler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        issuer = self.server
        if self.path == "/.well-known/openid-configuration":
            body = {"issuer": issuer.url, "jwks_uri": issuer.url + "/jwks"}
        elif self.path == "/jwks":
            body = issuer.jwks
            issuer.key_fetches += 1
            if issuer.stalling:
                issuer.stalled.set()
                issuer.release.wait(120)
            if issuer.key_status != 200:
                self.send_error(issuer.key_status)
                return
        else:
            self.send_error(404)
            return
        data = json.dumps(body).encode()
        try:
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            if self.path == "/jwks":
                self.send_header("Cache-Control", issuer.cache_control)
            self.end_headers()
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def log_message(self, *args):
        pass


def ber(tag, value):
    if len(value) < 0x80:
        return bytes([tag, len(value)]) + value
    size = len(value).to_bytes(4, "big")
    return bytes([tag, 0x84]) + size + value


def ber_read(data, pos):
    tag = data[pos]
    length = data[pos + 1]
    pos += 2
    if length & 0x80:
        count = length & 0x7F
        length = int.from_bytes(data[pos:pos + count], "big")
        pos += count
    return tag, data[pos:pos + length], pos + length


def ber_items(data):
    pos = 0
    while pos < len(data):
        tag, value, pos = ber_read(data, pos)
        yield tag, value


def ldap_result(message_id, op, code):
    body = ber(0x0A, bytes([code])) + ber(0x04, b"") + ber(0x04, b"")
    return ber(0x30, ber(0x02, bytes([message_id])) + ber(op, body))


def filter_values(tag, value):
    if tag == 0xA3:
        attribute, assertion = [v for _, v in ber_items(value)]
        yield attribute.decode(), assertion.decode()
    elif tag in (0xA0, 0xA1, 0xA2):
        for child_tag, child in ber_items(value):
            yield from filter_values(child_tag, child)


def next_message(conn, buffer):
    while True:
        if len(buffer) >= 2:
            length, header = buffer[1], 2
            if length & 0x80:
                count = length & 0x7F
                length = (int.from_bytes(buffer[2:2 + count], "big")
                          if len(buffer) >= 2 + count else None)
                header += count
            if length is not None and len(buffer) >= header + length:
                return buffer[header:header + length], buffer[header + length:]
        chunk = conn.recv(4096)
        if not chunk:
            return None, buffer
        buffer += chunk


class Directory:
    def __init__(self, tls_context):
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.port = self.listener.getsockname()[1]
        self.tls = tls_context
        self.passwords = {"cn=admin,dc=example,dc=com": "admin_pw",
                          "uid=alice,ou=people,dc=example,dc=com": "alice_pw"}
        self.started_tls = 0
        self.binds = 0
        self.inject = b""
        self.unauthenticated = False
        threading.Thread(target=self.serve, daemon=True).start()

    def serve(self):
        while True:
            conn, _ = self.listener.accept()
            threading.Thread(target=self.session, args=(conn,),
                             daemon=True).start()

    def session(self, conn):
        try:
            buffer = b""
            while True:
                message, buffer = next_message(conn, buffer)
                if message is None:
                    return
                items = list(ber_items(message))
                message_id = items[0][1][-1]
                op, body = items[1]
                if op == 0x60:
                    self.binds += 1
                    _, name, auth = [v for _, v in ber_items(body)]
                    ok = self.passwords.get(name.decode()) == auth.decode() or (
                        auth == b"" and (name == b"" or self.unauthenticated))
                    conn.sendall(ldap_result(message_id, 0x61, 0 if ok else 49))
                elif op == 0x63:
                    values = dict(filter_values(*list(ber_items(body))[6]))
                    user = values.get("uid") or values.get("mail")
                    if user == "alice":
                        dn = b"uid=alice,ou=people,dc=example,dc=com"
                        entry = ber(0x64, ber(0x04, dn) + ber(0x30, b""))
                        conn.sendall(ber(0x30, ber(0x02, bytes([message_id])) +
                                         entry))
                    conn.sendall(ldap_result(message_id, 0x65, 0))
                elif op == 0x77:
                    conn.sendall(ldap_result(message_id, 0x78, 0) + self.inject)
                    conn = self.tls.wrap_socket(conn, server_side=True)
                    self.started_tls += 1
                else:
                    return
        except (ConnectionError, OSError, ssl.SSLError):
            return
        finally:
            conn.close()


class RadiusServer:
    def __init__(self, secret, passwords):
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.socket.bind(("127.0.0.1", 0))
        self.port = self.socket.getsockname()[1]
        self.secret = secret
        self.passwords = passwords
        self.signs = True
        self.requests = []
        threading.Thread(target=self.serve, daemon=True).start()

    def serve(self):
        while True:
            request, peer = self.socket.recvfrom(4096)
            self.socket.sendto(self.reply(request), peer)

    def reply(self, request):
        vector = request[4:20]
        attributes, pos = {}, 20
        while pos < len(request):
            attributes[request[pos]] = (pos + 2,
                                        request[pos + 2:pos + request[pos + 1]])
            pos += request[pos + 1]
        mac_at, mac = attributes[80]
        zeroed = request[:mac_at] + bytes(16) + request[mac_at + 16:]
        hidden, previous, password = attributes[2][1], vector, b""
        for block in range(0, len(hidden), 16):
            mask = hashlib.md5(self.secret + previous).digest()
            password += bytes(a ^ b for a, b in
                              zip(hidden[block:block + 16], mask))
            previous = hidden[block:block + 16]
        user = attributes[1][1].decode()
        self.requests.append({
            "signed": hmac.new(self.secret, zeroed, "md5").digest() == mac,
            "first": request[20],
            "service": attributes[6][1],
            "identifier": attributes[32][1].decode()})
        code = 2 if self.passwords.get(user) == password.rstrip(b"\0") else 3
        body = bytes([80, 18]) + bytes(16) if self.signs else b""
        header = struct.pack("!BBH", code, request[1], 20 + len(body))
        if self.signs:
            body = bytes([80, 18]) + hmac.new(
                self.secret, header + vector + body, "md5").digest()
        signature = hashlib.md5(header + vector + body + self.secret).digest()
        return header + signature + body


class IdentServer:
    def __init__(self, user):
        self.listener = socket.create_server(("127.0.0.1", 113))
        self.user = user
        self.queries = []
        threading.Thread(target=self.serve, daemon=True).start()

    def serve(self):
        while True:
            conn, _ = self.listener.accept()
            with conn:
                query = conn.recv(128).decode().strip()
                self.queries.append(query)
                conn.sendall(f"{query} : USERID : UNIX : {self.user}\r\n"
                             .encode())


def make_pki(directory):
    now = datetime.datetime.now(datetime.timezone.utc)

    def issue(name, issuer_name, issuer_key, key, ca=False, san=None):
        builder = (x509.CertificateBuilder()
                   .subject_name(x509.Name(
                       [x509.NameAttribute(NameOID.COMMON_NAME, name)]))
                   .issuer_name(issuer_name)
                   .public_key(key.public_key())
                   .serial_number(x509.random_serial_number())
                   .not_valid_before(now - datetime.timedelta(days=1))
                   .not_valid_after(now + datetime.timedelta(days=1))
                   .add_extension(x509.BasicConstraints(ca=ca, path_length=None),
                                  critical=True)
                   .add_extension(
                       x509.SubjectKeyIdentifier.from_public_key(
                           key.public_key()), critical=False)
                   .add_extension(
                       x509.AuthorityKeyIdentifier.from_issuer_public_key(
                           issuer_key.public_key()), critical=False))
        if ca:
            builder = builder.add_extension(x509.KeyUsage(
                digital_signature=False, content_commitment=False,
                key_encipherment=False, data_encipherment=False,
                key_agreement=False, key_cert_sign=True, crl_sign=True,
                encipher_only=False, decipher_only=False), critical=True)
        if san:
            builder = builder.add_extension(x509.SubjectAlternativeName(san),
                                            critical=False)
        return builder.sign(issuer_key, hashes.SHA256())

    def write(name, cert, key):
        with open(os.path.join(directory, name + ".crt"), "wb") as out:
            out.write(cert.public_bytes(serialization.Encoding.PEM))
        path = os.path.join(directory, name + ".key")
        with open(path, "wb") as out:
            out.write(key.private_bytes(serialization.Encoding.PEM,
                                        serialization.PrivateFormat.PKCS8,
                                        serialization.NoEncryption()))
        os.chmod(path, 0o600)

    ca_key = ec.generate_private_key(ec.SECP256R1())
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "test ca")])
    ca = issue("test ca", ca_name, ca_key, ca_key, ca=True)
    write("ca", ca, ca_key)
    server_key = ec.generate_private_key(ec.SECP256R1())
    write("server", issue("localhost", ca_name, ca_key, server_key, san=[
        x509.DNSName("localhost"),
        x509.IPAddress(__import__("ipaddress").ip_address("127.0.0.1"))]),
        server_key)
    for user in ("alice", "carol"):
        key = ec.generate_private_key(ec.SECP256R1())
        write(user, issue(user, ca_name, ca_key, key), key)
    return os.path.join(directory, "ca.crt")


def run(binary):
    failures = []
    faults = os.environ.get("SDB_FAULT_INJECTION", "1") != "0"

    def check(name, got, want):
        ok = got == want
        print(f"[{'OK' if ok else 'FAIL'}] {name} -> {got!r} (want {want!r})")
        if not ok:
            failures.append(name)

    pki = tempfile.mkdtemp(prefix="auth_pki_")
    sockdir = tempfile.mkdtemp(prefix="sa", dir="/tmp")
    ca = make_pki(pki)
    tls_context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    tls_context.load_cert_chain(os.path.join(pki, "server.crt"),
                                os.path.join(pki, "server.key"))
    directory = Directory(tls_context)
    issuer = Issuer()
    threading.Thread(target=issuer.serve_forever, daemon=True).start()
    try:
        ident = IdentServer("ident_user")
    except OSError as error:
        ident = None
        print(f"[FAIL] ident server needs 127.0.0.1:113: {error}")
        failures.append("ident server")

    srv = AuthServer(binary, sockdir, extra_args=[
        f"--tls_cert={pki}/server.crt", f"--tls_key={pki}/server.key",
        f"--tls_ca={ca}"], env=dict(os.environ, SSL_CERT_FILE=ca))
    srv.start()
    tcp = f"host=127.0.0.1 port={srv.port} dbname=postgres"
    local = f"host={sockdir} port={srv.port} dbname=postgres"

    def su(sql):
        result = psql(f"{tcp} user=postgres", sql)
        if result.returncode != 0:
            raise RuntimeError(f"{sql}: {result.stderr}")
        return result.stdout.strip()

    def login(conninfo, password=None, sql="SELECT system_user"):
        result = psql(conninfo, sql, password)
        return (result.stdout.strip() if result.returncode == 0
                else result.stderr.strip().splitlines()[-1])

    try:
        os_user = pwd.getpwuid(os.getuid()).pw_name
        su("CREATE ROLE alice LOGIN PASSWORD 'alice_db_pw'")
        su("CREATE ROLE carol LOGIN")
        maps = (f"local {os_user} alice\n"
                "ids ident_user alice\n"
                r"mail /^(.*)@example\.com$ \1")
        su(f"SET sdb_ident = '{maps}'")

        su("SET hba = 'local all all peer map=local'")
        check("peer, mapped", login(f"{local} user=alice"),
              f"peer:{os_user}")
        check("peer, unmapped", login(f"{local} user=carol"),
              'psql: error: connection to server on socket '
              f'"{sockdir}/.s.PGSQL.{srv.port}" failed: FATAL:  Peer '
              'authentication failed for user "carol"')

        if ident:
            su("SET hba = 'host all all 127.0.0.1/32 ident map=ids'")
            check("ident, mapped", login(f"{tcp} user=alice sslmode=disable"),
                  "ident:ident_user")
            check("ident, query names both ports",
                  ident.queries[-1].split(",")[1].strip(), str(srv.port))
            check("ident, unmapped",
                  login(f"{tcp} user=carol sslmode=disable").endswith(
                      'FATAL:  Ident authentication failed for user "carol"'),
                  True)
            check("http ident, mapped",
                  http_login(srv.http_port, "alice", "unused"),
                  (200, "ident:ident_user"))
            check("http ident, query names the HTTP port",
                  ident.queries[-1].split(",")[1].strip(), str(srv.http_port))
            check("http ident, unmapped",
                  http_login(srv.http_port, "carol", "unused")[0], 401)

        for name, options in (
            ("simple bind", 'ldapprefix="uid=" '
             'ldapsuffix=",ou=people,dc=example,dc=com"'),
            ("search+bind", 'ldapbasedn="dc=example,dc=com" '
             'ldapbinddn="cn=admin,dc=example,dc=com" '
             'ldapbindpasswd=admin_pw ldapsearchattribute=uid'),
            ("search filter", 'ldapbasedn="dc=example,dc=com" '
             'ldapsearchfilter="(|(uid=$username)(mail=$username))"'),
            ("url", '"ldapurl=ldap://localhost:{port}/dc=example,dc=com?uid'
             '?sub"'),
            ("starttls", 'ldaptls=1 ldapbasedn="dc=example,dc=com"'),
        ):
            options = options.replace("{port}", str(directory.port))
            server = "" if name == "url" else (
                f"ldapserver={'localhost' if name == 'starttls' else '127.0.0.1'}"
                f" ldapport={directory.port} ")
            su(f"SET hba = $$local all all ldap {server}{options}$$")
            check(f"ldap {name}, right password",
                  login(f"{local} user=alice", "alice_pw"),
                  "ldap:uid=alice,ou=people,dc=example,dc=com")
            check(f"ldap {name}, wrong password",
                  login(f"{local} user=alice", "nope").endswith(
                      'FATAL:  LDAP authentication failed for user "alice"'),
                  True)
        check("ldap starttls upgraded", directory.started_tls > 0, True)
        su("SET hba = $$local all all ldap ldapserver=localhost "
           f"ldapport={directory.port} ldaptls=1 ldapprefix=\"uid=\" "
           "ldapsuffix=\",ou=people,dc=example,dc=com\"$$")
        directory.inject = ldap_result(2, 0x61, 0)
        check("ldap starttls, plaintext reply injected before the handshake",
              login(f"{local} user=alice", "nope").endswith(
                  'FATAL:  LDAP authentication failed for user "alice"'),
              True)
        directory.inject = b""
        su("SET hba = $$host all all 127.0.0.1/32 ldap ldapserver=127.0.0.1 "
           f"ldapport={directory.port} ldapprefix=\"uid=\" "
           "ldapsuffix=\",ou=people,dc=example,dc=com\"$$")
        check("http ldap, right password",
              http_login(srv.http_port, "alice", "alice_pw"),
              (200, "ldap:uid=alice,ou=people,dc=example,dc=com"))
        check("http ldap, wrong password",
              http_login(srv.http_port, "alice", "nope")[0], 401)
        check("es ldap, the realm", es_authenticate(
            srv.http_ports[2],
            "Basic " + base64.b64encode(b"alice:alice_pw").decode()),
            (200, {"name": "ldap", "type": "ldap"}, "realm"))
        keep_alive = http.client.HTTPConnection("127.0.0.1", srv.http_port,
                                                timeout=30)
        try:
            http_login(srv.http_port, "alice", "alice_pw", keep_alive)
            binds = directory.binds
            su("CREATE TABLE kept_alive_ldap (x int)")
            check("http ldap, a table created meanwhile keeps the login",
                  (http_login(srv.http_port, "alice", "alice_pw",
                              keep_alive)[0], directory.binds - binds),
                  (200, 0))
            su("ALTER ROLE alice CONNECTION LIMIT 100")
            check("http ldap, a role change checks the login again",
                  (http_login(srv.http_port, "alice", "alice_pw",
                              keep_alive)[0], directory.binds > binds),
                  (200, True))
        finally:
            keep_alive.close()
            su("DROP TABLE IF EXISTS kept_alive_ldap")
            su("ALTER ROLE alice CONNECTION LIMIT -1")
        directory.unauthenticated = True
        check("http ldap, empty password to a server that takes "
              "unauthenticated binds",
              http_login(srv.http_port, "alice", "")[0], 401)
        directory.unauthenticated = False

        radius = RadiusServer(b"radius_secret", {"alice": b"alice_pw"})
        radius_rule = ("local all all radius radiusservers=127.0.0.1 "
                       f"radiussecrets=radius_secret radiusports={radius.port}")
        su(f"SET hba = '{radius_rule} radiusidentifiers=sdb'")
        check("radius, right password",
              login(f"{local} user=alice", "alice_pw"), "radius:alice")
        check("radius, request", radius.requests[-1], {
            "signed": True, "first": 80, "service": b"\0\0\0\x08",
            "identifier": "sdb"})
        check("radius, wrong password",
              login(f"{local} user=alice", "nope").endswith(
                  'FATAL:  RADIUS authentication failed for user "alice"'),
              True)
        check("radius, empty password", cleartext_login(
            f"{sockdir}/.s.PGSQL.{srv.port}", "alice", b""),
            "empty password returned by client")
        radius.signs = False
        check("radius, reply without Message-Authenticator",
              login(f"{local} user=alice", "alice_pw").endswith(
                  'FATAL:  RADIUS authentication failed for user "alice"'),
              True)
        radius.signs = True
        silent = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        silent.bind(("127.0.0.1", 0))
        su("SET hba = 'local all all radius "
           "radiusservers=\"127.0.0.1,127.0.0.1\" radiussecrets=radius_secret "
           f"radiusports=\"{silent.getsockname()[1]},{radius.port}\"'")
        check("radius, next server after a timeout",
              login(f"{local} user=alice", "alice_pw"), "radius:alice")
        check("radius, default identifier",
              radius.requests[-1]["identifier"], "postgresql")
        silent.close()
        su("SET hba = 'host all all 127.0.0.1/32 radius "
           "radiusservers=127.0.0.1 radiussecrets=radius_secret "
           f"radiusports={radius.port}'")
        sent = len(radius.requests)
        keep_alive = http.client.HTTPConnection("127.0.0.1", srv.http_port,
                                                timeout=30)
        try:
            check("http radius, right password",
                  http_login(srv.http_port, "alice", "alice_pw", keep_alive),
                  (200, "radius:alice"))
            check("http radius, the same header again",
                  http_login(srv.http_port, "alice", "alice_pw", keep_alive),
                  (200, "radius:alice"))
            check("http radius, another password on that connection",
                  http_login(srv.http_port, "alice", "nope", keep_alive)[0],
                  401)
            check("http radius, the first header once more",
                  http_login(srv.http_port, "alice", "alice_pw", keep_alive),
                  (200, "radius:alice"))
        finally:
            keep_alive.close()
        check("http radius, one request per header and connection",
              len(radius.requests) - sent, 2)
        check("http radius, empty password asks no server",
              (http_login(srv.http_port, "alice", "")[0],
               len(radius.requests) - sent), (401, 2))

        su(f"SET hba = 'host all all 127.0.0.1/32 oauth issuer={issuer.url} "
           "scope=\"openid db\" map=mail'")
        now = int(time.time())
        claims = {"iss": issuer.url, "sub": "alice@example.com",
                  "exp": now + 300, "scope": "openid db email"}
        check("oauth rs256", oauth_login(srv.port, "alice",
                                         "Bearer " + issuer.token(claims)),
              ("ok", b""))
        check("oauth es256", oauth_login(
            srv.port, "alice", "Bearer " + issuer.token(claims, "ec")),
            ("ok", b""))
        check("http oauth, the token as the password",
              http_login(srv.http_port, "alice", issuer.token(claims)),
              (200, "oauth:alice@example.com"))
        check("http oauth, another subject",
              http_login(srv.http_port, "alice", issuer.token(
                  dict(claims, sub="bob@example.com")))[0], 401)
        check("http oauth, a password instead of a token",
              http_login(srv.http_port, "alice", "alice_pw")[0], 401)
        failed = ("challenged", ({
            "status": "invalid_token",
            "openid-configuration":
                issuer.url + "/.well-known/openid-configuration",
            "scope": "openid db"},
            'OAuth bearer authentication failed for user "alice"'))
        check("oauth discovery", oauth_login(srv.port, "alice", ""), failed)
        check("oauth expired", oauth_login(srv.port, "alice", "Bearer " +
                                           issuer.token(dict(claims,
                                                             exp=now - 10))),
              failed)
        check("oauth missing scope", oauth_login(
            srv.port, "alice",
            "Bearer " + issuer.token(dict(claims, scope="openid"))), failed)
        check("oauth other subject", oauth_login(
            srv.port, "alice", "Bearer " + issuer.token(
                dict(claims, sub="bob@example.com"))), failed)
        check("oauth tampered", oauth_login(
            srv.port, "alice", "Bearer " + issuer.token(claims)[:-4] + "AAAA"),
            failed)
        check("oauth non-bearer scheme",
              oauth_login(srv.port, "alice", "Basic x")[0], "challenged")
        fetches = issuer.key_fetches
        for _ in range(5):
            oauth_login(srv.port, "alice",
                        "Bearer " + issuer.token(claims, kid="unknown"))
        check("oauth unknown key ids refetch keys at most once a minute",
              issuer.key_fetches - fetches <= 1, True)
        su(f"SET hba = 'host all all 127.0.0.1/32 oauth issuer={issuer.url} "
           "scope=\"openid db\" audience=db-api map=mail'")
        check("oauth audience in a list", oauth_login(
            srv.port, "alice", "Bearer " + issuer.token(
                dict(claims, aud=["other-api", "db-api"]))), ("ok", b""))
        check("oauth another audience", oauth_login(
            srv.port, "alice", "Bearer " + issuer.token(
                dict(claims, aud="other-api"))), failed)
        check("http oauth, the token alone as a bearer",
              bearer_login(srv.http_port, issuer.token(
                  dict(claims, aud="db-api"))),
              (200, "oauth:alice@example.com"))
        check("http oauth, a bearer whose subject maps to no role",
              bearer_login(srv.http_port, issuer.token(
                  dict(claims, aud="db-api", sub="eve@elsewhere.com")))[0],
              401)

        def unauthenticated(path, port=srv.http_port):
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
            try:
                conn.request("GET", path)
                response = conn.getresponse()
                return (response.status,
                        response.headers.get_all("WWW-Authenticate") or [],
                        response.read().decode())
            finally:
                conn.close()

        origin = f"http://127.0.0.1:{srv.http_port}"
        metadata = f"{origin}/.well-known/oauth-protected-resource"
        check("http oauth, a refusal says where to get a token",
              unauthenticated("/test/system_user")[:2],
              (401, ['Basic realm="serenedb"',
                     'Bearer realm="serenedb", scope="openid db", '
                     f'resource_metadata="{metadata}/test/system_user"']))
        status, _, body = unauthenticated(
            "/.well-known/oauth-protected-resource/test/system_user")
        check("http oauth, the protected resource metadata",
              (status, json.loads(body) if status == 200 else body),
              (200, {"resource": f"{origin}/test/system_user",
                     "authorization_servers": [issuer.url],
                     "scopes_supported": ["openid", "db"],
                     "bearer_methods_supported": ["header"]}))
        check("http oauth, no metadata for a longer well-known name",
              unauthenticated("/.well-known/oauth-protected-resourceX")[0],
              401)

        anonymous_port = srv.http_ports[1]
        su("SET hba = 'host all carol 127.0.0.1/32 trust\n"
           "host all all 127.0.0.1/32 scram-sha-256'")
        check("http anonymous, a listener with anonymous_role",
              unauthenticated("/test/system_user", anonymous_port)[::2],
              (200, "NULL"))
        check("http anonymous, a listener without it",
              unauthenticated("/test/system_user")[0], 401)
        su("SET hba = 'host all all 127.0.0.1/32 scram-sha-256'")
        check("http anonymous, a password rule for the anonymous role",
              unauthenticated("/test/system_user", anonymous_port)[0], 401)

        socket_path = f"{sockdir}/.s.PGSQL.{srv.port}"
        jwt_rule = (f"jwt map=mail jwt_jwks_url={issuer.url}/jwks "
                    f'jwt_issuers="https://other.example.com, {issuer.url}" '
                    "jwt_audiences=db-api")
        jwt_hba = (f"SET hba = 'local all all {jwt_rule}\n"
                   f"host all all 127.0.0.1/32 {jwt_rule}'")
        su(jwt_hba)
        jwt_claims = {"iss": issuer.url, "sub": "alice@example.com",
                      "aud": "db-api", "exp": now + 300}
        jwt = issuer.token(jwt_claims)
        check("jwt, the token as the password",
              login(f"{local} user=alice", jwt), "jwt:alice@example.com")
        check("jwt, the claims in request.jwt.claims",
              login(f"{local} user=alice", jwt,
                    "SELECT current_setting('request.jwt.claims')::json"
                    "->>'sub'"), "alice@example.com")
        check("jwt, request.jwt.claims cannot be set",
              psql(f"{local} user=alice", "SET request.jwt.claims = '{}'",
                   jwt).returncode != 0, True)
        check("jwt, request.jwt.claims cannot be set for a transaction",
              psql(f"{local} user=alice",
                   "SELECT set_config('request.jwt.claims', '{}', true)",
                   jwt).returncode != 0, True)
        check("jwt, RESET keeps the token's claims",
              login(f"{local} user=alice", jwt,
                    "RESET ALL; SELECT current_setting('request.jwt.claims')"
                    "::json->>'sub'").splitlines()[-1], "alice@example.com")
        check("password, request.jwt.claims is NULL until set",
              su("SELECT current_setting('request.jwt.claims', true) "
                 "IS NULL"), "t")
        check("password, request.jwt.claims can be set, as PostgREST does",
              su("SELECT set_config('request.jwt.claims', "
                 "'{\"sub\": \"web\"}', true)::json->>'sub'"), "web")
        check("jwt over tcp needs tls",
              psql(f"{tcp} user=alice sslmode=disable", "SELECT 1",
                   jwt).returncode != 0, True)
        check("jwt, another audience", cleartext_login(
            socket_path, "alice",
            issuer.token(dict(jwt_claims, aud="other-api")).encode()),
            'JWT authentication failed for user "alice"')
        check("jwt, another issuer", cleartext_login(
            socket_path, "alice",
            issuer.token(dict(jwt_claims, iss="https://evil.example.com"))
            .encode()), 'JWT authentication failed for user "alice"')
        for name, token in [
            ("a header that lists critical extensions",
             issuer.token(jwt_claims, crit=["exp"])),
            ("a key whose use is encryption",
             issuer.token(jwt_claims, kid="rsa-enc")),
            ("a key whose algorithm does not fit it",
             issuer.token(jwt_claims, kid="rsa-es")),
            ("a key for another algorithm than the token's",
             issuer.token(jwt_claims, kid="rsa-384")),
        ]:
            check(f"jwt, {name}",
                  cleartext_login(socket_path, "alice", token.encode()),
                  'JWT authentication failed for user "alice"')
        es256 = issuer.token(jwt_claims, kid="ec")
        check("jwt, an es256 token", login(f"{local} user=alice", es256),
              "jwt:alice@example.com")
        withdrawn = next(key for key in issuer.jwks["keys"]
                         if key["kid"] == "ec")
        issuer.jwks["keys"].remove(withdrawn)
        check("jwt, a withdrawn key while the key set lasts",
              login(f"{local} user=alice", es256), "jwt:alice@example.com")
        if faults:
            su("SET sdb_faults = 'key_set_lifetime_ends'")
            try:
                refused = 'JWT authentication failed for user "alice"'
                deadline = time.monotonic() + 10
                while (cleartext_login(socket_path, "alice", es256.encode())
                       != refused and time.monotonic() < deadline):
                    time.sleep(0.1)
                check("jwt, a withdrawn key once the expired key set is "
                      "fetched again",
                      cleartext_login(socket_path, "alice", es256.encode()),
                      refused)
                issuer.key_status = 404
                check("jwt, the last key set while the issuer fails",
                      login(f"{local} user=alice", jwt),
                      "jwt:alice@example.com")
                issuer.key_status = 503
                started = time.monotonic()
                check("jwt, the last key set while the issuer throttles",
                      login(f"{local} user=alice", jwt),
                      "jwt:alice@example.com")
                check("jwt, a throttling issuer does not hold up a login",
                      time.monotonic() - started < 1, True)
                issuer.key_status = 200
                issuer.stall()
                started = time.monotonic()
                check("jwt, the kept key set while the issuer stalls",
                      login(f"{local} user=alice", jwt),
                      "jwt:alice@example.com")
                check("jwt, a stalled issuer does not hold up a login",
                      time.monotonic() - started < 1, True)
                check("jwt, the expired key set is fetched in the background",
                      issuer.stalled.wait(10), True)
                for i in range(8):
                    su("SET hba = 'local all all jwt map=mail "
                       f"jwt_jwks_path={pki}/other{i}.json "
                       f"jwt_issuers={issuer.url} jwt_audiences=db-api'")
                    cleartext_login(socket_path, "alice", jwt.encode())
                su(jwt_hba)
                fetches = issuer.key_fetches
                issuer.resume()
                deadline = time.monotonic() + 10
                while (issuer.key_fetches == fetches
                       and time.monotonic() < deadline):
                    login(f"{local} user=alice", jwt)
                    time.sleep(0.1)
                check("jwt, a key set is fetched again after logins with "
                      "other key sets during its last fetch",
                      issuer.key_fetches > fetches, True)
            finally:
                issuer.resume()
                issuer.key_status = 200
                su("SET sdb_faults = '-key_set_lifetime_ends'")
        issuer.jwks["keys"].append(withdrawn)
        check("http jwt, the token as the password",
              http_login(srv.http_port, "alice", jwt),
              (200, "jwt:alice@example.com"))
        check("http jwt, the token alone as a bearer",
              bearer_login(srv.http_port, jwt), (200, "jwt:alice@example.com"))
        check("es jwt, the realm of a bearer",
              es_authenticate(srv.http_ports[2], f"Bearer {jwt}"),
              (200, {"name": "jwt", "type": "jwt"}, "token"))
        check("http jwt, an expired bearer",
              bearer_login(srv.http_port, issuer.token(
                  dict(jwt_claims, exp=now - 10)))[0], 401)
        check("http jwt, a bearer that expires past the clock's range",
              bearer_login(srv.http_port, issuer.token(
                  dict(jwt_claims, exp=1e300))), (200, "jwt:alice@example.com"))
        keep_alive = http.client.HTTPConnection("127.0.0.1", srv.http_port,
                                                timeout=30)
        try:
            short = issuer.token(dict(jwt_claims, exp=int(time.time()) + 2))
            check("http jwt, a kept-alive bearer before it expires",
                  bearer_login(srv.http_port, short, keep_alive),
                  (200, "jwt:alice@example.com"))
            time.sleep(3)
            check("http jwt, the same bearer once it has expired",
                  bearer_login(srv.http_port, short, keep_alive)[0], 401)
            check("http jwt, a kept-alive bearer through a user name map",
                  bearer_login(srv.http_port, jwt, keep_alive),
                  (200, "jwt:alice@example.com"))
            su(f"SET sdb_ident = '{maps.rsplit(chr(10), 1)[0]}'")
            check("http jwt, the same bearer once its map line is gone",
                  bearer_login(srv.http_port, jwt, keep_alive)[0], 401)
        finally:
            keep_alive.close()
            su(f"SET sdb_ident = '{maps}'")

        groups_rule = (f"jwt map=grp jwt_jwks_url={issuer.url}/jwks "
                       f"jwt_jwks_path={pki}/missing.json "
                       f"jwt_issuers={issuer.url} jwt_audiences=db-api "
                       "jwt_matching_claim_key=groups")
        su(f"SET sdb_ident = '{maps}\ngrp db-admins alice'")
        su(f"SET hba = 'local all all {groups_rule}\n"
           f"host all all 127.0.0.1/32 {groups_rule}'")
        groups = issuer.token(dict(jwt_claims, groups=["readers", "db-admins"]))
        check("jwt, an array claim, with the url of both key set options",
              login(f"{local} user=alice", groups), "jwt:db-admins")
        check("http jwt, an array claim as a bearer",
              bearer_login(srv.http_port, groups), (200, "jwt:db-admins"))
        check("jwt, an array claim with an entry that is not a string",
              login(f"{local} user=alice",
                    issuer.token(dict(jwt_claims, groups=[7, "db-admins"]))),
              "jwt:db-admins")
        check("jwt, an array claim no map line accepts", cleartext_login(
            socket_path, "alice",
            issuer.token(dict(jwt_claims, groups=["readers"])).encode()),
            'JWT authentication failed for user "alice"')
        su(f"SET sdb_ident = '{maps}'")

        for kind, rule, token in (
                ("jwt", jwt_rule, jwt),
                ("oauth", f"oauth issuer={issuer.url} "
                          "scope=\"openid db\" map=mail",
                 issuer.token(claims))):
            su(f"SET hba = 'host all all 127.0.0.1/32 {rule} "
               "password_method=scram-sha-256'")
            by_token = (200, f"{kind}:alice@example.com")
            refused = 'password authentication failed for user "alice"'
            check(f"{kind} by role, a role's password",
                  login(f"{tcp} user=alice", "alice_db_pw"),
                  "scram-sha-256:alice")
            check(f"{kind} by role, a wrong password",
                  login(f"{tcp} user=alice", "nope").endswith(refused), True)
            check(f"{kind} by role, a token of a role with a password",
                  login(f"{tcp} user=alice", token).endswith(refused), True)
            check(f"http {kind} by role, a role's password",
                  http_login(srv.http_port, "alice", "alice_db_pw"),
                  (200, "scram-sha-256:alice"))
            check(f"http {kind} by role, a token of a role with a password",
                  bearer_login(srv.http_port, token)[0], 401)
            su("ALTER ROLE alice VALID UNTIL '2000-01-01'")
            check(f"{kind} by role, an expired password",
                  login(f"{tcp} user=alice", "alice_db_pw").endswith(refused),
                  True)
            check(f"http {kind} by role, a token beside an expired password",
                  bearer_login(srv.http_port, token)[0], 401)
            su("ALTER ROLE alice PASSWORD NULL VALID UNTIL 'infinity'")
            check(f"{kind} by role, a token of a role without a password",
                  login(f"{tcp} user=alice", token) if kind == "jwt"
                  else oauth_login(srv.port, "alice", f"Bearer {token}"),
                  "jwt:alice@example.com" if kind == "jwt" else ("ok", b""))
            check(f"http {kind} by role, the password a role had",
                  http_login(srv.http_port, "alice", "alice_db_pw")[0], 401)
            keep_alive = http.client.HTTPConnection("127.0.0.1", srv.http_port,
                                                    timeout=30)
            try:
                check(f"http {kind} by role, a kept-alive bearer",
                      bearer_login(srv.http_port, token, keep_alive), by_token)
                su("ALTER ROLE alice PASSWORD 'alice_db_pw'")
                check(f"http {kind} by role, the same bearer once the role "
                      "has a password",
                      bearer_login(srv.http_port, token, keep_alive)[0], 401)
            finally:
                keep_alive.close()
        psql(f"{tcp} user=postgres", "SET password_encryption = 'md5'; "
             "ALTER ROLE alice PASSWORD 'alice_db_pw'")
        check("oauth by role, an md5 password",
              login(f"{tcp} user=alice", "alice_db_pw").endswith(refused), True)
        check("http oauth by role, a token beside an md5 password",
              bearer_login(srv.http_port, token)[0], 401)
        su("ALTER ROLE alice PASSWORD 'alice_db_pw'")

        su("CREATE ROLE staff")
        su(f"SET hba = 'host all +staff 127.0.0.1/32 {jwt_rule}\n"
           f"host all all 127.0.0.1/32 {jwt_rule} "
           "password_method=scram-sha-256'")
        carol = f"{tcp} user=carol sslmode=require"
        token = issuer.token(dict(jwt_claims, sub="carol@example.com"))
        check("jwt by role, a role gives itself a password",
              login(carol, token, "ALTER ROLE CURRENT_USER PASSWORD 'own_pw'"),
              "ALTER ROLE")
        check("jwt by role, the password a role gave itself",
              login(carol, "own_pw"), "scram-sha-256:carol")
        check("jwt by role, a token of a role that gave itself a password",
              login(carol, token).endswith(
                  'password authentication failed for user "carol"'), True)
        su("GRANT staff TO carol")
        check("jwt, a token of a role in a group that keeps to tokens",
              login(carol, token), "jwt:carol@example.com")
        check("jwt, a password of a role in a group that keeps to tokens",
              login(carol, "own_pw").endswith(
                  'JWT authentication failed for user "carol"'), True)
        check("jwt, a role cannot leave a group that keeps to tokens",
              login(carol, token, "REVOKE staff FROM CURRENT_USER"),
              'DETAIL:  Only roles with the ADMIN option on role "staff" may '
              'revoke this role.')
        su("REVOKE staff FROM carol")
        check("jwt by role, a role clears its own password",
              login(carol, "own_pw", "ALTER ROLE CURRENT_USER PASSWORD NULL"),
              "ALTER ROLE")
        check("jwt by role, a token of a role that cleared its password",
              login(carol, token), "jwt:carol@example.com")
        su("DROP ROLE staff")

        secret = os.urandom(32)
        keys = os.path.join(pki, "jwks.json")
        with open(keys, "w") as out:
            json.dump({"keys": [7, {"kty": 7}, {"kty": "oct", "kid": 7, "k": 7},
                                {"kty": "oct", "kid": "hs",
                                 "k": b64url(secret)}]}, out)
        key_file_rule = (f"jwt map=mail jwt_jwks_path={keys} "
                         f"jwt_issuers={issuer.url}")
        su(f"SET hba = 'local all all {key_file_rule} jwt_audiences=db-api'")
        check("jwt, hs256 with a secret from a key file that also holds "
              "entries that are no keys",
              login(f"{local} user=alice",
                    hs256_token(jwt_claims, secret, "hs")),
              "jwt:alice@example.com")
        check("jwt, a claim named identity is not the identity",
              login(f"{local} user=alice",
                    hs256_token(dict(jwt_claims, identity="bob@example.com"),
                                secret, "hs")),
              "jwt:alice@example.com")
        check("jwt, a key id that is not a string names no key",
              login(f"{local} user=alice", hs256_token(jwt_claims, secret, 7)),
              "jwt:alice@example.com")
        check("jwt, an audience list with an entry that is not a string",
              login(f"{local} user=alice",
                    hs256_token(dict(jwt_claims, aud=[7, "db-api"]), secret,
                                "hs")),
              "jwt:alice@example.com")
        su(f"SET hba = 'local all all {key_file_rule} "
           "jwt_audiences=alice@example.com jwt_matching_claim_key=aud'")
        check("jwt, an identity claim that is also the audience",
              login(f"{local} user=alice",
                    hs256_token(dict(jwt_claims, aud="alice@example.com"),
                                secret, "hs")),
              "jwt:alice@example.com")
        su(f"SET hba = 'local all all {key_file_rule} jwt_audiences=db-api'")
        rotated = os.urandom(32)
        with open(keys, "w") as out:
            json.dump({"keys": [{"kty": "oct", "kid": "hs",
                                 "k": b64url(rotated)}]}, out)
        su("SELECT pg_reload_conf()")
        check("jwt, a secret replaced in the key file",
              login(f"{local} user=alice",
                    hs256_token(jwt_claims, rotated, "hs")),
              "jwt:alice@example.com")
        check("jwt, the secret the key file no longer holds", cleartext_login(
            socket_path, "alice", hs256_token(jwt_claims, secret, "hs")
            .encode()), 'JWT authentication failed for user "alice"')
        shutil.copy(keys, os.path.join(srv.datadir, "relative_jwks.json"))
        su("SET hba = 'local all all jwt map=mail "
           f"jwt_jwks_path=relative_jwks.json jwt_issuers={issuer.url} "
           "jwt_audiences=db-api'")
        check("jwt, a key file named relative to the rules file",
              login(f"{local} user=alice",
                    hs256_token(jwt_claims, rotated, "hs")),
              "jwt:alice@example.com")
        issuer.jwks["keys"].append({"kty": "oct", "kid": "hs",
                                    "k": b64url(secret)})
        su(f"SET hba = 'local all all {jwt_rule}'")
        check("jwt, no secrets from a key set url", cleartext_login(
            socket_path, "alice",
            hs256_token(dict(jwt_claims, exp=now + 301), secret, "hs")
            .encode()), 'JWT authentication failed for user "alice"')
        issuer.jwks["keys"].pop()
        refused = psql(f"{local} user=postgres",
                       "SET hba = 'local all all jwt jwt_issuers=x "
                       "jwt_audiences=y'")
        check("jwt, a rule without a key set",
              'requires argument "jwt_jwks_url" or "jwt_jwks_path" to be set'
              in refused.stderr, True)

        def tls(user, cert):
            return (f"{tcp} user={user} sslmode=verify-ca sslrootcert={ca} "
                    f"sslcert={pki}/{cert}.crt sslkey={pki}/{cert}.key")

        su("SET hba = 'hostssl all all 127.0.0.1/32 cert'")
        check("cert, own certificate", login(tls("alice", "alice")),
              "cert:CN=alice")

        def https_get(cert=None, authorization=None):
            context = ssl.create_default_context(cafile=ca)
            if cert is not None:
                context.load_cert_chain(f"{pki}/{cert}.crt",
                                        f"{pki}/{cert}.key")
            conn = http.client.HTTPSConnection(
                "localhost", srv.https_port, context=context, timeout=30)
            headers = {} if authorization is None else {
                "Authorization": authorization}
            try:
                conn.request("GET", "/test/system_user", headers=headers)
                response = conn.getresponse()
                return response.status, response.read().decode()
            finally:
                conn.close()

        check("https cert, the certificate alone", https_get("alice"),
              (200, "cert:CN=alice"))
        check("https cert, no certificate and no header", https_get()[0], 401)
        check("https cert, the header names another role",
              https_get("alice", "Basic " + base64.b64encode(
                  b"carol:").decode())[0], 401)
        context = ssl.create_default_context(cafile=ca)
        context.load_cert_chain(f"{pki}/alice.crt", f"{pki}/alice.key")
        es = http.client.HTTPSConnection(
            "localhost", srv.es_https_port, context=context, timeout=30)
        try:
            es.request("GET", "/_security/_authenticate")
            check("es cert, the realm of a certificate",
                  es_realm(es.getresponse()),
                  (200, {"name": "cert", "type": "pki"}, "realm"))
        finally:
            es.close()

        def https_via_proxy(source):
            context = ssl.create_default_context(cafile=ca)
            context.load_cert_chain(f"{pki}/alice.crt", f"{pki}/alice.key")
            raw = socket.create_connection(("127.0.0.1", srv.https_port),
                                           timeout=30)
            raw.sendall(f"PROXY TCP4 {source} 127.0.0.1 40000 "
                        f"{srv.https_port}\r\n".encode())
            with context.wrap_socket(raw, server_hostname="localhost") as tls:
                tls.sendall(b"GET /test/system_user HTTP/1.1\r\n"
                            b"Host: localhost\r\nConnection: close\r\n\r\n")
                reply = b""
                while chunk := tls.recv(4096):
                    reply += chunk
            return reply.split(b"\r\n", 1)[0].split(b" ")[1].decode()

        su("SET hba = 'hostssl all all 203.0.113.7/32 reject\n"
           "hostssl all all 127.0.0.1/32 cert'")
        check("https proxy, the rule of the address the header names",
              https_via_proxy("203.0.113.7"), "401")
        check("https proxy, a header naming the proxy itself",
              https_via_proxy("127.0.0.1"), "200")
        su("SET hba = 'hostssl all all 127.0.0.1/32 cert'")
        check("cert, another certificate",
              login(tls("alice", "carol")).endswith(
                  'FATAL:  certificate authentication failed for user '
                  '"alice"'), True)
        check("cert, no certificate",
              login(f"{tcp} user=alice sslmode=require").endswith(
                  "FATAL:  connection requires a valid client certificate"),
              True)
        check("cert, no TLS",
              login(f"{tcp} user=alice sslmode=disable").endswith(
                  'FATAL:  no pg_hba.conf entry for host "127.0.0.1", user '
                  '"alice", database "postgres", no encryption'), True)
        with open(os.path.join(pki, "alice.crt"), "rb") as pem:
            serial = x509.load_pem_x509_certificate(pem.read()).serial_number
        check("pg_stat_ssl", login(
            tls("alice", "alice"), sql="SELECT ssl, client_dn, issuer_dn, "
            "client_serial FROM pg_stat_ssl WHERE pid = pg_backend_pid()"),
            f"t|/CN=alice|/CN=test ca|{serial}")

        su("SET hba = 'hostssl all all 127.0.0.1/32 scram-sha-256 "
           "clientcert=verify-full'")
        check("verify-full, matching CN",
              login(tls("alice", "alice"), "alice_db_pw"),
              "scram-sha-256:alice")
        check("verify-full, other CN",
              login(tls("alice", "carol"), "alice_db_pw").endswith(
                  'FATAL:  password authentication failed for user "alice"'),
              True)
        su("RESET hba")
        check("unix socket connection info", login(
            f"{local} user=postgres",
            sql="SELECT inet_client_addr() IS NULL AND inet_client_port() IS "
            "NULL AND inet_server_addr() IS NULL AND inet_server_port() IS "
            "NULL, client_addr IS NULL, client_port FROM pg_stat_activity "
            "WHERE pid = pg_backend_pid()"), "t|t|-1")
        if faults:
            su(f"SET hba = 'local all all {jwt_rule}'")
            su("SET sdb_faults = 'key_set_lifetime_ends'")
            issuer.stall()
            check("jwt, a login while the key set refresh stalls",
                  login(f"{local} user=alice", jwt), "jwt:alice@example.com")
            check("jwt, the key set refresh stalls at the issuer",
                  issuer.stalled.wait(10), True)
            started = time.monotonic()
            code = srv.graceful_stop(timeout=60)
            check("a stop ends a stalled key set refresh",
                  (code, time.monotonic() - started < 10), (0, True))
    finally:
        issuer.resume()
        srv.stop()
        issuer.shutdown()
        shutil.rmtree(pki, ignore_errors=True)
        shutil.rmtree(sockdir, ignore_errors=True)
    if failures:
        print(f"\nFAILED: {', '.join(failures)}")
        return 1
    print("\nAll client authentication cases passed.")
    return 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--serened", default="./build/bin/serened",
                    help="path to the serened binary")
    args = ap.parse_args()
    if not os.path.exists(args.serened):
        sys.exit(f"serened not found: {args.serened}")
    sys.exit(run(args.serened))
