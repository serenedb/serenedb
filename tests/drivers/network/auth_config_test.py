#!/usr/bin/env python3
"""auth_config_test

Runnable standalone:
    python3 tests/drivers/network/auth_config_test.py --serened ./build/bin/serened
"""

import argparse
import os
import shutil
import sys
import tempfile

import psycopg

sys.path.insert(0, os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "harness"))

from serened import Serened  # noqa: E402


def run(binary):
    failures = []

    def check(name, got, want):
        ok = got == want
        print(f"[{'OK' if ok else 'FAIL'}] {name} -> {got!r} (want {want!r})")
        if not ok:
            failures.append(name)

    srv = Serened(binary, prefix="auth_config_")
    srv.start()

    def connect(user="postgres", **options):
        return psycopg.connect(srv.dsn(user=user), autocommit=True, **options)

    def refusal(user):
        try:
            connect(user).close()
            return "connected"
        except psycopg.OperationalError as error:
            return str(error).strip().splitlines()[-1].split("FATAL:  ")[-1]

    def write(path, text):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w") as out:
            out.write(text)

    admin = connect()
    sql = admin.execute
    try:
        for role in ("worker1", "worker2", "worker3", "h1", "h2", "h3", "h4"):
            sql(f"CREATE ROLE {role} LOGIN")

        with connect(application_name="first_app") as conn:
            check("activity over tcp", conn.execute(
                "SELECT application_name, host(client_addr), "
                "client_port = inet_client_port(), "
                "host(inet_server_addr()), inet_server_port(), "
                "(SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()) "
                "FROM pg_stat_activity WHERE pid = pg_backend_pid()")
                .fetchone(),
                ("first_app", "127.0.0.1", True, "127.0.0.1", srv.port,
                 False))
            conn.execute("SET application_name = 'second_app'")
            check("application_name follows SET", conn.execute(
                "SELECT application_name FROM pg_stat_activity "
                "WHERE pid = pg_backend_pid()").fetchone()[0], "second_app")
        check("pg_stat_gssapi", sql(
            "SELECT gss_authenticated, encrypted FROM pg_stat_gssapi "
            "WHERE pid = pg_backend_pid()").fetchone(), (False, False))

        sql("SET hba = 'host all h1 localhost trust\n"
            "host all h2 samehost trust\n"
            "host all h3 samenet trust\n"
            "host all h4 .example.invalid trust'")
        check("hostname rule", refusal("h1"), "connected")
        with connect("h1") as conn:
            check("client_hostname", conn.execute(
                "SELECT client_hostname FROM pg_stat_activity "
                "WHERE pid = pg_backend_pid()").fetchone()[0], "localhost")
        check("samehost rule", refusal("h2"), "connected")
        check("samenet rule", refusal("h3"), "connected")
        check("hostname suffix rule", refusal("h4"),
              'no pg_hba.conf entry for host "127.0.0.1", user "h4", '
              'database "postgres", no encryption')

        hba = os.path.join(srv.datadir, "pg_hba.conf")
        write(os.path.join(srv.datadir, "hba.d", "10-workers.conf"),
              "host all @workers 127.0.0.1/32 trust\n")
        write(os.path.join(srv.datadir, "hba.d", "workers"),
              "worker1\nworker2\n")
        write(hba, "include_dir hba.d\nhost all all 127.0.0.1/32 reject\n")
        check("pg_reload_conf", sql("SELECT pg_reload_conf()").fetchone()[0],
              True)
        check("included rule", refusal("worker1"), "connected")
        check("main file rule", refusal("worker3"),
              'pg_hba.conf rejects connection for host "127.0.0.1", user '
              '"worker3", database "postgres", no encryption')
        check("pg_hba_file_rules files", sql(
            "SELECT array_agg(regexp_replace(file_name, '.*/', '') "
            "ORDER BY rule_number) FROM pg_hba_file_rules "
            "WHERE line_number IS NOT NULL").fetchone()[0],
            ["10-workers.conf", "pg_hba.conf"])
        check("SHOW hba after reload", sql("SHOW hba").fetchone()[0],
              "include_dir hba.d\nhost all all 127.0.0.1/32 reject\n")

        write(hba, "host all all 127.0.0.1/32 bogus\n")
        cursor = admin.cursor()
        notices = []
        admin.add_notice_handler(lambda notice: notices.append(
            notice.message_primary))
        check("broken file reload", cursor.execute(
            "SELECT pg_reload_conf()").fetchone()[0], True)
        check("broken file warning", notices, [
            f"hba config file '{hba}': line 1: invalid authentication "
            'method "bogus"'])
        check("old rules kept", refusal("worker1"), "connected")

        write(os.path.join(srv.datadir, "pg_ident.conf"),
              "office alice worker1\n" r"office /^(.*)@corp$ \1" "\n")
        sql("SELECT pg_reload_conf()")
        check("pg_ident_file_mappings", sql(
            "SELECT map_number, map_name, sys_name, pg_username "
            "FROM pg_ident_file_mappings ORDER BY map_number").fetchall(),
            [(1, "office", "alice", "worker1"),
             (2, "office", "/^(.*)@corp$", "\\1")])

        with open(os.path.join(srv.datadir, "pg_ident.conf"), "wb") as out:
            out.write("# Zugang für Müller\noffice müller worker1\n"
                      .encode("latin-1"))
        with open(hba, "wb") as out:
            out.write("# für Müller\ninclude_dir hba.d\n".encode("latin-1"))
        check("latin-1 reload", sql("SELECT pg_reload_conf()").fetchone()[0],
              True)
        check("latin-1 SHOW hba", sql("SHOW hba").fetchone()[0],
              "# für Müller\ninclude_dir hba.d\n")
        check("latin-1 mappings", sql(
            "SELECT map_name, sys_name, pg_username "
            "FROM pg_ident_file_mappings ORDER BY map_number").fetchall(),
            [("office", "müller", "worker1")])
        admin.close()
        srv.restart()
        admin = connect()
        sql = admin.execute
        check("latin-1 restart", sql(
            "SELECT (SELECT count(*) FROM pg_ident_file_mappings), "
            "(SELECT count(*) FROM pg_hba_file_rules "
            "WHERE line_number IS NOT NULL)").fetchone(), (1, 1))

        sql('CREATE ROLE "müller" LOGIN')
        with open(hba, "wb") as out:
            out.write("host all müller 127.0.0.1/32 trust\n"
                      "include_dir hba.d\n".encode("latin-1"))
        sql("SELECT pg_reload_conf()")
        check("latin-1 rule matches", refusal("müller"), "connected")

        with open(hba, "wb") as out:
            out.write("host all müller 127.0.0.1/32 reject\n".encode()
                      + "# Zugang für Müller gesperrt\n".encode("latin-1")
                      + b"host all all 127.0.0.1/32 trust\n")
        sql("SELECT pg_reload_conf()")
        check("mixed file user", sql(
            "SELECT user_name FROM pg_hba_file_rules "
            "WHERE auth_method = 'reject'").fetchall(), [(["müller"],)])
        check("mixed file rejects", refusal("müller") == "connected", False)

        latin = os.path.join(os.path.dirname(hba), "latin.d")
        os.makedirs(latin)
        with open(os.path.join(os.fsencode(latin), "für.conf".encode(
                "latin-1")), "w") as out:
            out.write("host all all 127.0.0.1/32 trust\n")
        write(hba, "include_dir latin.d\n")
        sql("SELECT pg_reload_conf()")
        check("latin-1 file name", sql(
            "SELECT file_name FROM pg_hba_file_rules "
            "WHERE line_number IS NOT NULL").fetchall(),
            [(os.path.join(latin, "für.conf"),)])

        def write_bytes(name, text, encoding="latin-1"):
            path = os.path.join(os.fsencode(srv.datadir),
                                name.encode(encoding))
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "wb") as out:
                out.write(text)

        write_bytes("spärre.conf",
                    "host all müller 127.0.0.1/32 reject\n".encode("latin-1"))
        write_bytes("zugänge/10.conf",
                    "host all @länder.txt 127.0.0.1/32 reject\n"
                    .encode("latin-1"))
        write_bytes("zugänge/länder.txt", b"h1, h2")
        write_bytes("größe.conf", b"host all h3 127.0.0.1/32 reject\n", "utf-8")
        for include in ("include", "include_if_exists"):
            write_bytes("pg_hba.conf",
                        f"{include} spärre.conf\ninclude_dir zugänge\n"
                        .encode("latin-1")
                        + f"{include} größe.conf\n".encode()
                        + b"host all all 127.0.0.1/32 trust\n")
            sql("SELECT pg_reload_conf()")
            check(f"latin-1 names in the text, {include}", sql(
                "SELECT file_name, user_name FROM pg_hba_file_rules "
                "WHERE auth_method = 'reject' ORDER BY rule_number")
                .fetchall(),
                [(os.path.join(srv.datadir, "spärre.conf"), ["müller"]),
                 (os.path.join(srv.datadir, "zugänge/10.conf"), ["h1", "h2"]),
                 (os.path.join(srv.datadir, "größe.conf"), ["h3"])])
        check("latin-1 names, the rules hold", [
            refusal(user) == "connected"
            for user in ("müller", "h1", "h2", "h3", "h4")],
            [False, False, False, False, True])

        write_bytes("zuordnung_ü.conf", b"office bob worker2\n")
        write_bytes("pg_ident.conf",
                    "include zuordnung_ü.conf\n".encode("latin-1"))
        sql("SELECT pg_reload_conf()")
        check("latin-1 name in pg_ident.conf", sql(
            "SELECT file_name, sys_name FROM pg_ident_file_mappings")
            .fetchall(),
            [(os.path.join(srv.datadir, "zuordnung_ü.conf"), "bob")])
        write(hba, "host all all 127.0.0.1/32 trust\n")
        sql("SELECT pg_reload_conf()")

        with connect("worker1") as conn:
            check("pg_reload_conf needs superuser", conn.execute(
                "SELECT has_function_privilege('pg_reload_conf()', "
                "'EXECUTE')").fetchone()[0], False)

        sql("RESET hba")
        sql("RESET sdb_ident")
    finally:
        admin.close()
        srv.stop()

    base = tempfile.mkdtemp(prefix="auth_config_dir_")
    root = os.path.join(os.fsencode(base), "règles".encode("latin-1"))
    os.makedirs(root)
    for name, text in ((b"pg_hba.conf", b"host all nobody 127.0.0.1/32 reject\n"
                                        b"include_if_exists missing.conf\n"
                                        b"include extra.conf\n"),
                       (b"extra.conf", b"include more.conf\n"),
                       (b"more.conf", b"host all all 127.0.0.1/32 trust\n")):
        with open(os.path.join(root, name), "wb") as out:
            out.write(text)
    hba_file = os.fsdecode(os.path.join(root, b"pg_hba.conf"))
    srv = Serened(binary, prefix="auth_config_latin_",
                  extra_args=[f"--hba_config={hba_file}"],
                  log_path=os.path.join(base, "serened.log"))
    srv.start()
    try:
        with connect() as conn:
            shown = os.path.join(base, "règles")
            check("latin-1 directory", conn.execute(
                "SELECT file_name, line_number FROM pg_hba_file_rules "
                "WHERE line_number IS NOT NULL ORDER BY rule_number")
                .fetchall(),
                [(os.path.join(shown, "pg_hba.conf"), 1),
                 (os.path.join(shown, "more.conf"), 1)])
            check("latin-1 log", os.path.join(shown, "missing.conf")
                  in srv.log.tail(0), True)
            check("latin-1 directory reload", conn.execute(
                "SELECT pg_reload_conf()").fetchone()[0], True)

            notices = []
            conn.add_notice_handler(
                lambda notice: notices.append(notice.message_primary))
            with open(os.path.join(root, b"extra.conf"), "wb") as out:
                out.write(b"include absent.conf\n")
            conn.execute("SELECT pg_reload_conf()")
            main = os.path.join(shown, "pg_hba.conf")
            check("latin-1 include error", notices, [
                f"hba config file '{main}': line 1 of configuration file "
                f'"{os.path.join(shown, "extra.conf")}": could not open file '
                f'"{os.path.join(shown, "absent.conf")}": '
                "No such file or directory"])
            try:
                conn.execute("SET hba = 'include absent.conf'")
                refused = None
            except psycopg.Error as error:
                refused = error.diag.message_primary
            check("latin-1 set error", refused,
                  "invalid hba ruleset: line 1: could not open file "
                  f'"{os.path.join(shown, "absent.conf")}": '
                  "No such file or directory")

            notices.clear()
            os.remove(os.path.join(root, b"pg_hba.conf"))
            os.symlink(b"pg_hba.conf", os.path.join(root, b"pg_hba.conf"))
            conn.execute("SELECT pg_reload_conf()")
            repaired = os.path.join(base, "r\N{REPLACEMENT CHARACTER}gles",
                                    "pg_hba.conf")
            check("latin-1 read error", notices, [
                f"hba config file '{main}' could not be read: Cannot open "
                f'file "{repaired}": Too many levels of symbolic links'])
    finally:
        srv.stop()
        shutil.rmtree(base)
    if failures:
        print(f"\nFAILED: {', '.join(failures)}")
        return 1
    print("\nAll auth config cases passed.")
    return 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--serened", default="./build/bin/serened",
                    help="path to the serened binary")
    args = ap.parse_args()
    if not os.path.exists(args.serened):
        sys.exit(f"serened not found: {args.serened}")
    sys.exit(run(args.serened))
