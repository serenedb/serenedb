from catalog_pushdown import SERVER, SERVER_NAMES, check, relations
from sqllogic_gen import Test


def main():
    t = Test("pg_foreign_server, compared as catalog_pushdown compares the catalogs every "
             "database of the server shares, on a server of this file's own.")
    t.control("substitution on")
    t.statement("DROP SERVER IF EXISTS spd_srv")
    t.statement("CREATE SERVER spd_srv FOREIGN DATA WRAPPER postgres_fdw\n"
                "  OPTIONS (host '${PGHOST}', port '${PGPORT}', database 'postgres', user '${PGUSER}')")
    for name, source, columns in relations():
        if name in SERVER:
            check(t, name, source, columns, [], SERVER_NAMES)
    t.statement("DROP SERVER spd_srv")
    t.write()


if __name__ == "__main__":
    main()
