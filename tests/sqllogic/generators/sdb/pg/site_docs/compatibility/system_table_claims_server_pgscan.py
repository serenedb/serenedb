from sqllogic_gen import Test
from system_table_claims import SERVER, claims


def main():
    t = Test("Claims made by docs/compatibility/system-table-compatibility.md about the "
             "relations a foreign server fills: each one documented as supported returns rows "
             "once a server exists.")
    t.control("substitution on")
    t.statement("DROP SERVER IF EXISTS stc_srv")
    t.statement("CREATE SERVER stc_srv FOREIGN DATA WRAPPER postgres_fdw\n"
                "  OPTIONS (host '${PGHOST}', port '${PGPORT}', database 'postgres', user '${PGUSER}')")
    for _, schema, name, mark in claims.parse(claims.DOCS):
        if mark == "🟢" and name in SERVER:
            t.query(f'SELECT count(*) > 0 AS populated FROM {schema}."{name}"', ["populated"], [["t"]])
    t.statement("DROP SERVER stc_srv")
    t.write()


if __name__ == "__main__":
    main()
