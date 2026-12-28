#!/usr/bin/env python3
"""Generate SereneDB's system-table code and tests.

Everything SereneDB copies from PostgreSQL is generated here, never edited by
hand, from the PostgreSQL source in third_party/postgres:

  src/include/catalog/*.h, *.dat   the bootstrap catalogs, which genbki.pl
                                   turns into postgres.bki: catalog rows,
                                   table shapes, index keys
  src/backend/catalog/*.sql        what initdb creates after bootstrap:
                                   views, information_schema, privileges
  src/backend/catalog/sql_features.txt
                                   information_schema.sql_features
  src/bin/initdb/initdb.c          the privileges initdb sets itself
  src/include/parser/kwlist.h      keywords
  src/backend/catalog/objectaddress.c
                                   the object classes pg_describe_object,
                                   pg_identify_object and pg_get_acl accept
  src/include/catalog/pg_control.h, catversion.h
                                   the control file pg_basebackup copies and
                                   backup tools read
  src/include/nodes/parsenodes.h, src/include/utils/acl.h,
  src/backend/utils/adt/acl.c      the privileges, their letters and names,
                                   and what each object type's owner and
                                   PUBLIC hold by default
  src/backend/catalog/aclchk.c     the noun a permission error names each
                                   object type with
  meson.build                      the version server_version and PG_VERSION
                                   report
  src/timezone/tznames/Default     the time zone abbreviations date and time
                                   input reads

PostgreSQL numbers the objects initdb creates while it runs, so the source
holds no OIDs for them; they are numbered here in the order the SQL files
create them, from FirstUnpinnedObjectId.

SereneDB's own choices live in scripts/pg_catalog/config.py (which PostgreSQL
objects SereneDB names), in server/catalog/types/mapping.cpp (which PostgreSQL
types SereneDB supports), in server/pg/catalog/tables/<schema>/<table>.cpp (which
views are tables), in server/pg/catalog/table_functions/pg_catalog/<name>.cpp
(the set-returning functions behind PostgreSQL views), in
server/pg/catalog/views/<schema>/<view>.cpp (view bodies SereneDB writes) and
in scripts/pg_catalog/privileges.py (which PostgreSQL object type each kind of
object is, on which level SereneDB keeps it, and what each predefined role
allows).
Those outputs live in third_party/postgres-cmake, at the paths that the code
including them spells: server/pg/catalog/generated/*.gen.inc,
iresearch/pg/catalog/generated/*.gen.inc, server/catalog/privileges.hpp and
iresearch/common/enums/role_capability.hpp.

Three outputs come from this repository alone and stay in
server/pg/catalog/generated: registry.gen.inc, which registers each file in
server/pg/catalog/tables, table_functions and views, and
table_declarations.gen.inc and view_declarations.gen.inc, which declare what
those files define. docs/reference/postgresql-compatibility/data-types.md
must list every PostgreSQL type. --check verifies every output is current
without writing anything; without the third_party/postgres submodule it checks
only those three, and not whether the type page lists every PostgreSQL type.

third_party/postgres-cmake/generated_from names the PostgreSQL commit the
outputs come from, and --check fails while the submodule points elsewhere, with
or without its checkout. The submodule is upstream PostgreSQL and is not
checked out by default: `git submodule update --init --checkout
third_party/postgres` fetches it.
"""

import argparse
import os
import sys

import generated_from
from pg_catalog import (builtins, claims, control, functions, privileges,
                        relations, roles, source, time_zones, views)
from pg_catalog.common import PG_OUTPUT_DIR, REPO_ROOT, write
from pg_catalog.generator import Generator

SUBMODULE = 'third_party/postgres'
STAMP = os.path.join(PG_OUTPUT_DIR, 'generated_from')


def outputs():
    out = relations.registry()
    if source.available():
        gen = Generator()
        claims.check_types(gen)
        constants, types = builtins.generate(gen)
        qualified = {oid: f'irs::pg::{name}' for oid, name in constants.items()}
        relations.generate(gen, qualified, types)
        functions.generate(gen, qualified, types, views.generate(gen))
        roles.generate(gen)
        privileges.generate(gen)
        control.generate(gen)
        time_zones.generate(gen)
        out.update(gen.outputs)
    return out


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument('--check', action='store_true',
                        help='fail if an output is stale')
    args = parser.parse_args()
    if not args.check and not source.available():
        parser.error('third_party/postgres has no catalog sources; run '
                     'git submodule update --init --checkout '
                     'third_party/postgres')
    texts = outputs()
    if args.check:
        stale = [path for path, text in texts.items()
                 if not os.path.exists(path) or open(path).read() != text]
        for path in stale:
            print(f'{os.path.relpath(path, REPO_ROOT)} is stale; rerun '
                  f'scripts/generate_pg_catalog.py', file=sys.stderr)
        moved = generated_from.check(STAMP, SUBMODULE,
                                     'scripts/generate_pg_catalog.py')
        return 1 if stale or moved else 0
    for path, text in texts.items():
        write(path, text)
    generated_from.write(STAMP, SUBMODULE)
    return 0


if __name__ == '__main__':
    sys.exit(main())
