import os
import re

from .common import CATALOG_DIR, camel, cpp_str

PG_FOLDERS = ('pg_catalog', 'information_schema')
SDB_FOLDER = 'sdb'


def relation_constant(schema, name):
    return ('kInfo' if schema == 'information_schema' else 'k') + camel(name)


def files(schema, kind):
    return [file.removesuffix('.cpp') for file in
            sorted(os.listdir(os.path.join(CATALOG_DIR, schema, kind)))
            if file.endswith('.cpp')]


def table_files():
    return [(schema, name) for schema in PG_FOLDERS
            for name in files(schema, 'tables')]


def view_files():
    return [(schema, name) for schema in PG_FOLDERS
            for name in files(schema, 'views')]


def function_files():
    return [(schema, name) for schema in PG_FOLDERS
            for name in files(schema, 'functions')
            if defines_table(schema, name)]


def defines_table(schema, name):
    with open(os.path.join(CATALOG_DIR, schema, 'functions',
                           f'{name}.cpp')) as source:
        return re.search(rf'\bSystemTable g{relation_constant(schema, name)[1:]}'
                         r'\b', source.read())


def sdb_constants(kind):
    return sorted(relation_constant(
        'pg_catalog', name if name.startswith('pg_') else f'sdb_{name}')
        for name in files(SDB_FOLDER, kind))


def outputs():
    tables = sorted([relation_constant(schema, name)[1:]
                     for schema, name in table_files()] +
                    [const[1:] for const in sdb_constants('tables')])
    functions = sorted(relation_constant(schema, name)[1:]
                       for schema, name in function_files())
    views = sorted((relation_constant(schema, name), schema, name)
                   for schema, name in view_files())
    sdb_views = sdb_constants('views')
    return {
        'table_declarations.gen.inc':
            [f'extern const SystemTable g{name};'
             for name in tables + functions],
        'view_declarations.gen.inc':
            [f'extern const std::string_view {const};'
             for const, _, _ in views] +
            [f'extern const SystemView {const};' for const in sdb_views],
        'registry.gen.inc':
            ['constexpr const SystemTable* kSystemTables[] = {'] +
            [f'  &g{name},' for name in tables] + ['};'] +
            ['constexpr const SystemTable* kSystemTableFunctions[] = {'] +
            [f'  &g{name},' for name in functions] + ['};'] +
            ['const SystemViewSql kSystemViewSql[] = {'] +
            [f'  {{{cpp_str(schema)}, {cpp_str(name)}, {const}}},'
             for const, schema, name in views] + ['};'] +
            ['constexpr const SystemView* kSdbViews[] = {'] +
            [f'  &{const},' for const in sdb_views] + ['};'],
    }
