import os
import re

from . import source
from .common import (PG_CATALOG_DIR, REPO_ROOT, camel, cpp_bool, cpp_char,
                     cpp_str)

KIND = os.path.join(REPO_ROOT, 'server', 'catalog', 'kind.hpp')
PRIVILEGES = os.path.join(PG_CATALOG_DIR, 'privileges.hpp')

LEVELS = ('None', 'Instance', 'Database', 'Schema', 'Relation')

USES = (('See', 32), ('Own', 33), ('Drop', 34), ('Rename', 35),
        ('SetRole', 37), ('Any', 38), ('GrantOption', 39), ('Admin', 40),
        ('Member', 41))

ROUTINES = ('OBJECT_FUNCTION', 'OBJECT_AGGREGATE', 'OBJECT_PROCEDURE',
            'OBJECT_ROUTINE')

PREDEFINED_ROLE_MODES = {
    'OBJECT_TABLE': (('SELECT',), ('INSERT', 'UPDATE', 'DELETE'),
                     ('MAINTAIN',)),
    'OBJECT_SEQUENCE': (('SELECT',), ('INSERT', 'UPDATE', 'DELETE'),
                        ('MAINTAIN',)),
    'OBJECT_SCHEMA': (('USAGE',), ('USAGE',), ()),
}

OWN_PRIVILEGES = {'OBJECT_SECRET': ([], ['USAGE'])}
OWN_NOUNS = {'OBJECT_SECRET': 'secret'}

KINDS = (
    ('OBJECT_TABLE', 'Schema', ('Table', ('View', 'OBJECT_VIEW'))),
    ('OBJECT_SEQUENCE', 'Schema', ('Sequence',)),
    ('OBJECT_INDEX', 'Relation', ('Index',)),
    ('OBJECT_TYPE', 'Schema', ('Type',)),
    ('OBJECT_FUNCTION', 'Schema', ('Function',)),
    ('OBJECT_TSDICTIONARY', 'Schema', ('Dictionary',)),
    ('OBJECT_SCHEMA', 'Database', ('Schema',)),
    ('OBJECT_SUBSCRIPTION', 'Database', ('Subscription',)),
    ('OBJECT_FOREIGN_SERVER', 'Instance', ('Server',)),
    ('OBJECT_DATABASE', 'Instance', ('Database',)),
    ('OBJECT_TABLESPACE', 'Instance', ('Tablespace',)),
    ('OBJECT_ROLE', 'Instance', ('Role',)),
    ('OBJECT_FDW', 'Instance', ('Wrapper', ('WrapperGrants', 'OBJECT_FDW'))),
    ('OBJECT_SECRET', 'Instance', ('Secret',)),
    (None, 'Schema', ('Job',)),
    (None, 'None', ('None', 'Membership', 'Setting', 'DefaultPrivileges',
                    'Origin', 'Trigger',
                    ('ScalarFunction', 'OBJECT_FUNCTION'),
                    ('Aggregate', 'OBJECT_AGGREGATE'),
                    ('WindowFunction', 'OBJECT_FUNCTION'),
                    ('TableFunction', 'OBJECT_FUNCTION'),
                    ('PragmaFunction', 'OBJECT_FUNCTION'), 'CopyFormat',
                    'Collation', 'CoordinateSystem', 'SecretType',
                    'SecretProvider', 'Language', 'AccessMethod',
                    'SystemTable')),
)


def named_kinds():
    for objtype, level, kinds in KINDS:
        named = [(kind, objtype) if isinstance(kind, str) else kind
                 for kind in kinds]
        yield objtype, level, named


def declared_kinds():
    with open(KIND) as header:
        text = header.read()
    body = text[text.index('enum class Kind '):]
    return re.findall(r'^\s*(\w+) = \d+', body[:body.index('};')], re.M)


def check(classes, defaults, nouns):
    declared = declared_kinds()
    listed = [kind for _, _, kinds in named_kinds() for kind, _ in kinds]
    missing = [kind for kind in declared if kind not in listed]
    unknown = sorted({kind for kind in listed if kind not in declared} |
                     {kind for kind in listed if listed.count(kind) > 1})
    known = classes.keys() | defaults.keys() | nouns.keys()
    unmatched = sorted({name for _, _, kinds in named_kinds()
                        for _, name in kinds if name and name not in known})
    if missing or unknown or unmatched:
        raise SystemExit(
            'scripts/pg_catalog/privileges.py: KINDS must name every Kind of '
            f'server/catalog/kind.hpp once (missing {missing}, unknown or '
            f'repeated {unknown}) and only PostgreSQL object types (unknown '
            f'{unmatched})')


def generate(gen):
    bits = source.privilege_bits()
    order = [name for name, _ in bits]
    defaults = source.default_privileges() | OWN_PRIVILEGES
    classes = source.object_type_classes()
    nouns = source.object_nouns() | OWN_NOUNS
    shared = {relation.oid for relation in gen.relations.values()
              if relation.shared}
    check(classes, defaults, nouns)

    def mode(names, prefix=''):
        return ' | '.join(
            f'{prefix}AclMode::{camel(name.lower())}'
            for name in sorted(set(names), key=order.index)) or (
                f'{prefix}AclMode::NoRights')

    letters = source.privilege_letters()
    names = source.privilege_names()
    lines = [
        '#pragma once',
        '',
        '#include <array>',
        '#include <cstdint>',
        '#include <limits>',
        '#include <magic_enum/magic_enum.hpp>',
        '#include <string_view>',
        '#include <type_traits>',
        '',
        '#include "server/catalog/kind.hpp"',
        '#include "server/catalog/oid.hpp"',
        '',
        'namespace sdb::catalog {',
        '',
        'enum class AclMode : uint64_t {',
        '  NoRights = 0x0,',
    ]
    lines += [f'  {camel(name.lower())} = {hex(1 << bit)},'
              for name, bit in bits]
    lines += [f'  {name} = {hex(1 << bit)},' for name, bit in USES]
    lines += [
        '};',
        '',
        'constexpr AclMode operator|(AclMode a, AclMode b) noexcept {',
        '  return static_cast<AclMode>(static_cast<uint64_t>(a) |',
        '                              static_cast<uint64_t>(b));',
        '}',
        'constexpr AclMode operator&(AclMode a, AclMode b) noexcept {',
        '  return static_cast<AclMode>(static_cast<uint64_t>(a) &',
        '                              static_cast<uint64_t>(b));',
        '}',
        'constexpr AclMode operator~(AclMode a) noexcept {',
        '  return static_cast<AclMode>(~static_cast<uint64_t>(a));',
        '}',
        'constexpr AclMode& operator|=(AclMode& a, AclMode b) noexcept {',
        '  a = a | b;',
        '  return a;',
        '}',
        'constexpr AclMode& operator&=(AclMode& a, AclMode b) noexcept {',
        '  a = a & b;',
        '  return a;',
        '}',
        '',
        'struct AclPrivilege {',
        '  AclMode mode;',
        '  char letter;',
        '  std::string_view keyword;',
        '};',
        '',
        'inline constexpr AclPrivilege kAclPrivileges[] = {',
    ]
    lines += [f'  {{AclMode::{camel(name.lower())}, {cpp_char(letters[name])}, '
              f'{cpp_str(names[name])}}},' for name in order]
    lines += [
        '};',
        '',
        'inline constexpr AclMode kColumnPrivileges = '
        f'{mode(source.all_rights()["COLUMN"])};',
        f'inline constexpr AclMode kGrantable = {mode(order)};',
        '',
        f'enum class Level : uint8_t {{ {", ".join(LEVELS)} }};',
        '',
        'struct KindRights {',
        '  AclMode privileges;',
        '  AclMode public_privileges;',
        '  AclMode read_all_data;',
        '  AclMode write_all_data;',
        '  AclMode maintain;',
        '  std::string_view noun;',
        '  Oid pg_class;',
        '  Kind acl_class;',
        '  Level level;',
        '  bool shared;',
        '  bool routine;',
        '};',
        '',
        'constexpr KindRights MakeKindRights(Kind kind) {',
        '  switch (kind) {',
    ]
    unnamed = []
    relation_kinds = []
    for objtype, level, kinds in named_kinds():
        public, owner = defaults.get(objtype, ([], []))
        pg_class = classes.get(objtype, 0)
        for kind, name in kinds:
            if level == 'None' and name not in nouns:
                unnamed.append(kind)
                continue
            if pg_class and pg_class == classes['OBJECT_TABLE']:
                relation_kinds.append(kind)
            acl_class = kind if level == 'None' else kinds[0][0]
            read, write, maintain = PREDEFINED_ROLE_MODES.get(
                objtype, ((), (), ()))
            lines.append(f'    case Kind::{kind}:')
            lines.append(f'      return {{{mode(owner)}, {mode(public)}, '
                         f'{mode(read)}, {mode(write)}, {mode(maintain)}, '
                         f'{cpp_str(nouns.get(name, ""))}, {pg_class}, '
                         f'Kind::{acl_class}, Level::{level}, '
                         f'{cpp_bool(pg_class in shared)}, '
                         f'{cpp_bool(name in ROUTINES)}}};')
    lines += [f'    case Kind::{kind}:' for kind in unnamed]
    lines += [
        '      break;',
        '  }',
        '  return {AclMode::NoRights, AclMode::NoRights, AclMode::NoRights, '
        'AclMode::NoRights, AclMode::NoRights, {}, 0, kind, Level::None, '
        'false, false};',
        '}',
        '',
        'inline constexpr Kind kRelationKinds[] = {'
        + ', '.join(f'Kind::{kind}' for kind in relation_kinds) + '};',
        '',
        'inline constexpr auto kKindRights = [] {',
        '  std::array<KindRights, std::numeric_limits<std::underlying_type_t'
        '<Kind>>::max() + 1> rights{};',
        '  for (size_t kind = 0; kind != rights.size(); ++kind) {',
        '    rights[kind] = MakeKindRights(static_cast<Kind>(kind));',
        '  }',
        '  return rights;',
        '}();',
        '',
        'constexpr const KindRights& RightsOf(Kind kind) noexcept {',
        '  return kKindRights[static_cast<std::underlying_type_t<Kind>>(kind)];',
        '}',
        '',
        '}  // namespace sdb::catalog',
        '',
        'template<>',
        'struct magic_enum::customize::enum_range<sdb::catalog::AclMode> {',
        '  static constexpr bool is_flags = true;',
        '};',
    ]
    os.makedirs(os.path.dirname(PRIVILEGES), exist_ok=True)
    gen.write_path(PRIVILEGES, lines)

    lines = ['inline constexpr DefaultAcl kDefaultAcls[] = {']
    for letter, objtype in source.default_privilege_letters():
        public, owner = defaults[objtype]
        lines.append(f'  {{{cpp_char(letter)}, {mode(public, "catalog::")}, '
                     f'{mode(owner, "catalog::")}}},')
    lines.append('};')
    gen.write('acl_defaults.gen.inc', lines)
