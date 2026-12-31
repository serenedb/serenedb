import os
import re

from . import source
from .common import PG_OUTPUT_DIR, camel

OUTPUT_DIR = os.path.join(PG_OUTPUT_DIR, 'iresearch', 'utils', 'error')
ENTRY = re.compile(r'^([0-9A-Z]{5})\s+([EWS])\s+(ERRCODE_\w+)(?:\s+(\w+))?$')
SQLSTATE_MACRO = re.compile(
    r'^#define (?:PG(?:UN)?SIXBIT|MAKE_SQLSTATE|ERRCODE_(?:TO|IS)_CATEGORY)\('
    r'(?:.*\\\n)*.*$', re.M)

ABORTS_THE_STATEMENT = ('53', '57', 'XX')
CAUSED_BY_INPUT = ('0A', '22', '23', '3D', '3F', '42', '54')
INSUFFICIENT_PRIVILEGE = '42501'


def entries():
    out = []
    for line in source.read('src', 'backend', 'utils',
                            'errcodes.txt').splitlines():
        if not line.strip() or line.startswith(('#', 'Section:')):
            continue
        entry = ENTRY.match(line)
        if not entry:
            raise SystemExit(f'errcodes.txt: cannot read {line!r}')
        out.append(entry.groups())
    return out


def errcode_lines():
    return ['#pragma once', '',
            *SQLSTATE_MACRO.findall(source.read('src', 'include', 'utils',
                                                'elog.h')), '',
            *(f'#define {macro} MAKE_SQLSTATE('
              f'{", ".join(repr(char) for char in state)})'
              for state, _, macro, _ in entries())]


def group(state):
    if state == INSUFFICIENT_PRIVILEGE:
        return 'SqlError'
    if state[:2] in ABORTS_THE_STATEMENT:
        return 'StatementAborted'
    if state[:2] in CAUSED_BY_INPUT:
        return 'InputError'
    return 'SqlError'


def condition_lines():
    lines, states, names, generic = [], set(), set(), {}
    for state, kind, macro, condition in entries():
        name = camel(condition or '')
        if kind != 'E' or not name or state in states or name in names:
            continue
        states.add(state)
        names.add(name)
        base = group(state)
        if state.endswith('000'):
            generic[state[:2]] = name
        elif state != INSUFFICIENT_PRIVILEGE:
            base = generic.get(state[:2], base)
        lines.append(f'SDB_CONDITION({name}, {macro}, {base})')
    return lines


def generate(gen):
    gen.write_path(os.path.join(OUTPUT_DIR, 'errcodes.hpp'), errcode_lines())
    gen.write_path(os.path.join(OUTPUT_DIR, 'conditions.gen.inc'),
                   condition_lines())
