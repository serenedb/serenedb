import re

from . import source
from .common import cpp_str

ABBREVIATIONS = ('src', 'timezone', 'tznames', 'Default')
FIXED = re.compile(r'^([A-Za-z]+)\s+([+-]?\d+)(\s+D)?$')
DYNAMIC = re.compile(r'^([A-Za-z]+)\s+([A-Za-z][\w/+-]*)$')


def abbreviation_lines():
    entries = {}
    for line in source.read(*ABBREVIATIONS).splitlines():
        text = line.split('#', 1)[0].strip()
        if not text:
            continue
        fixed, dynamic = FIXED.match(text), DYNAMIC.match(text)
        if fixed:
            name = fixed.group(1)
            entry = (int(fixed.group(2)), '', bool(fixed.group(3)))
        elif dynamic:
            name, entry = dynamic.group(1), (0, dynamic.group(2), False)
        else:
            raise SystemExit(f'tznames/Default: cannot read {line!r}')
        if entries.setdefault(name.upper(), entry) != entry:
            raise SystemExit(f'tznames/Default: {name} is defined twice')
    return [f'{{{{{cpp_str(name)}, {offset}, {cpp_str(zone)}}}, '
            f'{"true" if dst else "false"}}},'
            for name, (offset, zone, dst) in sorted(entries.items())]


def generate(gen):
    gen.write_types('time_zone_abbreviations.gen.inc', abbreviation_lines())
