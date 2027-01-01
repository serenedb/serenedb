"""Forbid includes of the server in the library and in its tests.

iresearch/ is used without the server, and a change of the server doesn't run
the library's tests. What a file needs from both belongs to server/, and its
test to tests/server/.
"""
import re

INCLUDE_RE = re.compile(r'^[ \t]*#[ \t]*include[ \t]*["<](?P<path>(?:tests/)?server/[^">]+)', re.M)


def check(source):
    for m in INCLUDE_RE.finditer(source.text):
        yield source.line(m.start("path")), f"{m.group('path')} belongs to the server: the library is built and tested without it"
