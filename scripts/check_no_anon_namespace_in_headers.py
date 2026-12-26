"""Check that header files do not contain anonymous namespaces.

Anonymous namespaces in headers cause ODR violations when the header
is included in multiple translation units.
"""
import re

ANON_NS = re.compile(r"^[ \t]*namespace\s*\{", re.M)


def check(source):
    if "namespace" in source.text:
        for m in ANON_NS.finditer(source.code):
            yield source.line(m.start()), "anonymous namespace in a header"
