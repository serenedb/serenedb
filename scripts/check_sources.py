#!/usr/bin/env python3
"""Run our own checks of single files, reading each file once.

usage: check_sources.py [--only NAME]... FILE...

A fixer rewrites the file in place, and every check after it sees the result.
"""
import argparse
import os
import re
import sys

import check_api_keys
import check_banned_calls
import check_disclaimer
import check_file_names
import check_library_includes
import check_llm_symbols
import check_no_anon_namespace_in_headers
import check_no_raw_throw
import check_no_tmp_in_sqllogic
import check_server_file_checks
import check_small_members
import check_substitution_directive
import fix_enum_trailing_comma
import fix_lambda_empty_parens
import fix_namespace_format
import fix_template_typename
from sources import Source

CPP = r"\.(cpp|cc|c|hpp|hh|h|ipp|tpp)$"
SQLLOGIC = r"^tests/sqllogic/.*\.test"
FIXERS = (
    ("check-llm-symbols", CPP + r"|\.(py|sh|bash|cmake|md|txt|yml|yaml)$", check_llm_symbols.fix),
    ("fix-enum-trailing-comma", CPP, fix_enum_trailing_comma.fix),
    ("fix-lambda-empty-parens", CPP, fix_lambda_empty_parens.fix),
    ("fix-template-typename", CPP, fix_template_typename.fix),
    ("fix-namespace-format", CPP, fix_namespace_format.fix),
    ("check-substitution-directive", SQLLOGIC, check_substitution_directive.fix),
)
CHECKS = (
    ("check-disclaimer", CPP, check_disclaimer.check),
    ("check-banned-calls", r"^(server|iresearch)/.*" + CPP, check_banned_calls.check),
    ("check-server-file-checks", r"^(server|iresearch)/.*" + CPP, check_server_file_checks.check),
    ("check-small-members", r"^(server|iresearch)/.*" + CPP, check_small_members.check),
    ("check-library-includes", r"^(tests/)?iresearch/.*" + CPP, check_library_includes.check),
    ("check-no-anon-namespace-in-headers", r"\.(hpp|hh|h)$", check_no_anon_namespace_in_headers.check),
    ("check-no-raw-throw", r"^(server|iresearch)/.*(" + CPP + r"|\.[ly]$)", check_no_raw_throw.check),
    ("check-snake-case-filenames", CPP, check_file_names.check_snake_case),
    ("check-cpp-extensions", CPP + r"|\.[ch]\+\+$", check_file_names.check_extension),
    ("check-no-tmp-in-sqllogic", SQLLOGIC, check_no_tmp_in_sqllogic.check),
    ("check-api-keys", "", check_api_keys.check),
)


def problems(path, fixers, checks):
    fixers = [entry for entry in fixers if entry[1].search(path)]
    checks = [entry for entry in checks if entry[1].search(path)]
    try:
        with open(path, encoding="utf-8", errors="surrogateescape", newline="") as f:
            source = Source(path, f.read())
    except OSError as e:
        yield None, f"cannot be read: {e}", "check-sources"
        return
    for name, _, fix in fixers:
        fixed = fix(source)
        if fixed:
            source = Source(path, fixed[0])
            with open(path, "w", encoding="utf-8", errors="surrogateescape", newline="") as f:
                f.write(source.text)
            yield None, fixed[1], name
    for name, _, check in checks:
        for line, message in check(source):
            yield line, message, name


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--only", action="append", metavar="NAME", help="run only this check (repeatable)")
    parser.add_argument("files", nargs="*")
    args = parser.parse_args()
    names = [name for name, *_ in FIXERS + CHECKS]
    unknown = set(args.only or ()) - set(names)
    if unknown:
        parser.error(f"no check {', '.join(sorted(unknown))}; there are {', '.join(names)}")
    skipped = set(filter(None, os.environ.get("SKIP", "").split(",")))
    wanted = [name for name in args.only or names if name not in skipped]
    fixers, checks = ([(name, re.compile(files), run) for name, files, run in group if name in wanted]
                      for group in (FIXERS, CHECKS))
    failed = False
    for path in args.files:
        for line, message, name in problems(path, fixers, checks):
            print(f"{path}:{line}: {message} [{name}]" if line else f"{path}: {message} [{name}]", file=sys.stderr)
            failed = True
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
