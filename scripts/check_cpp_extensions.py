#!/usr/bin/env python3
"""Check that C++ sources are .cpp and headers are .hpp."""

import os
import sys

DISALLOWED = {
    ".c": "use .cpp (or move to a C-specific directory)",
    ".cc": "use .cpp",
    ".c++": "use .cpp",
    ".h": "use .hpp",
    ".hh": "use .hpp",
    ".h++": "use .hpp",
    ".ipp": "use .hpp",
    ".tpp": "use .hpp",
}

errors = 0
for path in sys.argv[1:]:
    ext = os.path.splitext(path)[1]
    if ext in DISALLOWED:
        print(f"{path}: {ext} not allowed -- {DISALLOWED[ext]}")
        errors += 1

sys.exit(1 if errors else 0)
