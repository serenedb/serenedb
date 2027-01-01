#!/usr/bin/env python3
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor

import generated_from

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CHECKS = (
    ("scripts/generate_pg_catalog.py", "--check"),
    ("scripts/generate_log_ids.py", "--check"),
    ("scripts/otel/schema.py", "check"),
    ("scripts/licenses.py", "--check"),
    ("scripts/contributors.py", "--check"),
)


def main():
    with ThreadPoolExecutor() as pool:
        results = pool.map(lambda check: subprocess.run([sys.executable, *check], cwd=ROOT, capture_output=True,
                                                        text=True), CHECKS)
    stale = [(script, result) for (script, _), result in zip(CHECKS, results) if result.returncode != 0]
    for script, result in stale:
        print(f"{result.stdout}{result.stderr}{script} reports its outputs stale: rerun it", file=sys.stderr)
    problems = generated_from.check()
    for problem in problems:
        print(problem, file=sys.stderr)
    return 1 if stale or problems else 0


if __name__ == "__main__":
    sys.exit(main())
