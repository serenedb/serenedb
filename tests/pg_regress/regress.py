#!/usr/bin/env python3
import argparse
import bisect
import collections
import difflib
import json
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
REGRESS = ROOT / "third_party" / "postgres" / "src" / "test" / "regress"
PSQL_MAJOR = 18
DATABASE = "regression"
SETUP = "test_setup"
DATABASE_SETTINGS = (("lc_messages", "C"), ("lc_monetary", "C"), ("lc_numeric", "C"), ("lc_time", "C"),
                     ("bytea_output", "hex"), ("timezone_abbreviations", "Default"))
PSQL_FLAGS = ("-X", "-a", "-q", "-d", DATABASE, "-v", "HIDE_TABLEAM=on", "-v", "HIDE_TOAST_COMPRESSION=on",
              "-v", "VERBOSITY=verbose")
DEFAULT_SECONDS = 5.0
WHOLE_PREFIX_SECONDS = 60.0

SEVERITY = re.compile(r"^(ERROR|WARNING|NOTICE|INFO|LOG|DEBUG|FATAL|PANIC):  [0-9A-Z]{5}: ")
ERROR_LINE = re.compile(r"^(?:ERROR|FATAL):  ")
ERROR_CODE = re.compile(r"^(?:ERROR|FATAL):  ([0-9A-Z]{5}): ")
NOTICE_LINE = re.compile(r"^(?:WARNING|NOTICE|INFO|DETAIL|HINT|CONTEXT):  ")
VERBOSE_ONLY = re.compile(r"^(?:LOCATION|SCHEMA NAME|TABLE NAME|COLUMN NAME|DATATYPE NAME|CONSTRAINT NAME):  ")
SEPARATOR = re.compile(r"^-+(?:\+-+)*$")
FOOTER = re.compile(r"^\(\d+ rows?\)$")
ORDER_BY = re.compile(r"\border\s+by\b", re.I)
EXPLAIN = re.compile(r"\s*explain\b", re.I)
DOLLAR = re.compile(r"\$([A-Za-z_\x80-\uffff][A-Za-z0-9_\x80-\uffff]*)?\$")
IDENT = re.compile(r"[A-Za-z_\x80-\uffff][A-Za-z0-9_$\x80-\uffff]*")
META = re.compile(r"\\([A-Za-z_]+|[^\sA-Za-z_])")
COPY_IN = re.compile(r"^\s*copy\b.*\bfrom\s+std(?:in|out)\b", re.I | re.S)
META_COPY_IN = re.compile(r"\bfrom\s+p?stdin\b", re.I)
CLIENT_ONLY = {"set", "unset", "getenv", "setenv", "pset", "echo", "qecho", "warn", "if", "elif", "else",
               "endif", "o", "out", "t", "x", "a", "f", "C", "H", "T", "timing", "cd", "!", "q", "quit", "r",
               "reset", "p", "print", "w", "write", "prompt", "s", "?", "h", "help", "i", "include", "ir",
               "include_relative", "copyright", "\\"}
QUERY_SENDERS = {"g", "gx", "gset", "gexec", "gdesc", "crosstabview", "sendpipeline", "bind", "bind_named",
                 "parse", "close_prepared", "syncpipeline", "endpipeline", "flushrequest", "getresults"}
FUNCTION_HEADS = ("cf", "cp", "corf", "corp")
CASCADE_CODES = {"42P01", "42883", "42704", "42703", "3F000", "42P02"}
CREATES = re.compile(r"\s*(?:create|alter|comment|select\b.*\binto)\b", re.I | re.S)
VARIABLE = re.compile(r":(?:''|\"\"|[A-Za-z_])")
SYNTAX_ERROR = re.compile(r'^ERROR:  (?:[0-9A-Z]{5}: )?syntax error at or near "(.*)"$')
NAMES = (re.compile(r'"([^"]+)"'), re.compile(r"\b(?:function|operator|procedure|aggregate) ([\w.]+)\("),
         re.compile(r"\bwith name ([\w.]+) does not exist"),
         re.compile(r"^(?:Macro )?([\w.]+)(?:\(\))? (?:is not an? |does not support)"),
         re.compile(r"\b(?:table|view|relation|type|schema|index|sequence|column) ([\w.]+) does not exist", re.I))
SHOWN_LINES = 5
UNSTABLE = "unstable"


def schedule(regress):
    path = regress / "parallel_schedule"
    if not path.is_file():
        raise SystemExit(f"{path} is missing: git submodule update --init --checkout third_party/postgres")
    tests = []
    for line in path.read_text().splitlines():
        if line.startswith("test:"):
            tests += line[len("test:"):].split()
    return tests


def setup_map():
    deps = {}
    for line in (HERE / "setup.txt").read_text().splitlines():
        name, *files = line.split()
        deps[name] = files
    return deps


def setup_files(test, order):
    if test == SETUP:
        return []
    deps = setup_map()
    if deps.get(test) == ["*"]:
        return order[:order.index(test)]
    found, todo = set(), list(deps.get(test, []))
    while todo:
        dep = todo.pop()
        if dep not in found:
            found.add(dep)
            todo += deps.get(dep, [])
    return [SETUP, *sorted(found, key=order.index)]


def default_seconds(test):
    return WHOLE_PREFIX_SECONDS if setup_map().get(test) == ["*"] else DEFAULT_SECONDS


def read_lines(path):
    return path.read_text(errors="replace").split("\n")


def copy_blocks(text):
    return sum(1 for part in text.split(";") if COPY_IN.match(part))


def statements(sql_lines, echoed):
    def copy_entered(k):
        nxt = next((j for j in range(k + 1, len(sql_lines)) if sql_lines[j] != ""), None)
        return nxt is None or not (k in echoed and nxt in echoed)

    state, depth, tag = "normal", 0, None
    paren, begin_depth, heads = 0, 0, ""
    text, ends, data_blocks = [], {}, 0
    for idx, line in enumerate(sql_lines):
        if data_blocks:
            if line == "\\.":
                data_blocks -= 1
            continue
        if line == "" and state == "normal":
            continue
        start_copy, i, n = 0, 0, len(line)
        while i < n:
            c = line[i]
            if state == "normal":
                if line.startswith("--", i):
                    break
                if line.startswith("/*", i):
                    state, depth, i = "block", 1, i + 2
                    continue
                if c == "'":
                    before = line[i - 2] if i > 1 else ""
                    escaped = i and line[i - 1] in "eE" and not (before.isalnum() or before == "_")
                    state = "equote" if escaped else "squote"
                    text.append("''")
                    i += 1
                    continue
                if c == '"':
                    state = "dquote"
                    text.append('""')
                    i += 1
                    continue
                if c == "$" and (m := DOLLAR.match(line, i)) and not (i and (line[i - 1].isalnum() or line[i - 1] in "_$")):
                    state, tag, i = "dollar", m.group(0), m.end()
                    text.append(" $$ ")
                    continue
                if line.startswith(("\\;", "\\:"), i):
                    text.append(line[i + 1])
                    i += 2
                    continue
                if c == "\\":
                    m = META.match(line, i)
                    name = m.group(1) if m else ""
                    rest = line[m.end():] if m else ""
                    if name in QUERY_SENDERS:
                        sent = "".join(text).strip()
                        ends.setdefault(idx, []).append(f"{sent} \\{name}")
                        text, heads, begin_depth, paren = [], "", 0, 0
                        start_copy += copy_blocks(sent)
                    elif name not in CLIENT_ONLY:
                        ends.setdefault(idx, []).append(f"\\{name}{rest}")
                    if name == "copy" and META_COPY_IN.search(rest):
                        start_copy += 1
                    break
                if c == "(":
                    paren += 1
                elif c == ")":
                    paren = max(0, paren - 1)
                elif c == ";" and paren == 0 and begin_depth == 0:
                    sent = "".join(text).strip()
                    ends.setdefault(idx, []).append(sent)
                    start_copy += copy_blocks(sent)
                    text, heads, begin_depth = [], "", 0
                    i += 1
                    continue
                elif m := IDENT.match(line, i):
                    word = m.group(0).lower()
                    if len(heads) < 4:
                        heads += word[0] if word in ("create", "function", "procedure", "or", "replace") else "-"
                    if heads.startswith(FUNCTION_HEADS) and paren == 0:
                        if word == "begin" or (word == "case" and begin_depth):
                            begin_depth += 1
                        elif word == "end" and begin_depth:
                            begin_depth -= 1
                    text.append(m.group(0))
                    i = m.end()
                    continue
                text.append(c)
                i += 1
            elif state == "block":
                if line.startswith("/*", i):
                    depth, i = depth + 1, i + 2
                elif line.startswith("*/", i):
                    depth, i = depth - 1, i + 2
                    if not depth:
                        state = "normal"
                        text.append(" ")
                else:
                    i += 1
            elif state == "dollar":
                if line.startswith(tag, i):
                    state, i = "normal", i + len(tag)
                else:
                    i += 1
            else:
                quote = '"' if state == "dquote" else "'"
                if state == "equote" and c == "\\":
                    i += 2
                elif c == quote and line.startswith(quote * 2, i):
                    i += 2
                elif c == quote:
                    state, i = "normal", i + 1
                else:
                    i += 1
        if state == "normal":
            text.append("\n")
        if start_copy and copy_entered(idx):
            data_blocks = start_copy
    return ends


def align(sql_lines, out_lines):
    lines = [i for i, ln in enumerate(sql_lines) if ln != ""]
    matcher = difflib.SequenceMatcher(None, [sql_lines[i] for i in lines], out_lines, autojunk=False)
    owner = {}
    for a, b, size in matcher.get_matching_blocks():
        for t in range(size):
            owner[b + t] = lines[a + t]
    return owner


def chunks(owner, out_lines, keys):
    found, cur, last = collections.defaultdict(list), -1, -1
    for idx, line in enumerate(out_lines):
        sql = owner.get(idx)
        if sql is not None:
            cur, last = sql, max(last, sql)
            continue
        pos = bisect.bisect_right(keys, cur) - 1
        found[keys[pos] if pos >= 0 else -1].append(line)
    return found, last


def clean(lines):
    return [ln for ln in lines if ln.strip() and not VERBOSE_ONLY.match(ln)]


def top_level(stmt):
    prev = None
    while prev != stmt:
        prev, stmt = stmt, re.sub(r"\([^()]*\)", " ", stmt)
    return stmt


def table(lines):
    for i, ln in enumerate(lines):
        if i and SEPARATOR.match(ln):
            for k in range(i + 1, len(lines)):
                if FOOTER.match(lines[k]):
                    return lines[:i - 1], lines[i - 1], lines[i + 1:k], lines[k], lines[k + 1:]
            return None
    return None


def verdict(stmt, expected, got_verbose, codes):
    got = [SEVERITY.sub(r"\1:  ", ln) for ln in got_verbose]
    got_errors = any(ERROR_LINE.match(ln) for ln in got)
    if any(ERROR_LINE.match(ln) for ln in expected):
        if not got_errors:
            return "accepted"
        got_codes = [m.group(1) for ln in got_verbose if (m := ERROR_CODE.match(ln))]
        return None if codes is None or got_codes == codes else "sqlstate"
    if expected == got:
        return None
    if got_errors:
        return "error"
    if EXPLAIN.match(stmt) or (expected and "QUERY PLAN" in expected[0]):
        return None
    want, have = table(expected), table(got)
    if want and have and not ORDER_BY.search(top_level(stmt)):
        if (want[0], want[1], sorted(want[2]), want[3], want[4]) == (have[0], have[1], sorted(have[2]), have[3], have[4]):
            return None
    strip = lambda lines: [ln for ln in lines if not NOTICE_LINE.match(ln)]
    return "notice" if strip(expected) == strip(got) else "result"


def names_in(message):
    return {name.split(".")[-1].lower() for pattern in NAMES for name in pattern.findall(message)}


def first_error(lines):
    return next(((m.group(1), ln[m.end():]) for ln in lines if (m := ERROR_CODE.match(ln))), (None, ""))


def created_words(stmt):
    return {w.lower() for w in IDENT.findall(stmt)} if CREATES.match(stmt) else set()


def cascade(code, message, stmt, failed_words, copy_failed):
    if code == "25P02":
        return True
    if code == "42601":
        return copy_failed or ('at or near ":"' in message and bool(VARIABLE.search(stmt)))
    return code in CASCADE_CODES and bool(names_in(message) & failed_words)


def failed_creates(regress, tests):
    words = set()
    for test in tests:
        failing, _ = read_failing(test)
        if failing:
            ends = statements(read_lines(regress / "sql" / f"{test}.sql"), set())
            for line in failing:
                for stmt in ends.get(line - 1, []):
                    words |= created_words(stmt)
    return words


def expected_files(regress, test):
    return [regress / "expected" / f"{test}.out",
            *sorted((regress / "expected").glob(f"{test}_[0-9].out"))]


def compare(regress, test, out_path, codes, exact, setup_failed=frozenset()):
    sql_lines = read_lines(regress / "sql" / f"{test}.sql")
    got_lines = read_lines(out_path)
    got_owner = align(sql_lines, got_lines)
    best = None
    for path in expected_files(regress, test):
        if not path.is_file():
            continue
        exp_lines = read_lines(path)
        exp_owner = align(sql_lines, exp_lines)
        ends = statements(sql_lines, set(exp_owner.values()))
        keys = sorted(ends)
        expected, exp_last = chunks(exp_owner, exp_lines, keys)
        got, got_last = chunks(got_owner, got_lines, keys)
        results = {}
        failed_words, copy_failed = set(setup_failed), False
        for k in keys:
            stmt = ends[k][-1]
            want, have = clean(expected.get(k, [])), clean(got.get(k, []))
            if got_last < k <= exp_last:
                kind = "not-run"
            elif exact:
                kind = None if want == [SEVERITY.sub(r"\1:  ", ln) for ln in have] else "differs"
            else:
                kind = verdict(stmt, want, have, codes.get(k + 1))
            error_expected = next((ln for ln in want if ERROR_LINE.match(ln)), "")
            code, message = first_error(have)
            results[k + 1] = {"kind": kind, "statements": len(ends[k]), "statement": re.sub(r"\s+", " ", stmt)[:300],
                              "expected": want[:SHOWN_LINES], "got": have[:SHOWN_LINES],
                              "error_expected": error_expected,
                              "codes": [m.group(1) for ln in have if (m := ERROR_CODE.match(ln))],
                              "cascade": bool(kind) and cascade(code, message, stmt, failed_words, copy_failed)}
            if kind and code and not error_expected:
                failed_words |= created_words(stmt)
            copy_failed = code is not None and bool(COPY_IN.match(stmt)) and not error_expected
        failing = sum(1 for r in results.values() if r["kind"])
        if best is None or failing < best[2]:
            best = (path.name, results, failing)
    if best is None:
        raise SystemExit(f"no expected output for {test} in {regress / 'expected'}")
    return best[0], best[1]


def read_codes(test):
    path = HERE / "sqlstates" / f"{test}.txt"
    codes = {}
    if path.is_file():
        for line in path.read_text().splitlines():
            num, _, found = line.partition("\t")
            codes[int(num)] = found.split(",")
    return codes


def read_failing(test):
    path = HERE / "failing" / f"{test}.txt"
    listed, unstable = set(), set()
    for row in path.read_text().splitlines() if path.is_file() else []:
        line, _, mark = row.partition(" ")
        listed.add(int(line))
        if mark == UNSTABLE:
            unstable.add(int(line))
    return listed, unstable


def write_lines(path, lines):
    if lines:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("".join(f"{ln}\n" for ln in lines))
    elif path.exists():
        path.unlink()


def psql_major(psql):
    try:
        out = subprocess.run([psql, "--version"], capture_output=True, text=True, check=True).stdout
    except (OSError, subprocess.CalledProcessError) as e:
        raise SystemExit(f"cannot run {psql}: {e}")
    m = re.search(r"(\d+)\.", out)
    return int(m.group(1)) if m else 0


def environment(args, work):
    env = {k: v for k, v in os.environ.items() if not k.startswith("PG")}
    options = ["-c intervalstyle=postgres_verbose"]
    if args.statement_timeout:
        options.append(f"-c statement_timeout={int(args.statement_timeout * 1000)}")
    env.update({
        "PGHOST": args.host, "PGPORT": str(args.port), "PGUSER": args.user, "PGAPPNAME": "pg_regress",
        "PGTZ": "America/Los_Angeles", "PGDATESTYLE": "Postgres, MDY", "PGOPTIONS": " ".join(options),
        "PG_ABS_SRCDIR": str(work / "src"), "PG_ABS_BUILDDIR": str(work / "build"),
        "PG_LIBDIR": args.libdir, "PG_DLSUFFIX": ".so", "LC_ALL": "C",
    })
    return env


def prepare(args, regress, work):
    shutil.rmtree(work, ignore_errors=True)
    shutil.copytree(regress / "data", work / "src" / "data")
    (work / "build" / "results").mkdir(parents=True)
    for d in (work, work / "src", work / "src" / "data"):
        d.chmod(0o755)
    for d in (work / "build", work / "build" / "results"):
        d.chmod(0o777)


def admin(args, env, sql):
    return subprocess.run([args.psql, "-X", "-q", "-d", "postgres", "-c", sql], env=env, capture_output=True, text=True)


def create_database(args, env, log):
    admin(args, env, f"DROP DATABASE IF EXISTS {DATABASE}")
    made = admin(args, env, f"CREATE DATABASE {DATABASE} TEMPLATE=template0")
    if made.returncode != 0:
        made = admin(args, env, f"CREATE DATABASE {DATABASE}")
    if made.returncode != 0:
        raise SystemExit(f"cannot create database {DATABASE}: {made.stderr.strip()}")
    for name, value in DATABASE_SETTINGS:
        res = admin(args, env, f"ALTER DATABASE {DATABASE} SET {name} TO '{value}'")
        if res.returncode != 0:
            log.write(f"ALTER DATABASE {DATABASE} SET {name}: {res.stderr.strip()}\n")


def run_psql(args, env, sql, out):
    with open(sql, "rb") as fin, open(out, "wb") as fout:
        return subprocess.run([args.psql, *PSQL_FLAGS], stdin=fin, stdout=fout, stderr=subprocess.STDOUT,
                              env=env, umask=0).returncode


def summarize(test, variant, results, failing_before, unstable, record):
    total = sum(r["statements"] for r in results.values())
    passed = sum(r["statements"] for r in results.values() if not r["kind"])
    failing = sorted(line for line, r in results.items() if r["kind"])
    new = [line for line in failing if line not in failing_before]
    fixed = sorted(line for line in failing_before - unstable if line not in failing)
    head = f"{test}: {passed} of {total} statements pass ({variant})"
    if new and not record:
        head += f", {len(new)} new failing"
    if fixed and not record:
        head += f", {len(fixed)} listed now pass"
    return head, failing, new, fixed, total, passed


def template(line):
    m = ERROR_CODE.match(line)
    head, message = (line[:m.end()], line[m.end():]) if m else ("", line)
    return head + re.sub(r'"[^"]*"', '"..."', re.sub(r"\b\d+\b", "N", message))[:160]


def report(directory):
    rows = [json.loads(p.read_text()) for p in sorted(Path(directory).glob("*.json"))]
    total = sum(r["total"] for r in rows)
    passed = sum(r["passed"] for r in rows)
    kinds, errors, tokens, accepted = (collections.Counter() for _ in range(4))
    cascades = 0
    for r in rows:
        for f in r["failures"]:
            if f["cascade"]:
                cascades += f["statements"]
                continue
            kinds[f["kind"]] += f["statements"]
            if first := next((ln for ln in f["got"] if ERROR_LINE.match(ln)), None):
                errors[template(first)] += f["statements"]
                if m := SYNTAX_ERROR.match(first):
                    tokens[m.group(1).upper()] += f["statements"]
            if f["kind"] == "accepted":
                accepted[template(f["error_expected"])] += f["statements"]
    failing = total - passed
    lines = [f"{len(rows)} files, {passed} of {total} statements pass ({100 * passed / max(total, 1):.1f}%)",
             f"{failing} fail: {failing - cascades} on their own, {cascades} as cascades of an earlier failure "
             "(an aborted transaction, a missing object or psql variable)",
             "on their own, by kind: " + ", ".join(f"{k} {v}" for k, v in kinds.most_common()), "", "files:"]
    lines += [f"  {r['test']:<28} {r['passed']:>6} / {r['total']:<6} {100 * r['passed'] / max(r['total'], 1):5.1f}%"
              for r in sorted(rows, key=lambda r: (r["passed"] / max(r["total"], 1), r["test"]))]
    lines += ["", "most frequent errors of statements failing on their own:"]
    lines += [f"  {n:>6} {e}" for e, n in errors.most_common(40)]
    lines += ["", "most frequent tokens of their syntax errors:"]
    lines += [f"  {n:>6} {t}" for t, n in tokens.most_common(25)]
    lines += ["", "most frequent errors PostgreSQL raises where SereneDB does not:"]
    lines += [f"  {n:>6} {e}" for e, n in accepted.most_common(20)]
    text = "\n".join(lines) + "\n"
    (Path(directory) / "summary.txt").write_text(text, encoding="utf-8")
    return text


def main(argv=None):
    ap = argparse.ArgumentParser(description="Runs one PostgreSQL regression test file the way pg_regress does "
                                             "and compares it per statement with PostgreSQL's expected output.")
    ap.add_argument("test", nargs="?", help="test name from parallel_schedule, like boolean")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=5432)
    ap.add_argument("--user", default="postgres")
    ap.add_argument("--psql", default="psql", help=f"psql {PSQL_MAJOR}, the version of the expected outputs")
    ap.add_argument("--regress", type=Path, default=REGRESS, help="PostgreSQL's src/test/regress")
    ap.add_argument("--work", type=Path, help="scratch directory for the test's files (default: a fresh one in out/)")
    ap.add_argument("--out", type=Path, help="where the psql outputs go (default: --work)")
    ap.add_argument("--result", type=Path, help="where the result goes, as JSON (default: result.json in --out)")
    ap.add_argument("--libdir", default="/usr/lib/postgresql/18/lib", help="the server's directory of regress.so")
    ap.add_argument("--target", choices=("serenedb", "postgres"), default="serenedb",
                    help="serenedb: failures listed in failing/ are known; postgres: every statement must pass")
    ap.add_argument("--statement-timeout", type=float, default=0, help="seconds a statement may run (0: no limit)")
    ap.add_argument("--record", action="store_true",
                    help="rewrite failing/<test>.txt (serenedb) or sqlstates/<test>.txt (postgres) from this run")
    ap.add_argument("--list", action="store_true", help="print the test names in schedule order")
    ap.add_argument("--report", metavar="DIR", help="summarize the results of a run's tests")
    args = ap.parse_args(argv)
    if args.report:
        print(report(args.report), end="")
        return 0
    order = schedule(args.regress)
    if args.list:
        print("\n".join(order))
        return 0
    if args.test not in order:
        raise SystemExit(f"unknown test {args.test!r}: see --list")
    if psql_major(args.psql) < PSQL_MAJOR:
        raise SystemExit(f"needs psql {PSQL_MAJOR} or newer (postgresql-client-{PSQL_MAJOR}, the version the expected "
                         f"outputs come from); pass it with --psql")
    work = (args.work or ROOT / "out" / "pg_regress" / args.test).resolve()
    out = (args.out or work).resolve()
    prepare(args, args.regress, work)
    out.mkdir(parents=True, exist_ok=True)
    env = environment(args, work)
    started = time.monotonic()
    with open(out / "setup.log", "w") as log:
        create_database(args, env, log)
    (out / "setup").mkdir(exist_ok=True)
    for dep in setup_files(args.test, order):
        run_psql(args, env, args.regress / "sql" / f"{dep}.sql", out / "setup" / f"{dep}.out")
    out_path = out / f"{args.test}.out"
    psql_exit = run_psql(args, env, args.regress / "sql" / f"{args.test}.sql", out_path)
    postgres = args.target == "postgres"
    if postgres:
        variant, results = compare(args.regress, args.test, out_path, {}, True)
    else:
        variant, results = compare(args.regress, args.test, out_path, read_codes(args.test), False,
                                   failed_creates(args.regress, setup_files(args.test, order)))
    before, unstable = (set(), set()) if postgres else read_failing(args.test)
    listing = args.record and not postgres
    head, failing, new, fixed, total, passed = summarize(args.test, variant, results, before, unstable, listing)
    if args.record and postgres:
        write_lines(HERE / "sqlstates" / f"{args.test}.txt",
                    [f"{line}\t{','.join(r['codes'])}" for line, r in sorted(results.items())
                     if r["error_expected"] and r["codes"] and not r["kind"]])
    elif args.record:
        write_lines(HERE / "failing" / f"{args.test}.txt",
                    [f"{line} {UNSTABLE}" if line in unstable else line for line in sorted({*failing, *unstable})])
    failures = [{"line": line, **results[line]} for line in failing]
    result = {"test": args.test, "expected": variant, "total": total, "passed": passed, "psql_exit": psql_exit,
              "seconds": round(time.monotonic() - started, 2), "new": new, "fixed": fixed, "failures": failures}
    result_path = args.result or out / "result.json"
    result_path.parent.mkdir(parents=True, exist_ok=True)
    result_path.write_text(json.dumps(result, separators=(",", ":")))
    print(head)
    if psql_exit:
        print(f"psql exited with {psql_exit}: the server closed the connection or psql failed")
    for line in ([] if listing else new)[:50]:
        r = results[line]
        print(f"new failing ({r['kind']}) line {line}: {r['statement'][:160]}")
        print(f"    expected: {' | '.join(r['expected'][:3])[:200]}")
        print(f"    got:      {' | '.join(r['got'][:3])[:200]}")
    if fixed and not listing:
        print(f"listed in failing/{args.test}.txt but passing now (record with --record): "
              + ", ".join(map(str, fixed[:50])))
    return 1 if (new and not listing) or psql_exit else 0


if __name__ == "__main__":
    sys.exit(main())
