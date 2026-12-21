import glob
import hashlib
import os
import re
import subprocess
import sys

PLACEHOLDER = "<recorded>"
ROWS = "<recorded rows>"
PART = "<part>"
KEY_WIDTH = 16
NEW_ERRORS = "SDB_RECORD_NEW_ERRORS"
SQLSTATE = r"(?: \(([0-9A-Z]{5})\))?"
ERROR_HEADER = re.compile(rf"(?:query|statement) error{SQLSTATE}")
QUERY_ERROR = re.compile(rf"query error{SQLSTATE}(?: (.*))?")
RECORDED_ERROR = re.compile(rf"error{SQLSTATE}\t")


def multiline_error(block):
    start = head(block)
    return ERROR_HEADER.fullmatch(block[start]) is not None and "----" in block[start:]


def error_header(sqlstate):
    return f"error ({sqlstate})" if sqlstate else "error"


def error_text(error):
    sqlstate, message = error
    return f"({sqlstate}) {message}" if sqlstate else message


def blocks(text):
    out = []
    current = []
    gap = False
    for line in text.split("\n"):
        if line:
            if gap:
                current.append("")
                gap = False
            current.append(line)
        elif current and not gap and multiline_error(current):
            gap = True
        elif current:
            out.append(current)
            current = []
            gap = False
    if current:
        out.append(current)
    return out


def join(parts):
    return "\n\n".join("\n".join([*block, ""] if multiline_error(block) else block)
                       for block in parts) + "\n"


def spots(block):
    return [(i, j) for i, line in enumerate(block)
            for j, cell in enumerate(line.split("\t")) if cell in (PLACEHOLDER, ROWS)]


def table(block):
    return block.index(ROWS) if ROWS in block else None


def head(block):
    return next(i for i, line in enumerate(block) if not line.startswith(("onlyif ", "skipif ")))


def owner(block, shared):
    return "postgres" if shared and block[0] != "onlyif serenedb" else "serenedb"


def recorded(text):
    seen = {}
    out = []
    for block in blocks(text):
        if not spots(block):
            continue
        start = head(block)
        sql = "\n".join(block[:start] + block[start + 1:block.index("----")])
        key = hashlib.sha256(sql.encode()).hexdigest()[:KEY_WIDTH]
        seen[key] = seen.get(key, 0) + 1
        out.append((key if seen[key] == 1 else f"{key}.{seen[key]}", sql))
    return out


def write(path, text):
    temp = os.path.join(os.path.dirname(path), f".generating.{os.getpid()}")
    with open(temp, "w") as f:
        f.write(text)
    os.replace(temp, path)


def parts(text):
    return re.split(rf"^{re.escape(PART)}\n\n", text, flags=re.M)


def generated_suffix(target):
    return ".gen.test_slow" if target.endswith(".gen.test_slow") else ".gen.test"


def part_path(target, k):
    suffix = generated_suffix(target)
    return f"{target[:-len(suffix)]}.{k}{suffix}"


def written(target):
    suffix = generated_suffix(target)
    stem = target[:-len(suffix)]
    found = [path for path in glob.glob(f"{glob.escape(stem)}.*{suffix}")
             if path[len(stem) + 1:-len(suffix)].isdigit()]
    return found + ([target] if os.path.exists(target) else [])


def assembled(text, target):
    pieces = parts(text)
    if len(pieces) == 1:
        with open(target) as f:
            return f.read()
    setup = len(blocks(pieces[0]))
    out = []
    for k in range(1, len(pieces)):
        with open(part_path(target, k)) as f:
            got = blocks(f.read())
        out += (got[:setup] if k == 1 else []) + [[PART]] + got[setup:]
    return join(out)


def escape(text):
    return text.replace("\\", "\\\\").replace("\n", "\\n").replace("\t", "\\t")


def unescape(text):
    return re.sub(r"\\(.)", lambda m: {"n": "\n", "t": "\t"}.get(m[1], m[1]),
                  text)


def parse(text):
    records = {}
    for line in text.split("\n"):
        if line.startswith("\t"):
            records[key][1].append(line[1:])
            continue
        if not line:
            continue
        key, tab, rest = line.partition("\t")
        error = RECORDED_ERROR.match(rest)
        if not tab:
            records[key] = ("rows", [])
        elif error:
            records[key] = ("error", (error[1], unescape(rest[error.end():])))
        else:
            records[key] = ("values", rest.split("\t"))
    return records


def load(path):
    try:
        with open(path) as f:
            return parse(f.read())
    except FileNotFoundError:
        return {}


def dump(records):
    lines = []
    for key, (kind, value) in records.items():
        if kind == "rows":
            lines.append("\n\t".join([key, *value]))
        elif kind == "error":
            sqlstate, message = value
            lines.append(f"{key}\t{error_header(sqlstate)}\t{escape(message)}")
        else:
            lines.append("\t".join([key, *value]))
    return "\n".join(lines) + "\n"


def fill(text, records):
    keys = iter(key for key, _ in recorded(text))
    out = []
    missing = 0
    for block in blocks(text):
        places = spots(block)
        if not places:
            out.append(block)
            continue
        found = records.get(next(keys))
        if not found:
            missing += 1
            out.append(block)
            continue
        kind, values = found
        if kind == "error":
            sqlstate, message = values
            start = head(block)
            sql = block[start + 1:block.index("----")]
            out.append([*block[:start], f"query {error_header(sqlstate)}", *sql, "----",
                        *message.split("\n")])
            continue
        if kind == "rows":
            line = table(block)
            out.append(block[:line] + values + block[line + 1:])
            continue
        filled = list(block)
        for (i, j), value in zip(places, values):
            cells = filled[i].split("\t")
            cells[j] = value
            filled[i] = "\t".join(cells)
        out.append(filled)
    return join(out), missing


def error_of(block):
    start = head(block)
    found = QUERY_ERROR.fullmatch(block[start])
    if not found:
        return None
    if found[2] is not None:
        return found[1], unescape(found[2])
    return found[1], "\n".join(block[block.index("----") + 1:])


def known(previous, error):
    if previous is None or previous[0] != "error":
        return False
    sqlstate, message = previous[1]
    return message == error[1] and sqlstate in (None, error[0])


def record(text, overridden, target, previous, engine, shared):
    want, got = blocks(text), blocks(overridden)
    if len(want) != len(got):
        sys.exit(f"{target} doesn't follow its generator")
    keys = iter(key for key, _ in recorded(text))
    records = {}
    ran = False
    for expected, actual in zip(want, got):
        places = spots(expected)
        if not places:
            continue
        key = next(keys)
        sql = expected[head(expected) + 1]
        if sql != actual[head(actual) + 1]:
            sys.exit(f"{target} doesn't follow its generator at {sql}")
        if owner(expected, shared) != engine:
            if key in previous:
                records[key] = previous[key]
            continue
        error = error_of(actual)
        if error is not None:
            records[key] = ("error", error)
            ran = True
            continue
        line = table(expected)
        if line is not None:
            if ROWS in actual:
                if key in previous:
                    records[key] = previous[key]
                continue
            records[key] = ("rows", actual[line:])
            ran = True
            continue
        values = []
        for i, j in places:
            cells = actual[i].split("\t") if i < len(actual) else []
            value = cells[j] if j < len(cells) else ""
            if value == PLACEHOLDER:
                break
            if not value:
                sys.exit(f"{target} can't record an empty value at {sql}")
            values.append(value)
        else:
            if len(values) > 1 and values[0] == "error":
                sys.exit(f"{target} can't record 'error' as the first of "
                         f"several values at {sql}")
            records[key] = ("values", values)
            ran = True
            continue
        if key in previous:
            records[key] = previous[key]
    return records if ran else None


def generate(generator):
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        filter(None, [os.path.dirname(os.path.abspath(__file__)),
                      env.get("PYTHONPATH")]))
    return subprocess.run([sys.executable, generator], check=True, env=env,
                          stdout=subprocess.PIPE, text=True).stdout


def show(generator, keys):
    records = load(generator[:-len(".py")] + ".recorded")
    for key, sql in recorded(generate(generator)):
        if keys and key not in keys:
            continue
        kind, value = records.get(key, ("missing", None))
        answer = ("not recorded" if kind == "missing" else
                  f"error: {error_text(value)}" if kind == "error" else
                  "\n".join(value) if kind == "rows" else "\t".join(value))
        print(f"{key}\t{answer}\n{sql}\n")


def main(command, generator, target, engine="serenedb"):
    text = generate(generator)
    path = generator[:-len(".py")] + ".recorded"
    base = os.path.join(os.path.dirname(os.path.abspath(__file__)), "generators")
    shared = os.path.relpath(os.path.abspath(generator), base).split(os.sep)[0] == "any"
    if command == "write":
        filled, missing = fill(text, load(path))
        pieces = parts(filled)
        outputs = ({target: filled} if len(pieces) == 1 else
                   {part_path(target, k): pieces[0] + body
                    for k, body in enumerate(pieces[1:], 1)})
        for stale in set(written(target)) - set(outputs):
            os.remove(stale)
        for out, content in outputs.items():
            write(out, content)
        if missing:
            print(f"{target}: {missing} queries have no value in {path}, "
                  "record them with scripts/ci/test.py --override", file=sys.stderr)
        return
    if not any(spots(block) for block in blocks(text)):
        return
    previous = load(path)
    records = record(text, assembled(text, target), target, previous, engine, shared)
    if records is None:
        print(f"{target} wasn't overridden, {path} is unchanged",
              file=sys.stderr)
        return
    queries = dict(recorded(text))
    fresh = [f"{key}\t{queries[key]}\n  {error_text(value)}"
             for key, (kind, value) in records.items()
             if kind == "error" and not known(previous.get(key), value)]
    if fresh and os.environ.get(NEW_ERRORS) != "1":
        sys.exit(f"{target} has queries that fail where {path} recorded "
                 f"something else; check them and record with "
                 f"{NEW_ERRORS}=1:\n" + "\n".join(fresh))
    write(path, dump(records))


if __name__ == "__main__":
    if sys.argv[1] == "show":
        show(sys.argv[2], set(sys.argv[3:]))
    else:
        main(*sys.argv[1:])
