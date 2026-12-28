import argparse
import hashlib
import itertools
import json
import operator
import os
import re
import sys
import tempfile
import urllib.request
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import NamedTuple

HERE = Path(__file__).resolve().parent
REVISION = "652adcbb4f0ec11fa3948fb0a1a1192149dcc5cf"
UPSTREAM = (f"https://raw.githubusercontent.com/elastic/elasticsearch/{REVISION}/"
            "rest-api-spec/src/yamlRestTest/resources/rest-api-spec/test")
LOCAL_CASES = {"bulk": ("feeder", "spec"), "indices": ("schema", "aliases"), "search": ("query", "read", "parameters")}
APIS = {"bulk", "cat.count", "cat.indices", "cluster.health", "cluster.put_settings", "count", "field_caps", "get",
        "index", "indices.close", "indices.create", "indices.delete", "indices.delete_alias", "indices.exists",
        "indices.exists_alias", "indices.get", "indices.get_alias", "indices.get_mapping", "indices.get_settings",
        "indices.put_alias", "indices.put_mapping", "indices.refresh", "indices.stats", "indices.update_aliases",
        "mget", "msearch", "parallel_bulk", "request", "search"}
CHECKS = {"match", "contains", "gte", "gt", "lte", "lt", "length", "is_true", "is_false", "set"}
CATCH = {"ok": 200, "bad_request": 400, "missing": 404, "conflict": 409}
FEATURES = {"allowed_warnings", "capabilities", "contains", "default_shards", "headers"}
# What two runs of the same server may answer differently.
VOLATILE = {"_scroll_id", "id", "pit_id"}
CAT_VOLATILE = {"creation.date", "creation.date.string", "dataset.size", "pri.store.size", "store.size", "uuid"}
SETTINGS_VOLATILE = {"creation_date", "creation_date_string", "provided_name", "routing", "uuid", "version"}
CAT_MASKS = ((r"\b\d{4}-\d\d-\d\dT[\d:.]+Z", "<date>"), (r"\b\d{13}\b", "<epoch>"),
             (r"\b\d+(\.\d+)?[kmg]?b\b", "<size>"), (r"(?<!\S)[\w-]{22}(?!\S)", "<uuid>"))
EXACT_META = ("_version", "forced_refresh", "timed_out")
NUMERIC_META = ("_seq_no", "_primary_term", "took", "ingest_took")
SCORES = ("_score", "max_score")
SEPARATE = {*VOLATILE, *EXACT_META, *NUMERIC_META, *SCORES, "_shards"}
SHAPES = {"indices.exists": bool, "indices.exists_alias": bool, "request": (dict, list, str, bool),
          "cat.count": (dict, list, str), "cat.indices": (dict, list, str)}
MISSING = object()


class Request(NamedTuple):
    api: str
    params: dict
    headers: dict
    catch: str | None
    checks: list


def fetch(entry):
    digest, filename = entry.split()
    path = Path.home() / ".cache" / "serenedb" / "es-regress" / REVISION / filename
    if path.exists():
        data = path.read_bytes()
    else:
        with urllib.request.urlopen(f"{UPSTREAM}/{filename}", timeout=15) as stream:
            data = stream.read()
    if hashlib.sha256(data).hexdigest() != digest:
        raise ValueError(f"wrong checksum for {path}")
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=path.parent) as tmp:
            temp = Path(tmp) / path.name
            temp.write_bytes(data)
            temp.replace(path)
    return filename.removesuffix(".yml").replace("/", "."), data


def sections(name, data):
    import yaml

    found = [item for part in yaml.safe_load_all(data) for item in (part or {}).items()]
    around = {title: steps for title, steps in found if title in ("setup", "teardown")}
    tests = [(title, steps) for title, steps in found if title not in around]
    for i, (title, steps) in enumerate(tests, 1):
        yield f"{name}.{i}", title, [*around.get("setup", ()), *steps, *around.get("teardown", ())]


def cases(unit):
    skips = dict(line.split("\t") for line in (HERE / "skips.txt").read_text().splitlines())
    unused = {name for name in skips if name.startswith(f"{unit}:")}
    manifest = (HERE / f"{unit}.sha256").read_text().splitlines()
    with ThreadPoolExecutor(max_workers=4) as pool:
        files = [*pool.map(fetch, manifest),
                 *((name, (HERE / f"{name}.yml").read_text()) for name in LOCAL_CASES[unit])]
    for filename, data in files:
        for name, title, steps in sections(filename.removeprefix(f"{unit}."), data):
            if (key := f"{unit}:{name}") in unused:
                unused.remove(key)
                continue
            yield name, title, steps
    if unused:
        raise ValueError(f"no such sections in skips.txt: {sorted(unused)}")


def listed(value):
    return value if isinstance(value, list) else [value]


def available(feature, version):
    # A named feature is in every build of the tests' own revision.
    return not feature.startswith("gte_v") or tuple(map(int, feature[5:].split("."))) <= version


def requests(steps, version):
    grouped = []
    for step in steps:
        (op, spec), = step.items()
        if op in ("requires", "skip"):
            runner = listed(spec.get("test_runner_features", [])) + listed(spec.get("features", []))
            known = {"test_runner_features", "features", "cluster_features", "capabilities", "reason"}
            if set(spec) - known or set(runner) - FEATURES or (op == "skip" and "capabilities" in spec):
                raise ValueError(f"unsupported requirement: {spec}")
            cluster = [available(feature, version) for feature in listed(spec.get("cluster_features", []))]
            if op == "skip" and any(cluster):
                return []
            if op == "requires" and not all(cluster):
                raise ValueError(f"unmet cluster requirement: {spec}")
        elif op == "do":
            args = dict(spec)
            catch = args.pop("catch", None)
            headers = args.pop("headers", {})
            args.pop("allowed_warnings", None)
            (api, params), = args.items()
            if api not in APIS or (headers and api != "bulk"):
                raise ValueError(f"unsupported request: {spec}")
            if api == "bulk" and catch is None:
                catch = "ok"
            grouped.append(Request(api, params or {}, headers, catch, []))
        elif op in CHECKS:
            grouped[-1].checks.append((op, spec))
        else:
            raise ValueError(f"unsupported step: {step}")
    if not grouped:
        raise ValueError("empty test")
    return grouped


def resolve(value, stash):
    if isinstance(value, dict):
        return {k: resolve(v, stash) for k, v in value.items()}
    if isinstance(value, list):
        return [resolve(v, stash) for v in value]
    if isinstance(value, str) and value.startswith("$"):
        return stash[value[1:]]
    return value


def lookup(value, path):
    if path in ("", "$body"):
        return value
    for part in re.split(r"(?<!\\)\.", path):
        part = part.replace("\\.", ".")
        if isinstance(value, list) and part.isdigit() and int(part) < len(value):
            value = value[int(part)]
        elif isinstance(value, dict) and part in value:
            value = value[part]
        else:
            return MISSING
    return value


def pattern(value):
    if isinstance(value, str) and len(text := value.strip()) > 1 and text[0] == text[-1] == "/":
        return text[1:-1]
    return None


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def causes(error):
    while isinstance(error, dict):
        for cause in (error, *error.get("root_cause", ())):
            yield f"{cause.get('type')}: {cause.get('reason')}"
        error = error.get("caused_by")


def validate(status, body, catch, checks, stash):
    errors = {}
    if catch is None:
        ok = 200 <= status < 300 or (isinstance(body, bool) and status == 404)
    elif (regex := pattern(catch)) is not None:
        ok = 400 <= status < 500 and any(re.search(regex, cause) for cause in causes(lookup(body, "error")))
    else:
        ok = status == CATCH[catch]
    if not ok:
        errors[0] = f"HTTP {status}, expected {catch or 'success'}"
    for i, (op, spec) in enumerate(checks, 1):
        if op in ("is_true", "is_false"):
            path, expected = spec, op == "is_true"
        else:
            (path, expected), = spec.items()
            expected = resolve(expected, stash) if op != "set" else expected
        actual = lookup(body, path)
        if op == "is_false":
            ok = actual is MISSING or not actual
        elif actual is MISSING:
            ok = False
        elif op == "is_true":
            ok = actual not in (None, False, "", "false", "0")
        elif op == "set":
            stash[expected] = actual
            continue
        elif op == "match":
            regex = pattern(expected)
            ok = (encoded(actual) == encoded(expected) if regex is None else
                  isinstance(actual, str) and re.search(regex, actual, re.VERBOSE))
        elif op == "contains":
            ok = isinstance(actual, str) and expected in actual
        elif op == "length":
            ok = isinstance(actual, (dict, list, str)) and len(actual) == expected
        elif op in ("gte", "gt", "lte", "lt"):
            compared = {"gte": operator.ge, "gt": operator.gt, "lte": operator.le, "lt": operator.lt}[op]
            ok = type(actual) in (float, int) and compared(actual, expected)
        else:
            raise ValueError(f"unsupported assertion: {op}")
        if not ok:
            seen = "missing" if actual is MISSING else encoded(actual)
            errors[i] = f"{path}: {seen}, expected {op} {encoded(expected)}"
    return errors


def raw_bulk(client, headers, body, method="POST", index=None, **query):
    if method not in ("POST", "PUT"):
        raise ValueError(f"unsupported bulk method: {method}")
    path = "/_bulk" if index is None else f"/{index}/_bulk"
    return client.perform_request(method, path, body=body, params=query, headers={
        "Accept": "application/json", "Content-Type": "application/x-ndjson", **headers})


def raw(client, method, path, body=None, **query):
    ndjson = isinstance(body, str)
    return client.perform_request(method, path, body=body, params=query, headers={
        "Accept": "application/json", **({"Content-Type": "application/x-ndjson" if ndjson else "application/json"}
                                         if body is not None else {})})


def call(client, api, params, headers):
    from elasticsearch import ApiError, helpers

    try:
        if api == "parallel_bulk":
            results = list(helpers.parallel_bulk(client, raise_on_error=False, **params))
            return None, {"errors": any(not ok for ok, _ in results), "items": [item for _, item in results]}
        if api == "bulk" and (headers or "method" in params):
            response = raw_bulk(client, headers, **params)
        elif api == "request":
            response = raw(client, **params)
        else:
            response = operator.attrgetter(api)(client)(**params)
    except ApiError as exc:
        response = exc
    return response.meta.status, response.body


def operations(body):
    lines = iter(body.splitlines() if isinstance(body, str) else body)
    for line in lines:
        if isinstance(line, str):
            line = json.loads(line)
        (action, meta), = line.items()
        yield meta
        if action != "delete":
            next(lines)


def ordered(hits):
    """Without a sort, the order of documents with the same score is nobody's promise."""
    if any("sort" in hit for hit in hits):
        return hits
    return [hit for _, tie in itertools.groupby(hits, lambda hit: hit.get("_score"))
            for hit in sorted(tie, key=lambda hit: (encoded(hit.get("_source")), hit["_index"], hit["_id"]))]


def settings(value):
    index = value.get("index")
    return {**value, "index": {k: v for k, v in index.items() if k not in SETTINGS_VOLATILE}} if index else value


def named(value):
    return isinstance(value, str) and value != ""


def fields(body, generated=None):
    output = {}
    for key, value in body.items():
        if key in SEPARATE:
            continue
        if key == "error" and isinstance(value, dict):
            value = {"type": value["type"]}
        elif key == "get":
            value = fields(value)
        elif key == "hits" and isinstance(value, dict):
            value = {**{k: v for k, v in value.items() if k not in SEPARATE},
                     "hits": [fields(hit, generated) for hit in ordered(value["hits"])]}
        elif key in ("responses", "docs") and isinstance(value, list):
            value = [fields(entry, generated) for entry in value]
        elif key == "_id" and generated and value in generated:
            value = {"generated": generated[value]}
        elif isinstance(value, dict) and isinstance(value.get("settings"), dict):
            value = {**value, "settings": settings(value["settings"])}
        output[key] = value
    return output


def table(body, params):
    if isinstance(body, list):
        rows = [{k: v for k, v in row.items() if k not in CAT_VOLATILE} for row in body]
    else:
        for mask, name in CAT_MASKS:
            body = re.sub(mask, name, body)
        rows = [" ".join(line.split()) for line in body.splitlines()]
    return rows if "s" in params else sorted(rows, key=encoded)


def project(status, body, api, params, generated):
    if not isinstance(body, dict):
        return {"http": status, "body": body if isinstance(body, bool) else table(body, params)}
    if api in ("cluster.health", "indices.stats") and "error" not in body:
        return {"http": status, **{key: body[key] for key in ("status",) if key in body}}
    if api == "index" and "id" not in params and named(body.get("_id")):
        generated.setdefault(body["_id"], len(generated))
    if any(entry.get("status", 0) >= 500 for entry in body.get("responses", [])):
        raise RuntimeError(f"{api} item failed: {body}")
    row = {"http": status, **fields(body, generated)}
    if "items" in body:
        row["items"] = []
        actions = operations(params["body"]) if "body" in params else iter(params["actions"])
        for entry in body["items"]:
            (action, value), = entry.items()
            if value["status"] >= 500:
                raise RuntimeError(f"{action} item failed: {value}")
            item = fields(value)
            meta = next(actions, {})
            if "_id" not in meta and named(item.get("_id")):
                item["_id"] = {"generated": generated.setdefault(item["_id"], len(generated))}
            row["items"].append({action: item})
    return row


def metadata(body, prefix=""):
    if not isinstance(body, dict):
        return
    for key in EXACT_META:
        if key in body:
            yield prefix + key, body[key]
    for key in NUMERIC_META:
        if key in body:
            yield prefix + key, type(body[key]) is int and body[key] >= 0
    for key in VOLATILE:
        if key in body:
            yield prefix + key, named(body[key])
    for key in SCORES:
        if key in body:
            yield prefix + key, body[key] and float(f"{body[key]:.4g}")
    for key, value in (body.get("_shards") or {}).items():
        if key in ("total", "successful", "skipped", "failed"):
            yield prefix + "_shards." + key, value if key == "failed" else type(value) is int and value >= 0
    for key in ("get", "hits"):
        if isinstance(body.get(key), dict):
            yield from metadata(body[key], f"{prefix}{key}.")
    for key in ("responses", "docs", "hits"):
        if isinstance(body.get(key), list):
            entries = ordered(body[key]) if key == "hits" else body[key]
            for i, entry in enumerate(entries):
                yield from metadata(entry, f"{prefix}{key}.{i}.")
    for i, item in enumerate(body.get("items", [])):
        (action, value), = item.items()
        yield from metadata(value, f"items.{i}.{action}.")


def metadata_diff(expected, actual):
    left = dict(metadata(expected))
    right = dict(metadata(actual))
    return {key: [left.get(key, "missing"), right.get(key, "missing")]
            for key in sorted(left.keys() | right.keys())
            if key not in left or key not in right or encoded(left[key]) != encoded(right[key])}


def execute(client, commands):
    stash = {}
    generated = {}
    for api, params, headers, catch, checks in commands:
        try:
            resolved = resolve(params, stash)
        except KeyError as exc:
            yield {"blocked": "missing $" + exc.args[0]}, None, {}
            continue
        status, body = call(client, api, resolved, headers)
        if status is not None and (status >= 500 or status in (401, 403)):
            raise RuntimeError(f"{api} HTTP {status}: {body}")
        if not isinstance(body, SHAPES.get(api, dict)):
            raise ValueError(f"{api}: not the expected JSON object, table or existence, but {body!r}")
        errors = validate(status if status is not None else 200, body, catch, checks, stash)
        yield project(status, body, api, resolved, generated), body, errors


def indices(client):
    return [row["index"] for row in client.cat.indices(format="json") if not row["index"].startswith(".")]


def reference_run(client, name, commands):
    rows = []
    for command, result in zip(commands, execute(client, commands), strict=True):
        row, body, errors = result
        if errors or "blocked" in row:
            raise RuntimeError(f"Elasticsearch failed {name} {command.api}: {errors} {body}")
        rows.append(result)
    return rows


def difference(prior, same, actual, errors, meta):
    if same and not meta:
        return ("FIXED" if prior else "PASS"), None
    observed = {"response": actual, "failed": list(errors)}
    if meta:
        observed["metadata"] = meta
    if prior is None:
        return "NEW", observed
    if (encoded(actual) == encoded(prior["response"]) and errors.keys() <= set(prior["failed"])
            and all(encoded(pair) == encoded(prior.get("metadata", {}).get(k)) for k, pair in meta.items())):
        return "KNOWN", observed
    return "CHANGED", observed


def compare(unit, reference, serened, version, out, known):
    seen = set()
    differences = {}
    report = []
    verdicts = Counter()
    groups = defaultdict(Counter)
    matched = passed = functional = total = blocked = 0
    for name, title, steps in cases(unit):
        commands = requests(steps, version)
        if not commands:
            continue
        total += 1
        source = name.partition(".")[0]
        group = groups[source if source in LOCAL_CASES[unit] else "upstream"]
        print(f"{name} {title}", flush=True)
        reference_rows = reference_run(reference, name, commands)
        rows = zip(commands, reference_rows, execute(serened, commands), strict=True)
        report.append(f"\n{name} {title}")
        clean = True
        for i, (command, ref, actual) in enumerate(rows, 1):
            key = f"{name}.{i} {command.api}"
            if key in seen:
                raise ValueError(f"duplicate step {key}")
            seen.add(key)
            expected, ref_body, _ = ref
            got, body, errors = actual
            meta = metadata_diff(ref_body, body) if body is not None and expected["http"] == got["http"] else {}
            same = encoded(got) == encoded(expected) and not errors
            verdict, mismatch = difference(known.get(key), same, got, errors, meta)
            verdicts[verdict] += 1
            result = {"verdict": verdict, "api": command.api, "params": command.params,
                      "elasticsearch": ref_body, "serenedb": body,
                      "expected": expected, "actual": got, "assertions": errors, "metadata": meta}
            (out / f"{name}.{i}.json").write_text(json.dumps(result, indent=2) + "\n")
            functional += same
            group["total"] += 1
            group["functional"] += same
            if mismatch is None:
                matched += 1
                group["strict"] += 1
                report.append(f"  {verdict} {key}")
                continue
            differences[key] = mismatch
            if "blocked" in got:
                blocked += 1
                verdict += " BLOCKED"
            report.append(f"  {verdict} {key}")
            if not same:
                report.append(f"    Elasticsearch {encoded(expected)}\n    SereneDB      {encoded(got)}")
            for path, (want, found) in meta.items():
                report.append(f"    {path}: Elasticsearch {encoded(want)}, SereneDB {encoded(found)}")
            report.extend(f"    [{n}] {error}" for n, error in errors.items())
            clean = False
        passed += clean
        for client in (reference, serened):
            for index in indices(client):
                client.indices.delete(index=index)
    stale = known.keys() - seen
    report.extend(f"  MISSING {key}" for key in sorted(stale))
    summary = (f"{passed}/{total} sections, {matched}/{len(seen)} steps match Elasticsearch, "
               f"{functional - matched} more differ only in metadata, {blocked} blocked, "
               f"{verdicts['NEW']} new, {verdicts['CHANGED']} changed, {verdicts['FIXED']} fixed, "
               f"{len(stale)} missing steps")
    breakdown = [f"{name}: {n['strict']}/{n['total']} strict, {n['functional']}/{n['total']} functional"
                 for name, n in groups.items()]
    (out / "summary.txt").write_text("\n".join([summary, *breakdown, *report]) + "\n")
    (out / "failing.txt").write_text("".join(f"{key}\t{encoded(value)}\n" for key, value in differences.items()))
    print(summary)
    return bool(verdicts["NEW"] or verdicts["CHANGED"] or stale)


def main():
    from elasticsearch import Elasticsearch

    parser = argparse.ArgumentParser()
    parser.add_argument("unit", choices=LOCAL_CASES)
    parser.add_argument("--version", required=True)
    parser.add_argument("--reference", required=True)
    parser.add_argument("--serened", required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--record", action="store_true")
    args = parser.parse_args()
    args.out.mkdir(exist_ok=True, parents=True)
    with (Elasticsearch(args.reference, basic_auth=("elastic", os.environ["ES_REGRESS_PASSWORD"]),
                        max_retries=0, request_timeout=30) as reference,
          Elasticsearch(args.serened, basic_auth=("postgres", ""), max_retries=0,
                        request_timeout=30 * float(os.environ["SDB_SLOWDOWN"])) as serened):
        version = reference.info()["version"]
        if version["number"] != args.version or version["build_hash"] != REVISION:
            raise RuntimeError(f"wrong Elasticsearch reference: {version}")
        if indices(reference) or indices(serened):
            raise RuntimeError("expected fresh servers")
        known = {}
        for line in (HERE / "failing" / f"{args.unit}.txt").read_text().splitlines():
            key, value = line.split("\t")
            if key in known:
                raise ValueError(f"duplicate known difference: {key}")
            known[key] = json.loads(value)
        failed = compare(args.unit, reference, serened, tuple(map(int, args.version.split("."))), args.out, known)
        return failed and not args.record


if __name__ == "__main__":
    sys.exit(main())
