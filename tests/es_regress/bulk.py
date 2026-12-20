import argparse
import hashlib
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
            "rest-api-spec/src/yamlRestTest/resources/rest-api-spec/test/bulk")
APIS = {"bulk", "cluster.health", "count", "get", "index", "indices.create", "indices.get",
        "indices.put_alias", "indices.refresh", "indices.stats", "search", "parallel_bulk"}
LOCAL_CASES = ("feeder", "spec")
MISSING = object()


class Request(NamedTuple):
    api: str
    params: dict
    headers: dict
    catch: str | None
    checks: list


def fetch(entry):
    digest, filename = entry.split()
    cache = Path.home() / ".cache" / "serenedb" / "es-regress" / REVISION
    path = cache / filename
    if path.exists():
        data = path.read_bytes()
    else:
        with urllib.request.urlopen(f"{UPSTREAM}/{filename}", timeout=15) as stream:
            data = stream.read()
    if hashlib.sha256(data).hexdigest() != digest:
        raise ValueError(f"wrong checksum for {path}")
    if not path.exists():
        cache.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=cache) as tmp:
            temp = Path(tmp) / filename
            temp.write_bytes(data)
            temp.replace(path)
    return path.stem, data


def cases():
    import yaml

    count = 0
    manifest = (HERE / "bulk.sha256").read_text().splitlines()
    with ThreadPoolExecutor(max_workers=4) as pool:
        for name, data in pool.map(fetch, manifest):
            for i, section in enumerate(yaml.safe_load_all(data), 1):
                (title, steps), = section.items()
                count += 1
                yield f"{name}.{i}", title, steps
    if count != 21:
        raise ValueError(f"expected 21 upstream sections, got {count}")
    for name in LOCAL_CASES:
        sections = yaml.safe_load((HERE / f"{name}.yml").read_text())
        for i, (title, steps) in enumerate(sections.items(), 1):
            yield f"{name}.{i}", title, steps


def requests(steps, version):
    grouped = []
    for step in steps:
        (op, spec), = step.items()
        if op == "requires":
            if set(spec) - {"test_runner_features", "cluster_features", "reason"} or (
                    set(spec.get("test_runner_features", [])) - {"contains"}):
                raise ValueError(f"unsupported requirement: {spec}")
            for feature in spec.get("cluster_features", []):
                if not feature.startswith("gte_v") or tuple(map(int, feature[5:].split("."))) > version:
                    raise ValueError(f"unmet cluster requirement: {feature}")
        elif op == "skip" and spec == {"features": "headers"}:
            continue
        elif op == "do":
            args = dict(spec)
            catch = args.pop("catch", None)
            headers = args.pop("headers", {})
            (api, params), = args.items()
            if api not in APIS or (headers and api != "bulk"):
                raise ValueError(f"unsupported request: {spec}")
            if api == "bulk" and catch is None:
                catch = "ok"
            grouped.append(Request(api, params, headers, catch, []))
        elif op in ("match", "contains", "gte", "lte", "is_false", "set"):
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
    for part in path.split("."):
        if isinstance(value, list) and part.isdigit() and int(part) < len(value):
            value = value[int(part)]
        elif isinstance(value, dict) and part in value:
            value = value[part]
        else:
            return MISSING
    return value


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def validate(status, body, catch, checks, stash):
    errors = {}
    if catch is None:
        ok = 200 <= status < 300
    elif catch.startswith("/") and catch.endswith("/"):
        reason = lookup(body, "error.reason")
        ok = 400 <= status < 500 and isinstance(reason, str) and re.search(catch[1:-1], reason)
    else:
        ok = status == {"ok": 200, "missing": 404, "bad_request": 400}[catch]
    if not ok:
        errors[0] = f"HTTP {status}, expected {catch or 'success'}"
    for i, (op, spec) in enumerate(checks, 1):
        if op == "is_false":
            path, expected = spec, False
        else:
            (path, expected), = spec.items()
        actual = lookup(body, path)
        if op == "is_false":
            ok = actual is MISSING or not actual
        elif actual is MISSING:
            ok = False
        elif op == "set":
            stash[expected] = actual
            continue
        elif op == "match":
            ok = encoded(actual) == encoded(expected)
        elif op == "contains":
            ok = isinstance(actual, str) and expected in actual
        elif op in ("gte", "lte"):
            ok = type(actual) in (float, int) and (actual >= expected if op == "gte" else actual <= expected)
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


def call(client, api, params, headers):
    from elasticsearch import ApiError, helpers

    try:
        if api == "parallel_bulk":
            results = list(helpers.parallel_bulk(client, raise_on_error=False, **params))
            return None, {"errors": any(not ok for ok, _ in results), "items": [item for _, item in results]}
        if api == "bulk" and (headers or "method" in params):
            response = raw_bulk(client, headers, **params)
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


def fields(body):
    output = {key: body[key] for key in ("_index", "_id", "status", "result", "found", "_source",
                                        "errors", "count", "acknowledged", "shards_acknowledged", "index",
                                        "executed_pipelines")
              if key in body}
    if "error" in body:
        error = body["error"]
        output["error"] = {"type": error["type"]} if isinstance(error, dict) else error
    if "get" in body:
        output["get"] = fields(body["get"])
    if "hits" in body:
        hits = body["hits"]
        output["hits"] = {"total": hits["total"], "hits": [fields(hit) for hit in hits["hits"]]}
    return output


def project(status, body, api, params, generated):
    row = {"http": status, **fields(body)}
    if "items" in body:
        row["items"] = []
        actions = operations(params["body"]) if api == "bulk" else iter(params["actions"])
        for entry in body["items"]:
            (action, value), = entry.items()
            if value["status"] >= 500:
                raise RuntimeError(f"{action} item failed: {value}")
            item = fields(value)
            meta = next(actions, {})
            if "_id" not in meta and isinstance(item.get("_id"), str) and item["_id"]:
                item["_id"] = {"generated": generated.setdefault(item["_id"], len(generated))}
            row["items"].append({action: item})
    return row


def metadata(body, prefix=""):
    for key in ("_version", "forced_refresh", "timed_out"):
        if key in body:
            yield prefix + key, body[key]
    for key in ("_seq_no", "_primary_term", "took", "ingest_took"):
        if key in body:
            yield prefix + key, type(body[key]) is int and body[key] >= 0
    for key, value in body.get("_shards", {}).items():
        if key in ("total", "successful", "skipped", "failed"):
            yield prefix + "_shards." + key, value if key == "failed" else type(value) is int and value >= 0
    if "get" in body:
        yield from metadata(body["get"], prefix + "get.")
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
        if not isinstance(body, dict):
            raise ValueError(f"{api} expected a JSON object, got {body!r}")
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


def compare(reference, serened, version, out, known):
    seen = set()
    differences = {}
    report = []
    verdicts = Counter()
    groups = defaultdict(Counter)
    matched = passed = functional = sections = blocked = 0
    for name, title, steps in cases():
        sections += 1
        commands = requests(steps, version)
        source = name.partition(".")[0]
        group = groups[source if source in LOCAL_CASES else "upstream"]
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
    summary = (f"{passed}/{sections} sections, {matched}/{len(seen)} steps match Elasticsearch, "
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
        for line in (HERE / "failing.txt").read_text().splitlines():
            key, value = line.split("\t")
            if key in known:
                raise ValueError(f"duplicate known difference: {key}")
            known[key] = json.loads(value)
        failed = compare(reference, serened, tuple(map(int, args.version.split("."))), args.out, known)
        return failed and not args.record


if __name__ == "__main__":
    sys.exit(main())
