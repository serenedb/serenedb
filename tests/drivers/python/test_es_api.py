"""ES-compatible REST API tests (index lifecycle).

Exercises the es_*() table functions through the thin HTTP handlers:
create/exists/mapping/_cat/delete plus every error envelope. Skipped
wholesale when no Elasticsearch endpoint is configured (SDB_DRV_ES_PORT).
"""

from __future__ import annotations

import base64
import json
import os
import socket
import struct
from concurrent.futures import ThreadPoolExecutor
from itertools import product
from pathlib import Path
from threading import Barrier

import psycopg
import pytest
from elasticsearch import BadRequestError, ConflictError, Elasticsearch, NotFoundError, helpers
from spec_loader import conn_kwargs

HOST = os.environ.get("SDB_DRV_HOST", "localhost")
PORT = int(os.environ.get("SDB_DRV_ES_PORT", "9200"))
USER = os.environ.get("SDB_DRV_USER", "postgres")
PASSWORD = os.environ.get("SDB_DRV_PASSWORD", "")

AUTH = "Basic " + base64.b64encode(f"{USER}:{PASSWORD}".encode()).decode()

INDEX = "drv_es_lifecycle"

MAPPINGS = {
    "mappings": {
        "properties": {
            "title": {"type": "text"},
            "author": {"type": "keyword"},
            "year": {"type": "integer"},
            "rating": {"type": "double"},
            "published": {"type": "date"},
            "in_print": {"type": "boolean"},
        }
    }
}


def _authorize(conn):
    send = conn.request

    def request(method, url, body=None, headers=None, **kwargs):
        merged = {"Authorization": AUTH}
        merged.update(headers or {})
        return send(method, url, body=body, headers=merged, **kwargs)

    conn.request = request
    return conn


def _reachable() -> bool:
    try:
        with socket.create_connection((HOST, PORT), timeout=2):
            return True
    except OSError:
        return False


pytestmark = pytest.mark.skipif(
    not _reachable(), reason=f"no HTTP endpoint at {HOST}:{PORT}"
)


@pytest.fixture()
def conn():
    import http.client

    c = http.client.HTTPConnection(HOST, PORT, timeout=600)
    yield _authorize(c)
    c.close()


@pytest.fixture()
def index(conn):
    """A fresh index for one test; dropped afterwards."""
    _request(conn, "DELETE", f"/{INDEX}")
    status, body = _request(conn, "PUT", f"/{INDEX}", MAPPINGS)
    assert status == 200, body
    yield INDEX
    _request(conn, "DELETE", f"/{INDEX}")


def _request(conn, method, path, body=None):
    payload = json.dumps(body) if body is not None else None
    headers = {"Content-Type": "application/json"} if payload else {}
    conn.request(method, path, body=payload, headers=headers)
    response = conn.getresponse()
    raw = response.read()
    parsed = json.loads(raw) if raw else None
    return response.status, parsed


@pytest.fixture()
def client():
    with Elasticsearch(f"http://{HOST}:{PORT}", basic_auth=(USER, PASSWORD),
                       max_retries=0, request_timeout=30) as es:
        yield es


def test_es9_client(client):
    assert client.ping()
    assert client.info()["version"]["number"] == "9.6.0"
    name = "drv_es_client"
    assert not client.indices.exists(index=name)
    assert client.indices.create(index=name, **MAPPINGS)["acknowledged"]
    try:
        assert client.indices.exists(index=name)
        assert client.indices.get_mapping(index=name)[name] == MAPPINGS
        actions = ({"_index": name, "_id": str(i),
                    "_source": {"title": "blue sky", "year": 2000 + i}}
                   for i in range(24))
        items = list(helpers.parallel_bulk(client, actions, thread_count=3,
                                          chunk_size=4, refresh=True))
        assert [item["index"]["_id"] for ok, item in items if ok] == [
            str(i) for i in range(24)]
        assert client.get(index=name, id="4")["_source"]["year"] == 2004
        assert client.count(index=name)["count"] == 24
        hits = client.search(index=name, query={"match": {"title": "blue"}},
                             sort=[{"year": "desc"}], size=3)["hits"]
        assert hits["total"] == {"value": 24, "relation": "eq"}
        assert [hit["_id"] for hit in hits["hits"]] == ["23", "22", "21"]
    finally:
        client.indices.delete(index=name)
    assert not client.indices.exists(index=name)


def test_create_index(conn):
    _request(conn, "DELETE", "/drv_es_create")
    status, body = _request(conn, "PUT", "/drv_es_create", MAPPINGS)
    assert status == 200
    assert body == {
        "acknowledged": True,
        "shards_acknowledged": True,
        "index": "drv_es_create",
    }
    status, body = _request(conn, "DELETE", "/drv_es_create")
    assert status == 200
    assert body == {"acknowledged": True}


def test_create_index_no_body(conn):
    _request(conn, "DELETE", "/drv_es_nobody")
    status, body = _request(conn, "PUT", "/drv_es_nobody")
    assert status == 200
    assert body["acknowledged"] is True
    status, body = _request(conn, "GET", "/drv_es_nobody/_mapping")
    assert status == 200
    assert body == {"drv_es_nobody": {"mappings": {}}}
    _request(conn, "DELETE", "/drv_es_nobody")


def test_create_existing_index_conflicts(conn, index):
    status, body = _request(conn, "PUT", f"/{index}", MAPPINGS)
    assert status == 400
    assert body["error"]["type"] == "resource_already_exists_exception"
    assert body["status"] == 400


def test_index_exists(conn, index):
    conn.request("HEAD", f"/{index}")
    response = conn.getresponse()
    response.read()
    assert response.status == 200

    conn.request("HEAD", "/drv_es_missing")
    response = conn.getresponse()
    response.read()
    assert response.status == 404


def test_get_mapping_round_trip(conn, index):
    status, body = _request(conn, "GET", f"/{index}/_mapping")
    assert status == 200
    # ES normalizes: properties come back alphabetical, type-only fields
    # unchanged. text vs keyword survives the round trip.
    assert body == {index: MAPPINGS}


def test_mapping_missing_index(conn):
    status, body = _request(conn, "GET", "/drv_es_missing/_mapping")
    assert status == 404
    assert body["error"]["type"] == "index_not_found_exception"
    assert "drv_es_missing" in body["error"]["reason"]


def test_delete_missing_index(conn):
    status, body = _request(conn, "DELETE", "/drv_es_missing")
    assert status == 404
    assert body["error"]["type"] == "index_not_found_exception"


def test_invalid_index_name(conn):
    for bad in ["BadCase", "_leading", "x" * 256]:
        status, body = _request(conn, "PUT", f"/{bad}")
        assert status == 400, bad
        assert body["error"]["type"] == "invalid_index_name_exception", bad


def test_invalid_mapping_type(conn):
    status, body = _request(
        conn,
        "PUT",
        "/drv_es_badtype",
        {"mappings": {"properties": {"f": {"type": "geo_shape"}}}},
    )
    assert status == 400
    assert body["error"]["type"] == "mapper_parsing_exception"
    assert "geo_shape" in body["error"]["reason"]


def test_invalid_mapping_field(conn):
    status, body = _request(
        conn,
        "PUT",
        "/drv_es_badfield",
        {"mappings": {"properties": {"_id": {"type": "long"}}}},
    )
    assert status == 400
    assert body["error"]["type"] == "mapper_parsing_exception"


def test_malformed_body(conn):
    conn.request(
        "PUT",
        "/drv_es_badjson",
        body="not json at all",
        headers={"Content-Type": "application/json"},
    )
    response = conn.getresponse()
    body = json.loads(response.read())
    assert response.status == 400
    assert body["error"]["type"] == "mapper_parsing_exception"


def test_cat_indices(conn, index):
    conn.request("GET", "/_cat/indices")
    response = conn.getresponse()
    assert response.status == 200
    text = response.read().decode()
    line = next(l for l in text.splitlines() if f" {index} " in l)
    cols = line.split()
    assert cols[0] == "green"
    assert cols[1] == "open"
    assert cols[2] == index

    status, body = _request(conn, "GET", "/_cat/indices?format=json")
    assert status == 200
    row = next(r for r in body if r["index"] == index)
    assert row["health"] == "green"
    assert row["status"] == "open"
    assert row["docs.count"] == "0"


# --- write path: _bulk / _doc / _refresh / get / count ----------------------


def _bulk(conn, index, payload, refresh=False):
    path = f"/{index}/_bulk" if index else "/_bulk"
    if refresh:
        path += "?refresh=true"
    conn.request(
        "POST",
        path,
        body=payload,
        headers={"Content-Type": "application/x-ndjson"},
    )
    response = conn.getresponse()
    return response.status, json.loads(response.read())


def test_bulk_index_and_create(conn, index):
    payload = (
        '{"index":{"_id":"1"}}\n'
        '{"title":"The Pelican Brief","author":"john","year":1992,'
        '"rating":4.5,"published":"1992-02-01T00:00:00Z","in_print":true}\n'
        '{"create":{}}\n'
        '{"title":"A Time to Kill","year":1989,"published":612918000000}\n'
        '{"index":{"_id":"3","_index":"%s"}}\n'
        '{"title":"The Firm","unmapped_extra":"source only"}\n'
        '{"index":{"_id" : "q\\"uo\\\\te\\u00e9" }}\n'
        '{"title":"Escaped"}\n'
    ) % index
    status, body = _bulk(conn, index, payload, refresh=True)
    assert status == 200
    assert body["errors"] is False
    assert len(body["items"]) == 4
    assert body["items"][3]["index"]["_id"] == 'q"uo\\teé'
    first = body["items"][0]["index"]
    assert first["_id"] == "1"
    assert first["status"] == 201
    assert first["result"] == "created"
    created = body["items"][1]["create"]
    assert len(created["_id"]) == 20  # autogenerated
    assert body["items"][2]["index"]["_id"] == "3"

    status, body = _request(conn, "GET", f"/{index}/_count")
    assert status == 200
    assert body["count"] == 4


def test_bulk_response_length(conn, index):
    payload = []
    for i in range(513):
        payload.append(json.dumps({"index": {"_id": f'{i}"\\é'}} if i % 2 else {"create": {}}))
        payload.append("{}")
    conn.request("POST", f"/{index}/_bulk?refresh=true", body="\n".join(payload) + "\n",
                 headers={"Content-Type": "application/x-ndjson"})
    response = conn.getresponse()
    body = response.read()
    assert response.status == 200
    assert int(response.getheader("Content-Length")) == len(body) > 65536
    items = json.loads(body)["items"]
    assert len(items) == 513
    for i, row in enumerate(items):
        item = row["index" if i % 2 else "create"]
        assert item["_index"] == index and item["status"] == 201
        if i % 2:
            assert item["_id"] == f'{i}"\\é'
        else:
            assert len(item["_id"]) == 20
    assert _request(conn, "GET", f"/{index}/_count")[1]["count"] == len(items)


@pytest.mark.parametrize("low, high", [("b", "d"), ("a" * 510 + "b", "a" * 510 + "d"),
                                       ("α", "🚀")])
def test_bulk_create_id_boundaries(client, index, low, high):
    def create(*keys):
        response = client.bulk(index=index, operations=[
            item for key in keys for item in ({"create": {"_id": key}}, {"title": key})
        ])
        return [(item["create"]["_id"], item["create"]["status"]) for item in response["items"]]

    assert create(high, low) == [(high, 201), (low, 201)]
    assert create("0", "1") == [("0", 201), ("1", 201)]
    assert create(high + "z", high + "a") == [(high + "z", 201), (high + "a", 201)]
    assert create(low, "2") == [(low, 409), ("2", 201)]
    assert create(high + "0", high) == [(high + "0", 201), (high, 409)]
    assert create("3", "3") == [("3", 201), ("3", 409)]
    assert client.count(index=index)["count"] == 9


def test_bulk_create_spanning_existing_ids(conn, index):
    existing = {100001, 116001, 131999}
    status, body = _bulk(conn, index, "".join(
        '{"create":{"_id":"%d"}}\n{"year":1}\n' % key for key in sorted(existing)))
    assert status == 200 and not body["errors"]
    keys = range(131999, 100000, -2)
    status, body = _bulk(conn, index, "".join(
        '{"create":{"_id":"%d"}}\n{"year":2}\n' % key for key in keys))
    assert status == 200 and body["errors"]
    assert [(row["create"]["_id"], row["create"]["status"]) for row in body["items"]] == [
        (str(key), 409 if key in existing else 201) for key in keys]
    assert _request(conn, "GET", f"/{index}/_count")[1]["count"] == len(keys)
    for key in existing:
        assert _request(conn, "GET", f"/{index}/_doc/{key}")[1]["_source"]["year"] == 1


@pytest.mark.parametrize("as_bulk", [True, False], ids=["bulk", "single"])
def test_es9_update_sequence(client, index, as_bulk):
    def update(**request):
        if as_bulk:
            response = client.bulk(index=index, refresh=True, operations=[
                {"update": {"_id": "article"}}, request])
            assert response["errors"] is False, response
            return response["items"][0]["update"]["result"]
        return client.update(index=index, id="article", refresh=True, **request)["result"]

    doc = {"title": "Original", "year": 2024, "author": "Ann"}
    assert update(doc=doc, doc_as_upsert=True) == "created"
    assert update(doc={"year": 2024}) == "noop"
    assert update(doc={"year": 2024}, detect_noop=False) == "updated"
    assert update(doc={"year": 2026, "author": None, "extra": "Added"}) == "updated"
    assert client.get(index=index, id="article")["_source"] == {
        "title": "Original", "year": 2026, "author": None, "extra": "Added"}
    assert client.count(index=index, query={"term": {"year": 2026}})["count"] == 1
    assert update(doc={"title": "Revised"}, upsert={"title": "Not used"}) == "updated"
    assert client.count(index=index, query={"match": {"title": "original"}})["count"] == 0
    assert client.count(index=index, query={"match": {"title": "revised"}})["count"] == 1


def test_es9_update_missing(client, index):
    from elasticsearch import NotFoundError

    with pytest.raises(NotFoundError) as exc:
        client.update(index=index, id="missing", doc={"year": 1})
    assert exc.value.body["error"]["type"] == "document_missing_exception"
    assert client.update(index=index, id="a", doc={"year": 2},
                         upsert={"year": 1})["result"] == "created"
    assert client.get(index=index, id="a")["_source"] == {"year": 1}
    assert client.update(index=index, id="b", doc={"title": "First"},
                         doc_as_upsert=True)["result"] == "created"
    assert client.get(index=index, id="b")["_source"] == {"title": "First"}


def test_es9_mixed_updates(client, index):
    reply = client.bulk(index=index, refresh=True, operations=[
        {"index": {"_id": "a"}}, {"title": "A", "year": 2024},
        {"update": {"_id": "a"}}, {"doc": {"year": 2025}},
        {"update": {"_id": "b"}}, {"doc": {"year": 1}},
        {"update": {"_id": "c"}}, {"doc": {"year": 2}, "doc_as_upsert": True},
        {"update": {"_id": "d"}}, {"doc": {}, "upsert": {"year": 3}},
        {"update": {"_id": "a"}}, {"doc": {"year": "wrong"}},
        {"update": {"_id": "c"}}, {"doc": {"year": 2}},
        {"delete": {"_id": "d"}},
        {"update": {"_id": "d"}}, {"doc": {"title": "D"}, "doc_as_upsert": True}])
    assert reply["errors"] is True
    rows = [next(iter(row.values())) for row in reply["items"]]
    assert [(r["status"], r.get("result") or r["error"]["type"]) for r in rows] == [
        (201, "created"), (200, "updated"), (404, "document_missing_exception"),
        (201, "created"), (201, "created"), (400, "document_parsing_exception"),
        (200, "noop"), (200, "deleted"), (201, "created")]
    docs = client.mget(index=index, ids=["a", "b", "c", "d"])["docs"]
    assert [doc.get("_source") for doc in docs] == [
        {"title": "A", "year": 2025}, None, {"year": 2}, {"title": "D"}]


def test_es9_update_siblings(client, index):
    size = 2600
    assert helpers.bulk(client, ({"_index": index, "_id": str(i),
                                  "title": f"book {i}", "year": i} for i in range(size)))[0] == size
    actions = ({"_index": index, "_op_type": "update", "_id": str(i),
                "doc": {"year": i + 10}} for i in reversed(range(size)))
    assert helpers.bulk(client, actions, chunk_size=size, refresh=True)[0] == size
    docs = client.mget(index=index, ids=[str(i) for i in range(size)])["docs"]
    assert [doc["_source"] for doc in docs] == [
        {"title": f"book {i}", "year": i + 10} for i in range(size)]


@pytest.fixture()
def source_only_index(client):
    name = "drv_es_update_objects"
    client.indices.create(index=name, mappings={"dynamic": False})
    try:
        yield name
    finally:
        client.indices.delete(index=name)


@pytest.mark.parametrize("as_bulk", [True, False], ids=["bulk", "single"])
def test_es9_update_objects(client, source_only_index, as_bulk):
    index = source_only_index
    client.index(index=index, id="a", document={
        "owner": {"name": "A", "props": {"x": 1, "y": True}}, "tags": ["old"], "key": 1})
    changes = {"owner": {"props": {"x": None, "z": 2}}, "tags": ["new"], "key": {"k": 3}}
    if as_bulk:
        result = client.bulk(index=index, operations=[{"update": {"_id": "a"}}, {"doc": changes}])
        assert result["items"][0]["update"]["result"] == "updated"
    else:
        assert client.update(index=index, id="a", doc=changes)["result"] == "updated"
    assert client.get(index=index, id="a")["_source"] == {
        "owner": {"name": "A", "props": {"x": None, "y": True, "z": 2}},
        "tags": ["new"], "key": {"k": 3}}
    assert client.update(index=index, id="a", doc=changes)["result"] == "noop"


def test_es9_update_concurrency(client, index):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    writers, rounds = 6, 20
    client.index(index=index, id="shared", document={})
    barrier = Barrier(writers, timeout=10)

    def update(writer):
        barrier.wait()
        for i in range(rounds):
            change = {"doc": {f"{writer}-{i}": i}, "doc_as_upsert": True}
            if writer % 2:
                reply = client.update(index=index, id="shared", **change)
                assert reply["result"] == "updated"
            else:
                reply = client.bulk(index=index, operations=[
                    {"update": {"_id": "shared"}}, change,
                    {"update": {"_id": f"own-{writer}"}}, change])
                assert not reply["errors"], reply

    with ThreadPoolExecutor(max_workers=writers) as pool:
        list(pool.map(update, range(writers)))
    assert client.get(index=index, id="shared")["_source"] == {
        f"{writer}-{i}": i for writer in range(writers) for i in range(rounds)}
    for writer in range(0, writers, 2):
        assert client.get(index=index, id=f"own-{writer}")["_source"] == {
            f"{writer}-{i}": i for i in range(rounds)}


@pytest.mark.parametrize("invalid", [
    {"doc": []}, {}, {"doc_as_upsert": True}, {"doc": {}, "upsert": 3},
    {"doc": {}, "detect_noop": 42}, {"unexpected": True},
])
def test_es9_update_invalid(client, index, invalid):
    from elasticsearch import BadRequestError

    client.index(index=index, id="keep", document={"title": "Original"})
    with pytest.raises(BadRequestError):
        client.perform_request("POST", f"/{index}/_update/keep", body=invalid,
                               headers={"content-type": "application/json"})
    assert client.get(index=index, id="keep")["_source"] == {"title": "Original"}


@pytest.mark.parametrize("method,route,params", [
    ("POST", "_update", "if_seq_no=444&if_primary_term=2"),
    ("POST", "_update", "op_type=create"),
    ("PUT", "_doc", "if_seq_no=444&if_primary_term=2"),
    ("DELETE", "_doc", "version=1234"),
])
def test_unsupported_write_conditions(client, index, method, route, params):
    from elasticsearch import BadRequestError

    client.index(index=index, id="keep", document={"year": 2025})
    body = {"doc": {"year": 2026}} if route == "_update" else {"year": 2026}
    with pytest.raises(BadRequestError):
        client.perform_request(method, f"/{index}/{route}/keep?{params}",
                               body=None if method == "DELETE" else body,
                               headers={"content-type": "application/json"})
    assert client.get(index=index, id="keep")["_source"] == {"year": 2025}


def test_es9_update_retry_on_conflict(client, index):
    client.index(index=index, id="a", document={"year": 2025})
    reply = client.update(index=index, id="a", doc={"year": 2026}, retry_on_conflict=3)
    assert reply["result"] == "updated"
    reply = client.bulk(operations=[
        {"update": {"_index": index, "_id": "a", "retry_on_conflict": 1}},
        {"doc": {"title": "Ada"}}])
    assert [item["update"]["status"] for item in reply["items"]] == [200]
    assert client.get(index=index, id="a")["_source"] == {"year": 2026, "title": "Ada"}


@pytest.mark.parametrize("as_bulk", [False, True])
def test_update_keeps_source_text(conn, index, as_bulk):
    stored = ('{ "big":12345678901234567890123, "f" : 0.1000000000000000055511151231257827,'
              ' "u":"\\u0041\\/", "o":{"z":1.50,"e":{}, "a":[1, 2.0]},"year":2000}')

    def send(method, path, body=None):
        conn.request(method, f"/{index}/{path}", body=body,
                     headers={"Content-Type": "application/json"})
        return conn.getresponse().read().decode()

    def source():
        return send("GET", "_doc/a").split('"_source":')[1][:-1]

    def update(patch):
        body = '{"doc":' + patch + '}'
        if as_bulk:
            reply = json.loads(send("POST", "_bulk", '{"update":{"_id":"a"}}\n' + body + '\n'))
            return reply["items"][0]["update"]["result"]
        return json.loads(send("POST", "_update/a", body))["result"]

    _request(conn, "PUT", f"/{index}/_mapping", {"dynamic": False})
    send("PUT", "_doc/a", stored)
    for old, new, patch in [
            ('"year":2000', '"year":2001', '{"year":2001}'),
            ('90123,', '90124,', '{"big":12345678901234567890124}'),
            ('"z":1.50', '"z":1.51', '{"o":{"z":1.51}}'),
            ('"e":{}', '"e":{"n":1e400}', '{"o":{"e":{"n":1e400}}}'),
            ('2.0]}', '2.0],"new":[ 1 ]}', '{"o":{"new":[ 1 ]}}')]:
        assert update(patch) == "updated"
        stored = stored.replace(old, new)
        assert source() == stored
        assert update(patch) == "noop"
        assert source() == stored
    assert update('{"u":"A/","o":{"a":[1,2.0]}}') == "noop"
    assert source() == stored


def test_es9_update_many_fields(client, source_only_index):
    name = source_only_index
    before = {f"key-{i}": i for i in range(50)}
    change = {f"key-{i}": i + 10 for i in range(20, 72)}
    key = 'une "clé" \\'
    client.index(index=name, id=key, document={"fields": before})
    operations = [{"update": {"_index": name, "_id": key}}, {"doc": {"fields": change}}]
    reply = client.bulk(operations=operations + operations)
    assert [item["update"]["result"] for item in reply["items"]] == ["updated", "noop"]
    assert client.get(index=name, id=key)["_source"] == {"fields": before | change}


def test_update_reject_script(client, index):
    from elasticsearch import BadRequestError

    client.index(index=index, id="keep", document={"year": 2025})
    with pytest.raises(BadRequestError):
        client.update(index=index, id="keep", script="ctx._source.year++")
    assert client.get(index=index, id="keep")["_source"] == {"year": 2025}


def test_es9_bulk_mutations(client, index):
    other = "drv_es_second"
    client.indices.create(index=other, **MAPPINGS)
    try:
        client.index(index=index, id="a", document={"title": "first", "year": 2000})
        items = client.bulk(index=index, refresh=True, operations=[
            {"index": {"_id": "a"}}, {"title": "second"},
            {"create": {"_id": "a"}}, {"title": "wrong"},
            {"index": {"_index": other, "_id": "a"}}, {"title": "third"},
            {"delete": {"_id": "missing"}},
            {"index": {"_id": "bad"}}, {"year": "wrong"},
            {"delete": {"_index": other, "_id": "a"}},
            {"create": {"_index": other, "_id": "a"}}, {"title": "fourth"},
            {"index": {"_id": 123}}, {"title": "numeric"},
        ])
        assert items["errors"] is True
        results = [next(iter(row.values())) for row in items["items"]]
        assert [(r["status"], r.get("result") or r["error"]["type"])
                for r in results] == [
            (200, "updated"), (409, "version_conflict_engine_exception"),
            (201, "created"), (404, "not_found"),
            (400, "document_parsing_exception"), (200, "deleted"),
            (201, "created"), (201, "created")]
        assert results[-1]["_id"] == "123"
        assert client.get(index=index, id="a")["_source"] == {"title": "second"}
        assert client.get(index=other, id="a")["_source"] == {"title": "fourth"}
        assert not client.exists(index=index, id="bad")
        for word in ("first", "wrong"):
            assert client.count(index=index, query={"match": {"title": word}})["count"] == 0
    finally:
        client.indices.delete(index=other)


def test_es9_parallel_delete(client, index):
    ids = [str(i) for i in range(1200)] + ['abc"xyz', "ü\\test"]
    docs = ({"_index": index, "_id": key, "title": "remove"} for key in ids)
    assert helpers.bulk(client, docs)[0] == len(ids)
    deletes = ({"_op_type": "delete", "_index": index, "_id": key} for key in ids)
    assert [row["delete"]["_id"] for ok, row in helpers.parallel_bulk(
        client, deletes, chunk_size=300, thread_count=3, refresh=True) if ok] == ids
    assert client.count(index=index)["count"] == 0
    response = client.bulk(operations=[{"delete": {"_id": "1", "_index": index}}])
    assert response["errors"] is False
    assert response["items"][0]["delete"]["status"] == 404
    response = client.bulk(operations=[
        {"delete": {"_id": "2", "_index": "drv_es_absent"}},
        {"delete": {"_id": "1", "_index": index}}])
    assert response["errors"] is True
    missing, retry = [item["delete"] for item in response["items"]]
    assert missing["error"]["type"] == "index_not_found_exception"
    assert retry["result"] == "not_found"
    assert not client.indices.exists(index="drv_es_absent")


def test_es9_document_actions(client, index):
    from elasticsearch import ConflictError, NotFoundError

    doc = {"title": "first"}
    assert client.create(index=index, id="a", document=doc)["result"] == "created"
    with pytest.raises(ConflictError):
        client.index(index=index, id="a", op_type="create", document=doc)
    assert client.index(index=index, id="a", document={"title": "second"})["result"] == "updated"
    assert client.delete(index=index, id="a", refresh=True)["result"] == "deleted"
    assert not client.exists(index=index, id="a")
    with pytest.raises(NotFoundError) as exc:
        client.delete(index=index, id="a")
    assert exc.value.body["result"] == "not_found"


@pytest.mark.parametrize("existing", [False, True], ids=["absent", "present"])
@pytest.mark.parametrize("in_url", [False, True], ids=["global", "scoped"])
def test_es9_bulk_sequences(client, index, existing, in_url):
    histories = {"-".join(steps): steps for steps in
                 product(("index", "create", "delete"), repeat=3)}
    stored = {}
    if existing:
        stored = {key: {"title": "original", "year": 1999} for key in histories}
        assert helpers.bulk(client, ({"_index": index, "_id": key, "_source": doc}
                                     for key, doc in stored.items()))[0] == len(stored)
    operations, expected = [], []
    for step in range(3):
        for key, actions in histories.items():
            action = actions[step]
            meta = {"_id": key} if in_url else {"_index": index, "_id": key}
            operations.append({action: meta})
            if action == "delete":
                result = (200, "deleted") if stored.pop(key, None) else (404, "not_found")
            else:
                doc = {"year": 2000 + step}
                operations.append(doc)
                if key in stored and action == "create":
                    result = (409, "version_conflict_engine_exception")
                else:
                    result = (200, "updated") if key in stored else (201, "created")
                    stored[key] = doc
            expected.append((action, index, key, *result))
    response = client.bulk(index=index if in_url else None, operations=operations, refresh=True)
    assert response["errors"] is True
    for entry, wanted in zip(response["items"], expected, strict=True):
        [(op, item)] = entry.items()
        outcome = item.get("result") or item["error"]["type"]
        assert (op, item["_index"], item["_id"], item["status"], outcome) == wanted
    docs = client.mget(index=index, ids=list(histories))["docs"]
    assert [doc["_id"] for doc in docs] == list(histories)
    for doc in docs:
        assert doc["found"] == (doc["_id"] in stored)
        assert doc.get("_source") == stored.get(doc["_id"])
    assert client.count(index=index)["count"] == len(stored)
    assert client.count(index=index, query={"match": {"title": "original"}})["count"] == sum(
        "title" in doc for doc in stored.values())


@pytest.mark.parametrize("action", ["index", "create"])
def test_es9_bulk_split_failures(client, index, action):
    client.index(index=index, id="older", document={"year": 2001})
    reply = client.bulk(index=index, refresh=True, operations=[
        {action: {"_id": "invalid"}}, {"title": "discard", "year": "wrong"},
        {action: {"_id": "new"}}, {"year": 2024},
        {action: {"_id": "older"}}, {"year": 2025},
        {action: {"_id": "end"}}, {"year": "wrong"}])
    assert reply["errors"] is True
    rows = [item[action] for item in reply["items"]]
    assert [r["status"] for r in rows] == [400, 201, 409 if action == "create" else 200, 400]
    assert [rows[i]["error"]["type"] for i in (0, 3)] == ["document_parsing_exception"] * 2
    assert client.count(index=index, query={"match": {"title": "discard"}})["count"] == 0
    assert client.get(index=index, id="older")["_source"] == {
        "year": 2001 if action == "create" else 2025}
    assert client.count(index=index)["count"] == 2


@pytest.mark.parametrize("key", ["0", "é" * 256, "a" * 512, 'a\\"b', "line\nbreak", "x' OR true --"])
def test_es9_bulk_id_roundtrip(client, index, key):
    response = client.bulk(index=index, refresh=True, operations=[
        {"index": {"_id": "keep"}}, {"year": 1},
        {"create": {"_id": key}}, {"year": 2},
        {"delete": {"_id": key}}, {"delete": {"_id": key}}])
    assert response["errors"] is False
    rows = [next(iter(row.values())) for row in response["items"]]
    assert [row["_id"] for row in rows] == ["keep", key, key, key]
    assert [row["status"] for row in rows] == [201, 201, 200, 404]
    assert client.get(index=index, id="keep")["_source"] == {"year": 1}
    assert client.count(index=index)["count"] == 1


@pytest.mark.parametrize("count", [31, 32, 33])
def test_es9_delete_batch_reuses_connection(client, index, count):
    keys = [f"v-{i}'\"\\α" for i in range(count)]
    assert helpers.bulk(client, ({"_index": index, "_id": key, "year": 2026}
                                 for key in keys))[0] == count
    deletes = [{"delete": {"_id": key}} for key in keys]
    for status in (200, 404):
        response = client.bulk(index=index, operations=deletes, refresh=True)
        assert not response["errors"]
        assert [(row["delete"]["_id"], row["delete"]["status"])
                for row in response["items"]] == [(key, status) for key in keys]
    assert client.count(index=index)["count"] == 0


def test_es9_bulk_returned_ids_across_groups(client, index):
    existing = [f'{op}-"\\résumé-2026' for op in ("index", "create", "delete")]
    assert helpers.bulk(client, ({"_index": index, "_id": key, "year": 2000}
                                 for key in existing))[0] == 3
    reply = client.bulk(index=index, refresh=True, operations=[
        {"index": {"_id": existing[0]}}, {"year": 2024},
        {"create": {"_id": existing[1]}}, {"year": 2025},
        {"index": {}}, {"year": 2026},
        {"delete": {"_id": existing[2]}},
        {"create": {"_id": "new"}}, {"year": 2027},
        {"delete": {"_id": "missing"}},
        {"create": {"_id": existing[2]}}, {"year": 2028},
        {"delete": {"_id": "new"}},
        {"delete": {"_id": "missing"}}])
    assert reply["errors"] is True
    rows = [next(iter(row.values())) for row in reply["items"]]
    assert [row["status"] for row in rows] == [200, 409, 201, 200, 201, 404, 201, 200, 404]
    generated = rows[2]["_id"]
    assert len(generated) == 20
    assert [row["_id"] for row in rows] == [
        *existing[:2], generated, existing[2], "new", "missing", existing[2], "new", "missing"]
    docs = client.mget(index=index, ids=[*existing, generated])["docs"]
    assert [doc["_source"]["year"] for doc in docs] == [2024, 2000, 2028, 2026]
    assert client.count(index=index)["count"] == 4


def test_es9_bulk_delete_chunks(client, index):
    ids = [str(n) for n in range(5003)]
    assert helpers.bulk(client, ({"_index": index, "_id": key, "year": 2026}
                                 for key in ids[::2]), chunk_size=3000)[0] == len(ids[::2])
    response = client.bulk(index=index, refresh=True, operations=[
        {"delete": {"_id": key}} for key in ids])
    assert response["errors"] is False
    for n, (key, entry) in enumerate(zip(ids, response["items"], strict=True)):
        item = entry["delete"]
        assert (item["_id"], item["status"]) == (key, 404 if n % 2 else 200)
    assert client.count(index=index)["count"] == 0


def test_es9_parallel_bulk_generated_ids(client, index):
    count = 8 * 129 + 1
    actions = ({"_index": index, "_op_type": "index" if i % 2 else "create",
                "year": i} for i in range(count))
    ids = []
    for i, (ok, reply) in enumerate(helpers.parallel_bulk(
            client, actions, thread_count=8, chunk_size=129, refresh=True)):
        item = reply["index" if i % 2 else "create"]
        assert ok and item["status"] == 201
        key = item["_id"]
        assert len(key) == 20
        assert base64.urlsafe_b64encode(base64.urlsafe_b64decode(key)).decode() == key
        ids.append(key)
    assert len(set(ids)) == len(ids) == count
    docs = client.mget(index=index, ids=ids)["docs"]
    assert [doc["_source"]["year"] for doc in docs] == list(range(count))


@pytest.mark.parametrize("with_delete", [False, True])
def test_bulk_generated_ids_across_chunks(conn, client, index, with_delete):
    pad = " " * (24 * 1024)
    keys = []
    expected = []
    for batch in range(2):
        docs = [{"year": i, "title": f'Batch "{batch}", document {i}'} for i in range(33)]
        expected.extend(docs)
        payload = "".join('{"create":{}}\n' + pad + json.dumps(doc) + "\n" for doc in docs)
        if with_delete:
            payload = '{"delete":{"_id":"missing"}}\n' + payload
        status, body = _bulk(conn, index, payload, refresh=True)
        assert status == 200 and not body["errors"]
        items = body["items"]
        if with_delete:
            assert items[0]["delete"]["status"] == 404
            items = items[1:]
        keys.extend(row["create"]["_id"] for row in items)
    assert len(set(keys)) == len(keys) == 66
    assert all(len(key) == 20 for key in keys)
    docs = client.mget(index=index, ids=keys)["docs"]
    assert [doc["_source"] for doc in docs] == expected


def test_es9_bulk_id_storage(client, index):
    operations = []
    for i in range(4097):
        if i % 3 == 0:
            meta = {}
        else:
            meta = {"_id": f'{i}"' + ("\\" * (i % 80))}
        operations.extend([{"index": meta}, {"year": i}])
    reply = client.bulk(index=index, operations=operations, refresh=True)
    assert not reply["errors"]
    keys = [row["index"]["_id"] for row in reply["items"]]
    assert len(set(keys)) == len(keys) == 4097
    for key, op in zip(keys, operations[::2], strict=True):
        if "_id" in op["index"]:
            assert key == op["index"]["_id"]
        else:
            assert len(key) == 20
    docs = client.mget(index=index, ids=keys)["docs"]
    assert [doc["_source"]["year"] for doc in docs] == list(range(len(keys)))


@pytest.mark.parametrize("value, expected", [
    (True, "true"), (False, "false"), (-42, "-42"), (0.25, "0.25"), (None, None),
])
def test_es9_bulk_scalar_ids(client, index, value, expected):
    reply = client.bulk(index=index, operations=[{"index": {"_id": value}}, {"year": 2020}])
    item = reply["items"][0]["index"]
    assert item["status"] == 201
    if expected is None:
        assert len(item["_id"]) == 20
    else:
        assert item["_id"] == expected
    assert client.get(index=index, id=item["_id"])["_source"] == {"year": 2020}


@pytest.mark.parametrize("op", ["index", "create"])
def test_es9_empty_id(client, index, op):
    reply = client.bulk(index=index, refresh=True, operations=[
        {op: {"_id": ""}}, {"year": 1}, {op: {"_id": "ok"}}, {"year": 2}])
    assert reply["errors"]
    error, ok = [entry[op] for entry in reply["items"]]
    assert error["status"] == 400
    assert error["error"]["type"] == "illegal_argument_exception"
    assert ok["status"] == 201
    assert client.count(index=index)["count"] == 1


@pytest.mark.parametrize("meta", [
    {"delete": {}},
    {"delete": {"_id": None}},
    {"update": {}},
    {"update": {"_id": None}},
    {"update": {"_id": "a" * 513}},
    {"update": {"_id": "bad", "if_seq_no": 5}},
    {"index": {"_id": "é" * 257}},
    {"index": {"_id": "a" * 513}},
    {"create": {"_id": "a" * 513}},
    {"create": {"_id": "bad", "if_primary_term": 4}},
    {"index": {"_id": "bad", "if_seq_no": 5}},
])
def test_es9_reject_invalid_batch(client, index, meta):
    from elasticsearch import BadRequestError

    operations = [{"index": {"_id": "before"}}, {"year": 2024}, meta]
    if "update" in meta:
        operations.append({"doc": {"year": 2025}})
    elif "delete" not in meta:
        operations.append({"year": 2025})
    with pytest.raises(BadRequestError) as exc:
        client.bulk(index=index, refresh=True, operations=operations)
    assert exc.value.body["error"]["type"] == "action_request_validation_exception"
    assert not client.exists(index=index, id="before")


@pytest.mark.parametrize("op", ["index", "create", "delete", "update"])
def test_es9_unknown_metadata(client, index, op):
    from elasticsearch import BadRequestError

    operations = [{"index": {"_id": "before"}}, {"year": 2024},
                  {op: {"_id": "bad", "unknown": 1}}]
    if op != "delete":
        operations.append({"year": 2025})
    with pytest.raises(BadRequestError) as exc:
        client.bulk(index=index, operations=operations)
    assert exc.value.body["error"]["type"] == "illegal_argument_exception"
    assert not client.exists(index=index, id="before")


@pytest.fixture()
def fresh_indices(client):
    names = []

    def fresh(suffix):
        name = "drv_es_dynamic_" + suffix
        assert not client.indices.exists(index=name)
        names.append(name)
        return name

    yield fresh
    for name in names:
        client.options(ignore_status=404).indices.delete(index=name)


def _serened(tmp_path):
    from serened import Serened

    binary = os.environ.get(
        "SDB_DRV_SERENED_BIN",
        str(Path(__file__).resolve().parents[3] / "build" / "bin" / "serened"))
    if not os.access(binary, os.X_OK):
        pytest.skip("serened unavailable")
    return Serened(binary, datadir_root=str(tmp_path), http="api=es",
                   log_path=str(tmp_path / "serened.log"))


@pytest.mark.parametrize("kill", [False, True], ids=["stop", "kill"])
def test_dynamic_mapping_restart(tmp_path, kill):
    with _serened(tmp_path) as server:
        server.start()

        def connect():
            return Elasticsearch(f"http://127.0.0.1:{server.http_port}", basic_auth=("postgres", ""))

        long = "x" * 300
        with connect() as es:
            es.index(index="articles", id="1", document={"title": "Cloudy"}, refresh=True)
            es.index(index="articles", id="2", document={"body": "Rain", "day": "2026/03/26"}, refresh=True)
            es.index(index="articles", id="3", document={"title": long})
            es.indices.create(index="locked", mappings={"dynamic": "strict"})
            es.indices.create(index="subfields", mappings={"properties": SUBFIELDS})
            es.index(index="objects", document={"o": {"p": 1}, "q.r": 1})
            es.indices.create(index="loose", mappings={"dynamic": False})
            es.indices.put_mapping(index="loose", properties={"n": {"type": "long"}})
            before = es.indices.get_mapping(index="articles").body
        if kill:
            server.kill()
            server.start()
        else:
            server.restart()
        with connect() as es:
            def count(query):
                return es.count(index="articles", query=query)["count"]

            assert es.indices.get_mapping(index="articles").body == before
            assert es.indices.get_mapping(index="subfields")["subfields"]["mappings"]["properties"] == SUBFIELDS
            assert es.indices.get_mapping(index="objects")["objects"]["mappings"]["properties"] == {
                "o": DISABLED, "q": DISABLED}
            es.index(index="objects", document={"o": 5, "q": [1]})
            assert count({"match": {"title": "cloudy"}}) == 1
            assert count({"match": {"body": "rain"}}) == 1
            assert count({"term": {"title.keyword": "Cloudy"}}) == 1
            assert count({"term": {"title.keyword": long}}) == 0
            es.index(index="articles", id="4", document={"next": True, "more": "rain again"}, refresh=True)
            assert count({"term": {"next": True}}) == 1
            assert count({"match": {"more": "again"}}) == 1
            assert count({"match": {"body": "rain"}}) == 1
            result = es.bulk(index="locked", operations=[{"index": {}}, {"unknown": 1}])
            assert result["items"][0]["index"]["status"] == 400
            es.index(index="loose", id="1", document={"n": 1, "unknown": 1})
            assert es.indices.get_mapping(index="loose")["loose"]["mappings"] == {
                "dynamic": "false", "properties": {"n": {"type": "long"}}}


def test_es9_dynamic_mapping(client, fresh_indices):
    name = fresh_indices("fields")
    client.indices.create(index=name)
    client.index(index=name, id="a", document={"title": "Blue sky", "later": None,
                                               "visible": True, "cost": 3.75})
    client.index(index=name, id="b", refresh=True,
                 document={"title": "Sky", "later": 23, "body": "Night sky",
                           "time": "2026-03-26T14:00:00Z"})
    props = client.indices.get_mapping(index=name)[name]["mappings"]["properties"]
    assert {key: value["type"] for key, value in props.items()} == {
        "title": "text", "later": "long", "visible": "boolean",
        "cost": "float", "body": "text", "time": "date"}
    assert props["title"]["fields"]["keyword"] == {"type": "keyword", "ignore_above": 256}
    for query, ids in [
        ({"match": {"title": "sky"}}, ["a", "b"]),
        ({"term": {"title.keyword": "Blue sky"}}, ["a"]),
        ({"range": {"later": {"gte": 20}}}, ["b"]),
        ({"match": {"body": "night"}}, ["b"]),
        ({"bool": {"must": [{"match": {"title": "sky"}},
                            {"match": {"body": "night"}}]}}, ["b"]),
    ]:
        hits = client.search(index=name, query=query)["hits"]["hits"]
        assert sorted(hit["_id"] for hit in hits) == ids


def test_es9_keyword(client, fresh_indices):
    name = fresh_indices("keyword")
    for i in [256, 257]:
        client.index(index=name, id=str(i), document={"tag": "é" * i}, refresh=True)
    for i in [256, 257]:
        query = {"term": {"tag.keyword": "é" * i}}
        assert client.count(index=name, query=query)["count"] == (i == 256)
    doc = {"tag": "a", "empty": None}
    client.index(index=name, id="empty", document=doc)
    assert "empty" not in client.indices.get_mapping(index=name)[name]["mappings"].get("properties", {})


@pytest.mark.parametrize("value, expected, query", [
    (-7, "long", {"term": {"v": -7}}),
    (0, "long", {"range": {"v": {"lte": 0}}}),
    (3.125, "float", {"range": {"v": {"gte": 3.125}}}),
    (False, "boolean", {"term": {"v": False}}),
    (True, "boolean", {"term": {"v": True}}),
    ("2026-03-26", "date", {"range": {"v": {"gte": "2026-03-25"}}}),
    ("2026-03-26T14:00:00+02:00", "date", {"range": {"v": {"gte": "2026-03-26"}}}),
    ("2019", "text", {"term": {"v.keyword": "2019"}}),
    ("true", "text", {"term": {"v.keyword": "true"}}),
    ("Über Wolken", "text", {"match": {"v": "wolken"}}),
])
@pytest.mark.parametrize("explicit", [True, False], ids=["empty-index", "first-write"])
def test_es9_inference(client, fresh_indices, value, expected, query, explicit):
    name = fresh_indices("types")
    if explicit:
        client.indices.create(index=name)
    reply = client.bulk(index=name, refresh=True, operations=[
        {"index": {"_id": "null"}}, {"v": None},
        {"create": {"_id": "value"}}, {"v": value},
        {"index": {"_id": "empty"}}, {},
    ])
    assert not reply["errors"], reply
    fields = client.indices.get_mapping(index=name)[name]["mappings"]["properties"]
    assert fields["v"]["type"] == expected
    hits = client.search(index=name, query=query)["hits"]["hits"]
    assert [(hit["_id"], hit["_source"]) for hit in hits] == [("value", {"v": value})]


@pytest.mark.parametrize("mode", [True, "true", False, "false", "strict"])
def test_es9_mapping_policy(client, fresh_indices, mode):
    name = fresh_indices("policy")
    client.indices.create(index=name, mappings={
        "dynamic": mode, "properties": {"k": {"type": "keyword"}}})
    response = client.bulk(index=name, refresh=True, operations=[
        {"create": {"_id": "1"}}, {"k": "kept"},
        {"index": {"_id": "2"}}, {"unknown": None},
        {"index": {"_id": "3"}}, {"unknown": "Text"},
        {"index": {"_id": "4"}}, {"k": "kept"}])
    assert response["errors"] == (mode == "strict")
    mapping = client.indices.get_mapping(index=name)[name]["mappings"]
    assert mapping["dynamic"] == str(mode).lower()
    assert ("unknown" in mapping["properties"]) == (str(mode).lower() == "true")
    assert client.count(index=name, query={"term": {"k": "kept"}})["count"] == 2
    if mode == "strict":
        for item in response["items"][1:3]:
            assert item["index"]["error"]["type"] == "strict_dynamic_mapping_exception"
        assert client.count(index=name)["count"] == 2
    else:
        assert client.get(index=name, id="3")["_source"] == {"unknown": "Text"}


def test_es9_invalid_mode(client, fresh_indices):
    name = fresh_indices("invalid")
    with pytest.raises(BadRequestError) as exc:
        client.indices.create(index=name, mappings={"dynamic": "unknown"})
    assert exc.value.body["error"]["type"] == "mapper_parsing_exception"
    assert not client.indices.exists(index=name)


@pytest.mark.parametrize("precreated", [False, True])
def test_es9_simultaneous_fields(client, fresh_indices, precreated):
    name = fresh_indices("concurrent")
    if precreated:
        client.indices.create(index=name)
    start = Barrier(4, timeout=10)

    def write(i):
        start.wait()
        return client.index(index=name, id=str(i),
                            document={"common": "shared", f"field{i}": "distinct"})

    with ThreadPoolExecutor(max_workers=4) as executor:
        assert [r["result"] for r in executor.map(write, range(4))] == ["created"] * 4
    client.indices.refresh(index=name)
    assert client.count(index=name, query={"match": {"common": "shared"}})["count"] == 4
    for i in range(4):
        hits = client.search(index=name, query={"match": {f"field{i}": "distinct"}})
        assert [h["_id"] for h in hits["hits"]["hits"]] == [str(i)]


def test_es9_feeder(client, fresh_indices):
    names = [fresh_indices(kind) for kind in
             ["subjects", "comments", "tickets", "virtual_groups"]]
    client.indices.create(index=names[0], mappings={"properties": {"title": {"type": "text"}}})
    actions = ({"_index": name, "_id": str(i), "title": "Open issue", "priority": i}
               for i in range(12) for name in names)
    results = list(helpers.parallel_bulk(client, actions, thread_count=3,
                                        chunk_size=8, refresh=True, raise_on_error=False))
    assert len(results) == 48
    for ok, item in results:
        assert ok, json.dumps(item)
    for name in names:
        assert client.count(index=name, query={"match": {"title": "open"}})["count"] == 12
    deletes = ({"_op_type": "delete", "_index": names[3], "_id": str(i)}
               for i in range(12))
    assert all(ok for ok, _ in helpers.parallel_bulk(client, deletes, refresh=True))
    assert client.count(index=names[3])["count"] == 0


def test_es9_dynamic_modes(client, fresh_indices):
    for mode in (False, "strict"):
        name = fresh_indices(str(mode).lower())
        client.indices.create(index=name, mappings={
            "dynamic": mode, "properties": {"known": {"type": "keyword"}}})
        doc = {"known": "A", "other": "B"}
        if mode == "strict":
            with pytest.raises(BadRequestError):
                client.index(index=name, document=doc)
        else:
            client.index(index=name, id="a", document=doc, refresh=True)
            assert client.get(index=name, id="a")["_source"] == doc
            assert client.count(index=name, query={"match": {"other": "B"}})["count"] == 0
        props = client.indices.get_mapping(index=name)[name]["mappings"]["properties"]
        assert props == {"known": {"type": "keyword"}}


def test_es9_auto_create(client, fresh_indices):
    name = fresh_indices("auto")
    assert client.index(index=name, id="1", document={"year": 2025})["result"] == "created"
    response = client.bulk(index=name, refresh=True, operations=[
        {"index": {"_id": "2"}}, {"year": 2026, "name": "blue"},
        {"index": {"_id": "3"}}, {"year": "wrong"},
        {"index": {"_id": "4"}}, {"year": 2027, "name": "green"}])
    assert response["errors"]
    assert [item["index"]["status"] for item in response["items"]] == [201, 400, 201]
    assert client.count(index=name)["count"] == 3


def _fields(client, name):
    return client.indices.get_mapping(index=name)[name]["mappings"].get("properties", {})


def _types(client, name):
    return {field: mapping["type"] for field, mapping in _fields(client, name).items()}


SLASH_DATES = "yyyy/MM/dd HH:mm:ss||yyyy/MM/dd||epoch_millis"


@pytest.mark.parametrize("value, mapping", [
    *((value, {"type": "date"}) for value in [
        "2026-03", "2026-03-26", "2026-03-26T", "2026-03-26T10", "2026-03-26T10:11",
        "2026-03-26T10:11:12.123456789Z", "2026-03-26T10:11:12,5", "2026-03-26T10:11:12+02",
        "2026-03-26T10:11:12+0200", "-2026-03-26", "0000-01-01"]),
    *((value, {"type": "date", "format": SLASH_DATES}) for value in [
        "2026/03/26", "2026/03/26 10:11:12"]),
    *((value, {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}})
      for value in [
        "", " ", "2026", "42", "2026-3-6", "2026-02-30", "2026-03-26 10:11:12", "2026-W12",
        "2026-085", "2026-03-26T24:00:00", "2026-03-26T10:11:60", "2026/03", "2026/03/26T10:11:12",
        "2026-03-26T10:11:12.1234567891", "2026-03-26T10:11:12 UTC", "2026-03-26T10:11:12+18:01", "12026-03-26"]),
    (9223372036854775807, {"type": "long"}),
    (1e10, {"type": "float"}),
])
def test_es9_inferred_mapping(client, fresh_indices, value, mapping):
    name = fresh_indices("inferred")
    client.index(index=name, id="1", document={"v": value}, refresh=True)
    assert _fields(client, name) == {"v": mapping}
    assert client.get(index=name, id="1")["_source"] == {"v": value}
    assert client.index(index=name, id="2", document={"v": value})["result"] == "created"


@pytest.mark.parametrize("document", [
    '{"v":9223372036854775808}', '{"v":1e400}', '{"v":1e39}', '{"ok":1,"a..b":1}',
    '{"ok":1,".a":1}', '{"ok":1,"ok.b":1}', '{"ok":1,"":1}', '{"ok":1,"_id":1}', '{"ok":1', '[1]'])
def test_dynamic_mapping_refuses(conn, client, fresh_indices, document):
    name = fresh_indices("refused")
    conn.request("PUT", f"/{name}/_doc/1", body=document, headers={"Content-Type": "application/json"})
    response = conn.getresponse()
    body = json.loads(response.read())
    assert (response.status, body["error"]["type"]) == (400, "document_parsing_exception"), body
    assert client.indices.get_mapping(index=name).body == {name: {"mappings": {}}}
    assert client.index(index=name, id="1", document={"v": "text"})["result"] == "created"


DISABLED = {"type": "object", "enabled": False}


@pytest.mark.parametrize("field, value", [
    ("o", {"a": 1, "b": [{"c": None}]}), ("o", {}), ("o", [1, 2]), ("o", ["x"]), ("o", [{"a": 1}]), ("o.p", 1),
    ("o.p.q", {"r": 1})])
def test_objects_are_stored(conn, client, fresh_indices, field, value):
    name = fresh_indices("objects")
    docs = {"1": {"n": 1, field: value, "t": "blue sky"}, "2": {"n": 2, "late": "word"},
            "3": {field: value, "o.z": 5}, "4": {"o": "scalar"}, "5": {"o": None}}
    reply = client.bulk(index=name, refresh=True, operations=[
        line for key, doc in docs.items() for line in ({"index": {"_id": key}}, doc)])
    assert not reply["errors"], reply
    assert client.index(index=name, id="6", document=docs["1"], refresh=True)["result"] == "created"
    for key, doc in docs.items():
        assert client.get(index=name, id=key)["_source"] == doc
    fields = _fields(client, name)
    assert {key: mapping["type"] for key, mapping in fields.items()} == {
        "o": "object", "n": "long", "t": "text", "late": "text"}
    assert fields["o"] == DISABLED
    assert client.count(index=name, query={"match": {"t": "sky"}})["count"] == 2
    for path in ("o", "o.p", "o.keyword"):
        for body in ({"query": {"term": {path: 1}}}, {"query": {"match": {path: "x"}}},
                     {"query": {"bool": {"must_not": [{"range": {path: {"gt": 1}}}]}}}, {"sort": [path]},
                     {"aggs": {"a": {"terms": {"field": path}}}}):
            _refused(_request(conn, "POST", f"/{name}/_search", body), f"field [{path}] cannot be searched")
    _refused(_request(conn, "PUT", f"/{name}/_mapping", {"properties": {"o": {"type": "long"}}}), "non object mapping [o]")
    copy = fresh_indices("objects_copy")
    client.indices.create(index=copy, mappings={"properties": fields})
    assert _fields(client, copy) == fields


def test_es9_disabled_object(conn, client, fresh_indices):
    name = fresh_indices("disabled")
    client.indices.create(index=name, mappings={"dynamic": "strict", "properties": {
        "n": {"type": "long"}, "a": {"enabled": False}, "A": {"type": "object", "enabled": "false"}}})
    client.indices.put_mapping(index=name, properties={"b": DISABLED, "a": DISABLED})
    assert _fields(client, name) == {"n": {"type": "long"}, "a": DISABLED, "A": DISABLED, "b": DISABLED}
    for document in ({"a": 5}, {"a": [1, {"b": 2}]}, {"A": {"b": 1}}, {"b.c": 1}, {"a": None}):
        client.index(index=name, id="1", document=document)
        assert client.get(index=name, id="1")["_source"] == document
    for document in ({"c.d": 1}, {"c": {"d": 1}}, {"c": [1]}):
        with pytest.raises(BadRequestError) as refused:
            client.index(index=name, document=document)
        assert refused.value.body["error"]["type"] == "strict_dynamic_mapping_exception"
        assert "dynamic introduction of [c] within [_doc]" in refused.value.body["error"]["reason"]
    for path, properties in ((f"/{name}/_mapping", {"n": DISABLED}), (f"/{name}/_mapping", {"a": {"type": "long"}})):
        _refused(_request(conn, "PUT", path, {"properties": properties}), "with an object mapping")
    for mapping in ({"type": "object"}, {"properties": {"x": {"type": "long"}}}, {"enabled": True},
                    {"enabled": False, "properties": {"x": {"type": "long"}}}):
        _refused(_request(conn, "PUT", f"/{name}/_mapping", {"properties": {"z": mapping}}),
                 "the object [z] is not supported yet", kind="mapper_parsing_exception")


def test_es9_underscore_names(client, fresh_indices):
    name = fresh_indices("underscore")
    client.index(index=name, id="1", document={"_x": 1, "_type": "word"}, refresh=True)
    assert _types(client, name) == {"_x": "long", "_type": "text"}
    assert client.count(index=name, query={"term": {"_x": 1}})["count"] == 1


@pytest.mark.parametrize("value", [None, [], [None], [[]], [None, [None]]])
def test_es9_value_without_mapping(client, fresh_indices, value):
    name = fresh_indices("nothing")
    for key in "ab":
        client.index(index=name, id=key, document={"v": value})
    assert client.indices.get_mapping(index=name).body == {name: {"mappings": {}}}
    assert client.get(index=name, id="b")["_source"] == {"v": value}


def test_es9_text_takes_scalars(client, fresh_indices):
    name = fresh_indices("scalars")
    client.index(index=name, id="s", document={"v": "word"})
    client.index(index=name, id="n", document={"v": 4.50})
    client.index(index=name, id="b", document={"v": True}, refresh=True)
    for value, key in (("4.5", "n"), ("true", "b")):
        for query in ({"term": {"v.keyword": value}}, {"match": {"v": value}}):
            hits = client.search(index=name, query=query)["hits"]["hits"]
            assert [hit["_id"] for hit in hits] == [key]


def test_es9_first_value_decides(client, fresh_indices):
    name = fresh_indices("order")
    reply = client.bulk(index=name, operations=[
        {"index": {"_id": "1"}}, {"a": 1, "z": 10**30},
        {"create": {"_id": "2"}}, {"b": 1, "c": "word"},
        {"index": {"_id": "3"}}, {"b": 1.5, "c": 3},
        {"index": {"_id": "2"}}, {"b": "x", "d": 1},
        {"index": {"_id": "4"}}, {"d": 2.5}])
    assert [next(iter(item.values()))["status"] for item in reply["items"]] == [400, 201, 201, 400, 201]
    assert _types(client, name) == {"b": "long", "c": "text", "d": "float"}


@pytest.mark.parametrize("as_bulk", [False, True], ids=["single", "bulk"])
def test_es9_updates_create_mappings(client, fresh_indices, as_bulk):
    name = fresh_indices("updates")

    def update(key, body):
        if as_bulk:
            item = client.bulk(index=name, operations=[{"update": {"_id": key}}, body])["items"][0]["update"]
            return item["status"], item.get("error", {}).get("type")
        reply = client.options(ignore_status=[400, 404]).perform_request(
            "POST", f"/{name}/_update/{key}", body=body,
            headers={"content-type": "application/json", "accept": "application/json"})
        return reply.meta.status, reply.body.get("error", {}).get("type")

    assert update("1", {"doc": {"lost": 1}}) == (404, "document_missing_exception")
    assert client.indices.get_mapping(index=name).body == {name: {"mappings": {}}}
    assert update("1", {"doc": {"lost": 1}, "upsert": {"n": 1}}) == (201, None)
    assert _types(client, name) == {"n": "long"}
    assert update("2", {"doc": {"title": "Red \"sky\""}, "doc_as_upsert": True}) == (201, None)
    assert update("2", {"doc": {"seen": "2026-03-26"}}) == (200, None)
    assert update("3", {"doc": {"lost": 1}}) == (404, "document_missing_exception")
    assert update("2", {"doc": {"n": "word", "lost": 1}}) == (400, "document_parsing_exception")
    assert _types(client, name) == {"n": "long", "title": "text", "seen": "date"}
    assert client.get(index=name, id="2")["_source"] == {"title": 'Red "sky"', "seen": "2026-03-26"}
    client.indices.refresh(index=name)
    assert client.count(index=name, query={"term": {"title.keyword": 'Red "sky"'}})["count"] == 1
    assert client.count(index=name, query={"range": {"seen": {"gte": "2026-03-26"}}})["count"] == 1


def test_es9_upsert_creates_index(client, fresh_indices):
    name = fresh_indices("upsert")
    assert client.update(index=name, id="a", doc={"year": 1}, doc_as_upsert=True)["result"] == "created"
    assert _types(client, name) == {"year": "long"}


def test_es9_malformed_update_creates_nothing(client, fresh_indices):
    name = fresh_indices("malformed_update")
    with pytest.raises(BadRequestError):
        client.update(index=name, id="a", body={"doc": [1]})
    assert not client.indices.exists(index=name)


def test_es9_delete_creates_nothing(client, fresh_indices):
    name = fresh_indices("deletes")
    with pytest.raises(NotFoundError) as exc:
        client.delete(index=name, id="a")
    assert exc.value.body["error"]["type"] == "index_not_found_exception"
    reply = client.bulk(index=name, operations=[{"delete": {"_id": "a"}}, {"delete": {"_id": "b"}}])
    assert [item["delete"]["error"]["type"] for item in reply["items"]] == ["index_not_found_exception"] * 2
    assert not client.indices.exists(index=name)
    reply = client.bulk(index=name, operations=[
        {"delete": {"_id": "a"}}, {"index": {"_id": "a"}}, {"n": 1}, {"delete": {"_id": "b"}}])
    assert not reply["errors"], reply
    assert [next(iter(item.values()))["result"] for item in reply["items"]] == ["not_found", "created", "not_found"]


def test_es9_create_conflict_maps_fields(client, fresh_indices):
    name = fresh_indices("conflict")
    client.index(index=name, id="a", document={"n": 1})
    with pytest.raises(ConflictError):
        client.create(index=name, id="a", document={"n": 2, "added": 1})
    assert _types(client, name) == {"n": "long", "added": "long"}
    assert client.get(index=name, id="a")["_source"] == {"n": 1}


def test_es9_bulk_over_several_indices(client, fresh_indices):
    names = [fresh_indices(f"several{i}") for i in range(3)]
    client.indices.create(index=names[2], mappings={"dynamic": "strict"})
    reply = client.bulk(operations=[
        {"index": {"_index": names[0], "_id": "1"}}, {"a": 1},
        {"index": {"_index": "BadName", "_id": "1"}}, {"a": 1},
        {"index": {"_index": names[2], "_id": "1"}}, {"a": 1},
        {"index": {"_index": names[1], "_id": "1"}}, {"a": "x"},
        {"index": {"_index": names[0], "_id": "2"}}, {"b": 1}])
    errors = [item["index"].get("error", {}).get("type") for item in reply["items"]]
    assert errors == [None, "invalid_index_name_exception", "strict_dynamic_mapping_exception", None, None]
    assert _types(client, names[0]) == {"a": "long", "b": "long"}
    assert _types(client, names[1]) == {"a": "text"}


def test_es9_strict_updates(client, fresh_indices):
    name = fresh_indices("strict_updates")
    client.indices.create(index=name, mappings={"dynamic": "strict", "properties": {"n": {"type": "long"}}})
    client.index(index=name, id="a", document={"n": 1})
    for body in ({"doc": {"m": 1}}, {"doc": {"m": None}}, {"doc": {"m": []}}):
        with pytest.raises(BadRequestError) as exc:
            client.update(index=name, id="a", body=body)
        assert exc.value.body["error"]["type"] == "strict_dynamic_mapping_exception"
        assert "dynamic introduction of [m] within [_doc] is not allowed" in exc.value.body["error"]["reason"]
    with pytest.raises(NotFoundError):
        client.update(index=name, id="b", doc={"m": 1})
    assert client.get(index=name, id="a")["_source"] == {"n": 1}


def test_es9_field_names(client, fresh_indices):
    name = fresh_indices("names")
    document = {"a": 1, "A": "upper", 'quo"te': "one", "back\\slash": "two", "sp ace": "three",
                "Über": "four", "ctid": "five", "tableoid": "six", "select": "seven", "x" * 300: "eight"}
    client.index(index=name, id="1", document=document, refresh=True)
    client.index(index=name, id="2", document=document, refresh=True)
    assert _types(client, name) == {field: "long" if field == "a" else "text" for field in document}
    for field, value in document.items():
        query = {"term": {field: 1}} if field == "a" else {"term": {field + ".keyword": value}}
        assert client.count(index=name, query=query)["count"] == 2, field


def test_es9_total_fields_limit(client, fresh_indices):
    name = fresh_indices("limit")
    client.index(index=name, id="1", document={f"n{i}": i for i in range(999)})
    with pytest.raises(BadRequestError) as exc:
        client.index(index=name, id="2", document={"title": "two fields"})
    assert "Limit of total fields [1000] has been exceeded" in exc.value.body["error"]["reason"]
    assert client.index(index=name, id="3", document={"last": 1})["result"] == "created"


def test_es9_keyword_subfield(client, fresh_indices):
    name = fresh_indices("subfield")
    values = {"1": "b B", "2": "a", "3": "", "4": "z" * 257, "5": "a"}
    client.bulk(index=name, refresh=True, operations=[
        line for key, value in values.items() for line in ({"index": {"_id": key}}, {"t": value})]
        + [{"index": {"_id": "6"}}, {"n": 1}])

    def ids(query):
        return sorted(hit["_id"] for hit in client.search(index=name, query=query)["hits"]["hits"])

    for clause in ("term", "match", "match_phrase"):
        assert ids({clause: {"t.keyword": "b B"}}) == ["1"]
        assert ids({clause: {"t.keyword": "b"}}) == []
        assert ids({clause: {"t.keyword": "z" * 257}}) == []
    assert ids({"term": {"t.keyword": ""}}) == ["3"]
    assert ids({"range": {"t.keyword": {"gte": "a", "lt": "zz"}}}) == ["1", "2", "5"]
    assert ids({"range": {"t.keyword": {"gte": "a"}}}) == ["1", "2", "5"]
    assert ids({"bool": {"must": [{"match": {"t": "a"}}], "filter": [{"term": {"t.keyword": "a"}}]}}) == ["2", "5"]
    assert "4" in ids({"bool": {"must_not": [{"term": {"t.keyword": "a"}}]}})
    hits = client.search(index=name, sort=[{"t.keyword": "asc"}, {"_id": "asc"}])["hits"]["hits"]
    assert [(hit["_id"], hit["sort"][0]) for hit in hits] == [
        ("3", ""), ("2", "a"), ("5", "a"), ("1", "b B"), ("4", None), ("6", None)]
    aggs = client.search(index=name, size=0, aggs={
        "terms": {"terms": {"field": "t.keyword"}},
        "values": {"value_count": {"field": "t.keyword"}},
        "distinct": {"cardinality": {"field": "t.keyword"}}})["aggregations"]
    assert [(b["key"], b["doc_count"]) for b in aggs["terms"]["buckets"]] == [("a", 2), ("", 1), ("b B", 1)]
    assert (aggs["values"]["value"], aggs["distinct"]["value"]) == (4, 3)
    with pytest.raises(BadRequestError):
        client.search(index=name, size=0, aggs={"a": {"max": {"field": "t.keyword"}}})


def test_es9_ignore_above_counts_utf16_units(client, fresh_indices):
    name = fresh_indices("utf16")
    values = ["é" * 256, "😀" * 128, "😀" * 129, "日" * 257]
    for value in values:
        client.index(index=name, document={"t": value}, refresh=True)
    counts = [client.count(index=name, query={"term": {"t.keyword": value}})["count"] for value in values]
    assert counts == [1, 1, 0, 0]


SUBFIELDS = {
    "a": {"type": "text", "fields": {"raw": {"type": "keyword"}, "short": {"type": "keyword", "ignore_above": 3}}},
    "b": {"type": "keyword", "fields": {"_two words": {"type": "keyword", "ignore_above": 3}}},
    "c": {"type": "keyword", "ignore_above": 3, "fields": {"full": {"type": "keyword"}}}}


@pytest.mark.parametrize("later", [False, True], ids=["create", "put-mapping"])
def test_es9_subfields(client, fresh_indices, later):
    name = fresh_indices("subfields")
    values = {"1": "b B", "2": "a", "3": "", "4": "four", "5": "a", "6": None}

    def write():
        client.bulk(index=name, operations=[
            line for key, value in values.items()
            for line in ({"index": {"_id": key}}, {"a": value, "b": value, "c": value})])

    if later:
        client.indices.create(index=name, mappings={"properties": {
            field: {"type": mapping["type"]} for field, mapping in SUBFIELDS.items()}})
        write()
        client.indices.put_mapping(index=name, properties=SUBFIELDS)
        client.indices.put_mapping(index=name, properties={"a": {"type": "text"}, "b": {"type": "keyword"}})
    else:
        client.indices.create(index=name, mappings={"properties": SUBFIELDS})
        write()
    assert _fields(client, name) == SUBFIELDS

    def ids(query):
        return sorted(hit["_id"] for hit in client.search(index=name, query=query)["hits"]["hits"])

    for field, short in (("a.raw", False), ("a.short", True), ("b", False), ("b._two words", True),
                         ("c", True), ("c.full", False)):
        four = [] if short else ["4"]
        for clause in ("term", "match", "match_phrase"):
            assert ids({clause: {field: "b B"}}) == ["1"], field
            assert ids({clause: {field: "b"}}) == [], field
            assert ids({clause: {field: "four"}}) == four, field
        assert ids({"range": {field: {"gte": "a"}}}) == ["1", "2"] + four + ["5"]
        for order, expected in (("asc", ["3", "2", "5", "1"] + four), ("desc", four + ["1", "2", "5", "3"])):
            hits = client.search(index=name, sort=[{field: order}, {"_id": "asc"}])["hits"]["hits"]
            missing = ["6"] if not short else ["4", "6"]
            assert [hit["_id"] for hit in hits] == expected + missing, (field, order)
            assert [hit["sort"][0] for hit in hits] == [values[i] for i in expected] + [None] * len(missing)
        hits = client.search(index=name, size=1, params={"sort": f"{field}:desc"})["hits"]["hits"]
        assert [hit["_id"] for hit in hits] == (four or ["1"])
        aggs = client.search(index=name, size=0, aggs={
            "terms": {"terms": {"field": field}}, "values": {"value_count": {"field": field}},
            "distinct": {"cardinality": {"field": field}}})["aggregations"]
        rest = ["", "b B"] + (["four"] if four else [])
        assert [(b["key"], b["doc_count"]) for b in aggs["terms"]["buckets"]] == [("a", 2)] + [(v, 1) for v in rest]
        assert (aggs["values"]["value"], aggs["distinct"]["value"]) == (2 + len(rest), 1 + len(rest))


def test_es9_change_subfields(client, fresh_indices):
    name = fresh_indices("change_subfields")
    client.indices.create(index=name, mappings={"properties": SUBFIELDS})
    client.index(index=name, id="1", document={"a": "four", "c": "four"}, refresh=True)

    def count(field):
        return client.count(index=name, query={"term": {field: "four"}})["count"]

    assert [count(field) for field in ("a.raw", "a.short", "c")] == [1, 0, 0]
    client.indices.put_mapping(index=name, properties={
        "a": {"type": "text", "fields": {"raw": {"type": "keyword", "ignore_above": 2}, "short": {"type": "keyword"}}},
        "c": {"type": "keyword"}})
    assert [count(field) for field in ("a.raw", "a.short", "c")] == [0, 1, 1]
    assert _fields(client, name)["c"] == {"type": "keyword", "fields": {"full": {"type": "keyword"}}}


@pytest.mark.parametrize("mapping, reason", [
    ({"type": "keyword", "fields": {"words": {"type": "text"}}}, "type [text] on field [t.words]"),
    ({"type": "text", "fields": {"n": {"type": "long"}}}, "type [long] on field [t.n]"),
    ({"type": "text", "fields": {"n": {}}}, "No type specified for field [t.n]"),
    ({"type": "text", "fields": {"n": "keyword"}}, "Failed to parse mapping"),
    ({"type": "text", "fields": {"n.m": {"type": "keyword"}}}, "cannot contain '.'"),
    ({"type": "text", "fields": {"en": {"type": "text", "analyzer": "english"}}}, "[analyzer] on field [t.en]"),
    ({"type": "text", "fields": {"n": {"type": "keyword", "normalizer": "lowercase"}}}, "[normalizer] on field [t.n]"),
    ({"type": "text", "fields": {"n": {"type": "keyword", "null_value": "x"}}}, "[null_value] on field [t.n]"),
    ({"type": "text", "fields": {"n": {"type": "keyword", "index": False}}}, "[index] on field [t.n]"),
    ({"type": "text", "fields": {"n": {"type": "keyword", "doc_values": False}}}, "[doc_values] on field [t.n]"),
    ({"type": "text", "fields": {"n": {"type": "keyword", "fields": {}}}}, "[fields] on field [t.n]"),
    ({"type": "text", "fields": {"n": {"type": "keyword", "ignore_above": -1}}}, "[ignore_above] of field [t.n]"),
    ({"type": "long", "fields": {"n": {"type": "keyword"}}}, "field [t.n] under a field of type [long]")])
def test_subfields_refused(conn, client, fresh_indices, mapping, reason):
    name, other = fresh_indices("refused_subfields"), fresh_indices("refused_later")
    client.indices.create(index=other)
    for path, body in ((f"/{name}", {"mappings": {"properties": {"t": mapping}}}),
                       (f"/{other}/_mapping", {"properties": {"t": mapping}})):
        _refused(_request(conn, "PUT", path, body), reason, kind="mapper_parsing_exception")
    assert not client.indices.exists(index=name)
    assert _fields(client, other) == {}


def test_es9_put_mapping(conn, client, fresh_indices):
    name = fresh_indices("put")
    client.indices.create(index=name)
    client.index(index=name, id="0", document={"t": "before"})
    client.indices.put_mapping(index=name, properties={
        "k": {"type": "keyword"}, "body": {"type": "text"}, "day": {"type": "date"}})
    client.indices.put_mapping(index=name, properties={"t": {"type": "text"}, "k": {"type": "keyword"}})
    client.index(index=name, id="1", document={"k": "K", "body": "night sky", "day": "2026-03-26"}, refresh=True)
    assert _fields(client, name) == {
        "k": {"type": "keyword"}, "body": {"type": "text"}, "day": {"type": "date"},
        "t": {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}}}
    assert client.count(index=name, query={"match": {"body": "sky"}})["count"] == 1
    assert client.count(index=name, query={"match": {"t": "before"}})["count"] == 1

    with pytest.raises(BadRequestError) as exc:
        client.indices.put_mapping(index=name, properties={"added": {"type": "long"}, "k": {"type": "long"}})
    error = exc.value.body["error"]
    assert (error["type"], error["reason"]) == (
        "illegal_argument_exception", "mapper [k] cannot be changed from type [keyword] to [long]")
    assert "added" not in _fields(client, name)

    client.indices.put_mapping(index=name, properties={
        "body": {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 9}}}})
    assert _fields(client, name)["body"]["fields"] == {"keyword": {"type": "keyword", "ignore_above": 9}}
    assert client.count(index=name, query={"term": {"body.keyword": "night sky"}})["count"] == 1

    for method, path in product(("PUT", "POST"), ("_mapping", "_mappings")):
        assert _request(conn, method, f"/{name}/{path}", {}) == (200, {"acknowledged": True})
    for body, error in [
        (None, "parse_exception"), ({"bogus": 1}, "mapper_parsing_exception"),
        ({"properties": {"x": {"type": "nope"}}}, "mapper_parsing_exception"),
        ({"properties": {"x": {}}}, "mapper_parsing_exception"),
        ({"properties": {"day": {"type": "date", "format": SLASH_DATES}}}, "illegal_argument_exception"),
        ({"dynamic": "runtime"}, "mapper_parsing_exception")]:
        status, reply = _request(conn, "PUT", f"/{name}/_mapping", body)
        assert (status, reply["error"]["type"]) == (400, error), body
    status, reply = _request(conn, "PUT", "/drv_es_missing/_mapping", {"properties": {}})
    assert (status, reply["error"]["type"]) == (404, "index_not_found_exception")


def test_es9_put_dynamic(client, fresh_indices):
    name = fresh_indices("put_dynamic")

    def write(key, document):
        operations = [{"index": {"_id": key}}, document]
        single = client.options(ignore_status=400).index(index=name, id=key, document=document)
        return single.meta.status, client.bulk(index=name, operations=operations)["items"][0]["index"]["status"]

    assert write("1", {"a": 1}) == (201, 200)
    client.indices.put_mapping(index=name, dynamic="strict")
    assert write("2", {"a": 1}) == (201, 200)
    assert write("3", {"b": 1}) == (400, 400)
    client.indices.put_mapping(index=name, dynamic=False)
    assert write("3", {"b": 1}) == (201, 200)
    assert _types(client, name) == {"a": "long"}
    client.indices.put_mapping(index=name, dynamic=True)
    assert write("4", {"b": 1}) == (201, 200)
    mappings = client.indices.get_mapping(index=name)[name]["mappings"]
    assert mappings == {"dynamic": "true", "properties": {"a": {"type": "long"}, "b": {"type": "long"}}}


def test_text_fields_added_over_time(client, fresh_indices):
    name = fresh_indices("growing")
    for i in range(12):
        client.index(index=name, id=str(i), document={f"t{i}": f"word{i} shared", "all": f"word{i}"}, refresh=True)
    for i in range(12):
        def ids(query):
            return sorted((hit["_id"] for hit in client.search(index=name, size=20, query=query)["hits"]["hits"]), key=int)

        assert ids({"match": {f"t{i}": "shared"}}) == [str(i)]
        assert ids({"bool": {"must": [{"match": {f"t{i}": "shared"}}, {"match": {"all": f"word{i}"}}]}}) == [str(i)]
        assert ids({"bool": {"should": [{"match": {f"t{i}": "shared"}}, {"match": {"t0": "shared"}}]}}) == sorted({"0", str(i)}, key=int)
    client.indices.forcemerge(index=name)
    client.update(index=name, id="3", doc={"t11": "moved"}, refresh=True)
    assert client.count(index=name, query={"match": {"t11": "moved"}})["count"] == 1
    assert client.count(index=name, query={"match": {"t3": "shared"}})["count"] == 1


@pytest.mark.parametrize("precreated", [False, True])
def test_es9_concurrent_bulks_add_fields(client, fresh_indices, precreated):
    name = fresh_indices("race")
    if precreated:
        client.indices.create(index=name)
    start = Barrier(8, timeout=30)

    def write(worker):
        start.wait()
        for batch in range(5):
            operations = []
            for i in range(10):
                operations += [{"index": {"_id": f"{worker}-{batch}-{i}"}},
                               {"all": "shared", f"b{batch}": i, f"w{worker}": f"text{batch}"}]
            reply = client.bulk(index=name, operations=operations)
            assert not reply["errors"], reply

    with ThreadPoolExecutor(max_workers=8) as executor:
        list(executor.map(write, range(8)))
    client.indices.refresh(index=name)
    assert client.count(index=name, query={"match": {"all": "shared"}})["count"] == 400
    for worker in range(8):
        assert client.count(index=name, query={"match": {f"w{worker}": "text4"}})["count"] == 10
    for batch in range(5):
        assert client.count(index=name, query={"range": {f"b{batch}": {"gte": 0}}})["count"] == 80
    assert len(_fields(client, name)) == 14


def test_dynamic_mapping_privileges(conn, client, fresh_indices):
    name, missing = fresh_indices("owned"), fresh_indices("missing")
    client.index(index=name, id="0", document={"n": 1})
    role = "drv_es_mapper"
    credentials = "Basic " + base64.b64encode(f"{role}:drv_es_pw".encode()).decode()

    def send(method, path, body):
        conn.request(method, path, body=json.dumps(body),
                     headers={"Authorization": credentials, "Content-Type": "application/json"})
        response = conn.getresponse()
        reply = json.loads(response.read())
        return response.status, reply.get("error", {}).get("type")

    denied = (403, "security_exception")
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        pg.execute(f"DROP ROLE IF EXISTS {role}")
        pg.execute(f"CREATE ROLE {role} LOGIN PASSWORD 'drv_es_pw'")
        try:
            pg.execute(f"GRANT USAGE ON SCHEMA es TO {role}")
            pg.execute(f"GRANT SELECT, INSERT, UPDATE ON es.{name} TO {role}")
            assert send("PUT", f"/{name}/_doc/1", {"n": 2}) == (201, None)
            assert send("PUT", f"/{name}/_doc/2", {"m": 2}) == denied
            assert send("PUT", f"/{name}/_mapping", {"properties": {"m": {"type": "long"}}}) == denied
            assert send("PUT", f"/{missing}/_doc/1", {"n": 2}) == denied
            assert not client.indices.exists(index=missing)
            pg.execute(f"GRANT CREATE ON SCHEMA es TO {role}")
            assert send("PUT", f"/{missing}/_doc/1", {"n": 2}) == (201, None)
            assert send("PUT", f"/{missing}/_doc/2", {"m": "own"}) == (201, None)
            assert _types(client, name) == {"n": "long"}
        finally:
            pg.execute(f"DROP OWNED BY {role}")
            pg.execute(f"DROP ROLE {role}")


def test_sql_table_keeps_its_columns(conn):
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        pg.execute("CREATE SCHEMA IF NOT EXISTS es")
        pg.execute("DROP TABLE IF EXISTS es.drv_es_sql")
        pg.execute("CREATE TABLE es.drv_es_sql (_id TEXT PRIMARY KEY, n BIGINT, _source TEXT)")
        try:
            assert _request(conn, "PUT", "/drv_es_sql/_doc/1", {"n": 1, "m": 2})[0] == 201
            assert _request(conn, "GET", "/drv_es_sql/_mapping")[1]["drv_es_sql"]["mappings"] == {
                "dynamic": "false", "properties": {"n": {"type": "long"}}}
        finally:
            pg.execute("DROP TABLE es.drv_es_sql")


def test_bulk_partial_conflicts(conn, index):
    status, body = _bulk(conn, index,
                         '\n{"index":{"_id":"x"}}\r\n{"year":1}\r\n'
                         '{"index":{"_id":"y"}}\n{"year":2}\n')
    assert status == 200 and not body["errors"]
    status, body = _bulk(conn, index,
                         '{"index":{"_id":"x"}}\n{"year":3}\n'
                         '{"index":{"_id":"z"}}\n{"year":4}\n'
                         '{"create":{"_id":"y"}}\n{"year":5}\n'
                         '{"create":{"_id":"q"}}\n{"year":6}\n')
    assert status == 200 and body["errors"]
    assert [next(iter(row.values()))["status"] for row in body["items"]] == [
        200, 201, 409, 201]
    assert [_request(conn, "GET", f"/{index}/_doc/{key}")[1]["_source"]["year"]
            for key in "xyzq"] == [3, 2, 4, 6]


def test_bulk_errors(conn, index):
    cases = [
        ('{"delete":{}}\n', "action_request_validation_exception"),
        ('{}\n{"f":1}\n', "illegal_argument_exception"),
        ('{"index":{"_index":2}}\n{"f":1}\n', "illegal_argument_exception"),
        ('{"index":{"_id":[]}}\n{}\n', "illegal_argument_exception"),
        ('{"index":{"_id":nope}}\n{}\n', "illegal_argument_exception"),
        ('{"index":{}}\n{}', "illegal_argument_exception"),
        ('{"index":{},"create":{}}\n{}\n', "illegal_argument_exception"),
        ('{"index":[]}\n{}\n', "illegal_argument_exception"),
        ('{"index":{}}\n{}\n{"unknown":{}}\n', "illegal_argument_exception"),
        ('{"index":{"_id":"9"}}\n', "illegal_argument_exception"),
    ]
    for payload, expected_type in cases:
        status, body = _bulk(conn, index, payload)
        assert status == 400, payload
        assert body["error"]["type"] == expected_type, payload
    status, body = _bulk(conn, index, '{"index":{}}\n{"year":"not a number"}\n'
                                      '{"index":{}}\n[1,2]\n')
    assert status == 200 and body["errors"]
    assert [r["index"]["error"]["type"] for r in body["items"]] == [
        "document_parsing_exception", "document_parsing_exception"]
    status, body = _request(conn, "GET", f"/{index}/_count")
    assert body["count"] == 0


@pytest.mark.parametrize("bare", [False, True])
def test_bulk_ordered_ids_and_blank_lines(conn, index, bare):
    target = f'"_index":"{index}",' if bare else ""
    records = [
        ("index", r'"ab\u0022cd"', 'ab"cd'),
        ("create", r'"a\\b"', "a\\b"),
        ("index", "false", "false"),
        ("create", "-7", "-7"),
        ("index", '"a-2/3"', "a-2/3"),
    ]
    payload = "\r\n\r\n".join(
        f'{{"{op}":{{{target}"_id":{key}  }}}}\r\n{{"year":{i}}}'
        for i, (op, key, _) in enumerate(records)) + "\r\n\r\n"
    status, body = _bulk(conn, None if bare else index, payload)
    assert status == 200 and not body["errors"]
    for row, (op, _, key) in zip(body["items"], records, strict=True):
        assert row[op]["_id"] == key
        assert row[op]["_index"] == index
        assert row[op]["status"] == 201
    assert _request(conn, "GET", f"/{index}/_count")[1]["count"] == len(records)


@pytest.mark.parametrize("bare", [False, True])
def test_bulk_alternating_id_formats(conn, client, index, bare):
    target = {"_index": index} if bare else {}
    lines = []
    for i in range(12):
        action = {"create": {**target, "_id": f"k-{i}"}} if i % 2 else {"index": target}
        lines.extend([json.dumps(action), json.dumps({"year": i})])
    status, body = _bulk(conn, None if bare else index, "\n".join(lines) + "\n")
    assert status == 200 and not body["errors"]
    ids = []
    for i, row in enumerate(body["items"]):
        item = row["create" if i % 2 else "index"]
        assert item["_index"] == index and item["status"] == 201
        key = item["_id"]
        if i % 2:
            assert key == f"k-{i}"
        else:
            assert len(key) == 20
        ids.append(key)
    assert len(set(ids)) == 12
    docs = client.mget(index=index, ids=ids)["docs"]
    assert [doc["_source"]["year"] for doc in docs] == list(range(12))


@pytest.mark.parametrize("bare", [False, True])
@pytest.mark.parametrize("op", ["index", "create"])
def test_bulk_action_whitespace(conn, client, index, bare, op):
    keys = ["a", "has spaces", "x" * 12, "y" * 13, 'a","_index":"b',
            "a\\b", "é", "z" * 512]
    target = {"_index": index} if bare else {}
    lines = []
    for i, key in enumerate(keys):
        metadata = {op: {"_id": key, **target}}
        spaces = (", ", " : ") if i % 4 < 2 else (",", ":")
        lines.append("\t" + json.dumps(metadata, separators=spaces) + " ")
        lines.append(json.dumps({"title": key, "year": i}))
    generated = json.dumps({op: target}, separators=(", ", " : "))
    lines.extend([generated, "{}", generated, "{}"])
    payload = "\r\n".join(lines) + "\r\n"
    status, body = _bulk(conn, None if bare else index, payload)
    assert status == 200 and not body["errors"]
    ids = [row[op]["_id"] for row in body["items"]]
    assert ids[:-2] == keys
    assert ids[-1] != ids[-2] and len(ids[-1]) == len(ids[-2]) == 20
    docs = client.mget(index=index, ids=ids)["docs"]
    assert [doc["_source"] for doc in docs] == [
        json.loads(line) for line in lines[1::2]]


@pytest.mark.parametrize("bad", [
    r'{"index":{"_id":"a\q"}}',
    '{"index":{"_id":"a\tb"}}',
    '{"index":{"_id":"a","bogus":"b"}}',
    '{"index":{"_id":"b"}} {"index":{"_id":"c"}}',
])
def test_bulk_invalid_action_after_valid_id(conn, index, bad):
    status, body = _bulk(conn, index, '{"index":{"_id":"a"}}\n{}\n' + bad + '\n{}\n')
    assert status == 400
    assert "line [3]" in body["error"]["reason"]
    assert _request(conn, "GET", f"/{index}/_count")[1]["count"] == 0


@pytest.mark.parametrize("prefix", ["", '{"delete":{"_id":"missing","routing":null}}\n'])
def test_bulk_null_parameters(conn, index, prefix):
    meta = '{"_id":null,"_index":null,"routing":null,"pipeline":null}'
    status, body = _bulk(conn, index, prefix + "".join(
        '{"%s":%s}\n{"year":%d}\n' % (op, meta, i) for i, op in enumerate(["index", "create"])))
    assert status == 200 and not body["errors"]
    rows = [next(iter(item.values())) for item in body["items"]][-2:]
    assert [(row["_index"], row["status"], len(row["_id"])) for row in rows] == [(index, 201, 20)] * 2
    assert _request(conn, "GET", f"/{index}/_count")[1]["count"] == 2


def test_bulk_parameters_without_effect(conn, index):
    meta = '"_id":"%s","_type":"_doc","routing":"r"'
    status, body = _bulk(conn, index, "".join((
        '{"index":{%s}}\n{"year":1}\n' % (meta % "a"),
        '{"create":{%s}}\n{"year":2}\n' % (meta % "b"),
        '{"delete":{%s}}\n' % (meta % "a"))))
    assert status == 200 and not body["errors"]
    assert [next(iter(item.values()))["status"] for item in body["items"]] == [201, 201, 200]
    assert _request(conn, "GET", f"/{index}/_source/b") == (200, {"year": 2})


@pytest.mark.parametrize("parameter", ['"pipeline":"p"', '"version":3', '"version_type":"external"'])
def test_bulk_unsupported_parameters(conn, index, parameter):
    status, body = _bulk(conn, index,
                         '{"index":{"_id":"a"}}\n{}\n{"index":{"_id":"b",%s}}\n{}\n' % parameter)
    assert (status, body["error"]["type"]) == (400, "illegal_argument_exception")
    assert "unknown parameter" in body["error"]["reason"]
    assert _request(conn, "GET", f"/{index}/_count")[1]["count"] == 0


@pytest.mark.parametrize("path", ["_bulk", "_doc", "_doc/a", "_create/a"])
def test_pipeline_in_url(conn, index, path):
    status, body = _request(conn, "POST", f"/{index}/{path}?pipeline=p", {})
    assert (status, body["error"]["type"]) == (400, "illegal_argument_exception")
    assert body["error"]["reason"] == "pipeline with id [p] does not exist"
    assert _request(conn, "GET", f"/{index}/_count")[1]["count"] == 0


def test_bulk_partial_document_does_not_fill_next_row(client, index):
    reply = client.bulk(index=index, refresh=True, operations=[
        {"index": {"_id": "a"}}, {"title": "kept", "year": 2001},
        {"index": {"_id": "b"}}, {"title": "discard", "year": "broken"},
        {"index": {"_id": "c"}}, {"year": 2003},
    ])
    assert [row["index"]["status"] for row in reply["items"]] == [201, 400, 201]
    assert client.count(index=index, query={"match": {"title": "discard"}})["count"] == 0
    assert client.count(index=index, query={"match": {"title": "kept"}})["count"] == 1


def test_bulk_date_out_of_range_fails_one_item(conn, index):
    status, body = _bulk(conn, index, "".join(
        '{"index":{"_id":"%s"}}\n{"published":%d}\n' % (key, millis) for key, millis in
        (("a", 1700000000000), ("nanos", 1700000000000000000), ("b", 1700000000001))))
    assert status == 200 and body["errors"]
    assert [item["index"]["status"] for item in body["items"]] == [201, 400, 201]
    assert body["items"][1]["index"]["error"]["type"] == "document_parsing_exception"
    assert _request(conn, "GET", f"/{index}/_count")[1]["count"] == 2


def test_bulk_only_blank_lines(conn, index):
    status, body = _bulk(conn, index, "\r\n\n")
    assert status == 400
    assert "no requests added" in body["error"]["reason"]


def test_bulk_bare_url_id_roundtrip(client, index):
    keys = ["x" * 12, "x" * 13, "x" * 512, 'a","_index":"b', "é" * 256, "a\\b"]
    operations = []
    for i, key in enumerate(keys):
        operations.extend([{"index": {"_id": key, "_index": index}},
                           {"title": key, "year": i}])
    reply = client.bulk(operations=operations, refresh=True)
    assert not reply["errors"]
    assert [row["index"]["_id"] for row in reply["items"]] == keys
    docs = client.mget(index=index, ids=keys)["docs"]
    assert [doc["_source"] for doc in docs] == operations[1::2]


@pytest.mark.parametrize("meta", [{}, {"_id": "second"}])
def test_bulk_bare_url_requires_each_index(client, index, meta):
    from elasticsearch import BadRequestError

    with pytest.raises(BadRequestError) as failure:
        client.bulk(operations=[
            {"create": {"_index": index, "_id": "first"}}, {"year": 1},
            {"index": meta}, {"year": 2}])
    assert "index is missing" in failure.value.body["error"]["reason"]
    assert client.count(index=index)["count"] == 0


@pytest.mark.parametrize("tail, expected", [
    ('{"delete":{"_id":"first"}}\n', 200),
    ('{"index":{"_id":"bad"}}\n{"year":"broken"}\n', 400),
    ('{"create":{"_id":"first"}}\n{}\n', 409),
])
def test_bulk_late_mutation_preserves_first_write(conn, index, tail, expected):
    record = '{"index":{}}\n{"year":1}'.ljust(1023) + '\n'
    payload = '{"create":{"_id":"first"}}\n{"year":2}\n' + record * 8192 + tail
    status, body = _bulk(conn, index, payload, refresh=True)
    assert status == 200
    assert body["errors"] == (expected != 200)
    assert body["items"][0]["create"]["status"] == 201
    assert next(iter(body["items"][-1].values()))["status"] == expected
    ids = {row["index"]["_id"] for row in body["items"][1:-1]}
    assert len(ids) == 8192
    assert _request(conn, "GET", f"/{index}/_count")[1]["count"] == (
        8192 if expected == 200 else 8193)


def test_bulk_asymmetric_groups(conn, index):
    status, _ = _request(conn, "PUT", f"/{index}/_doc/8191", {"year": -1})
    assert status == 201
    records = [
        ('{"index":{"_id":"%04d"}}\r\n{"year":%d}' % (i, i)).ljust(1022) + "\r\n"
        for i in range(8192)
    ]
    records.insert(4096, '{"create":{"_id":"new"}}\n{"year":42}\n')
    records.insert(4097, '{"delete":{"_id":"missing"}}\n')
    status, body = _bulk(conn, index, "".join(records), refresh=True)
    assert status == 200 and not body["errors"]
    items = body["items"]
    assert items[4096]["create"]["status"] == 201
    assert items[4097]["delete"]["result"] == "not_found"
    assert [item["index"]["_id"] for item in items if "index" in item] == [
        f"{i:04d}" for i in range(8192)]
    assert items[-1]["index"]["result"] == "updated"
    assert _request(conn, "GET", f"/{index}/_doc/8191")[1]["_source"] == {"year": 8191}
    assert _request(conn, "GET", f"/{index}/_count")[1]["count"] == 8193


def test_large_bulk_keeps_items_in_request_order(conn, index):
    docs = 300_000
    payload = "".join(
        '{"index":{"_id":"d%d"}}\n{"year":%d,"title":"doc %d"}\n' % (i, i, i)
        for i in range(docs))
    status, body = _bulk(conn, index, payload, refresh=True)
    assert status == 200
    assert body["errors"] is False
    assert [item["index"]["_id"] for item in body["items"]] == [
        f"d{i}" for i in range(docs)]
    status, body = _request(conn, "GET", f"/{index}/_count")
    assert body["count"] == docs


def test_large_bulk_reports_the_failing_line(conn, index):
    good = '{"index":{}}\n{"year":1}\n'
    payload = good * 360_000 + '{"delete":{"_id":"x"}}\n{"year":1}\n' + good
    status, body = _bulk(conn, index, payload)
    assert status == 400
    assert "line [720002]" in body["error"]["reason"], body
    status, body = _request(conn, "GET", f"/{index}/_count")
    assert body["count"] == 0


def test_large_bulk_with_documents_shaped_like_actions(conn, client, fresh_indices):
    index = fresh_indices("framing")
    client.indices.create(index=index, mappings={"dynamic": False})
    docs = 200_000
    payload = "".join(
        '{"index":{"_id":"a%d"}}\n{"index":{"year":%d}}\n' % (i, i)
        for i in range(docs))
    status, body = _bulk(conn, index, payload, refresh=True)
    assert status == 200
    assert [item["index"]["_id"] for item in body["items"]] == [
        f"a{i}" for i in range(docs)]
    status, body = _request(conn, "GET", f"/{index}/_count")
    assert body["count"] == docs


def test_large_bulk_reports_a_stray_line(conn, index):
    good = '{"index":{}}\n{"year":1}\n'
    payload = good * 180_000 + '{"year":2}\n' + good * 180_000
    status, body = _bulk(conn, index, payload)
    assert status == 400
    assert "line [360001]" in body["error"]["reason"], body
    status, body = _request(conn, "GET", f"/{index}/_count")
    assert body["count"] == 0


def _threads() -> int:
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        return int(pg.execute(
            "SELECT current_setting('threads')").fetchone()[0])


def test_large_bulk_reports_the_first_of_many_failing_lines(conn, index):
    if _threads() < 2:
        pytest.skip("the batches of a _bulk load only race on 2+ threads")
    good = '{"index":{}}\n{"year":1}\n'
    bad = '{"delete":{"_id":"x"}}\n{"year":1}\n'
    failing = {120_000, 122_885, 245_765}
    payload = "".join(bad if doc in failing else good
                      for doc in range(370_000))
    for _ in range(3):
        status, body = _bulk(conn, index, payload)
        assert status == 400
        assert "line [240002]" in body["error"]["reason"], body
    status, body = _request(conn, "GET", f"/{index}/_count")
    assert body["count"] == 0


def test_bulk_missing_index(conn):
    status, body = _bulk(conn, "drv_es_missing", '{"delete":{"_id":"a"}}\n')
    assert status == 200 and body["errors"]
    assert body["items"][0]["delete"]["error"]["type"] == "index_not_found_exception"


def test_bulk_after_index_recreated(conn):
    name = "drv_es_recreated"
    _request(conn, "DELETE", f"/{name}")
    status, _ = _request(conn, "PUT", f"/{name}", MAPPINGS)
    assert status == 200
    try:
        status, body = _bulk(conn, name, '{"index":{"_id":"a"}}\n{"year":1}\n',
                             refresh=True)
        assert status == 200 and body["errors"] is False
        status, body = _request(conn, "POST", f"/{name}/_update/a", {"doc": {"year": 2}})
        assert status == 200 and body["result"] == "updated"
        _request(conn, "DELETE", f"/{name}")
        status, _ = _request(conn, "PUT", f"/{name}", {
            "mappings": {"properties": {"code": {"type": "keyword"}}}})
        assert status == 200
        status, body = _bulk(conn, name, '{"index":{"_id":"b"}}\n{"code":"x"}\n',
                             refresh=True)
        assert status == 200, body
        assert body["items"][0]["index"]["_id"] == "b"
        status, body = _request(conn, "POST", f"/{name}/_update/a", {"doc": {"code": "z"}})
        assert status == 404 and body["error"]["type"] == "document_missing_exception"
        status, body = _request(conn, "POST", f"/{name}/_update/b", {"doc": {"code": "y"}})
        assert status == 200 and body["result"] == "updated"
        status, body = _request(conn, "GET", f"/{name}/_source/b")
        assert status == 200 and body == {"code": "y"}
        status, body = _request(conn, "GET", f"/{name}/_count")
        assert body["count"] == 1
        _request(conn, "DELETE", f"/{name}")
        status, body = _bulk(conn, name, '{"index":{}}\n{"code":"y"}\n')
        assert status == 200 and body["errors"] is False
        assert body["items"][0]["index"]["result"] == "created"
        status, body = _request(conn, "GET", f"/{name}/_mapping")
        assert body[name]["mappings"]["properties"]["code"]["type"] == "text"
        status, body = _request(conn, "POST", f"/{name}/_update/b", {"doc": {"code": "z"}})
        assert status == 404 and body["error"]["type"] == "document_missing_exception"
    finally:
        _request(conn, "DELETE", f"/{name}")


def test_number_on_keyword_compares_as_text(conn):
    name = "drv_es_keyword_number"
    _request(conn, "DELETE", f"/{name}")
    status, _ = _request(conn, "PUT", f"/{name}", {
        "mappings": {"properties": {"code": {"type": "keyword"}}}})
    assert status == 200
    try:
        status, body = _bulk(
            conn, name,
            '{"index":{"_id":"1"}}\n{"code":"42"}\n'
            '{"index":{"_id":"2"}}\n{"code":"042"}\n'
            '{"index":{"_id":"3"}}\n{"code":"7"}\n'
            '{"index":{"_id":"4"}}\n{"code":"abc"}\n',
            refresh=True)
        assert status == 200 and body["errors"] is False, body
        for query, expected in (
            ({"term": {"code": 42}}, ["1"]),
            ({"term": {"code": {"value": 7}}}, ["3"]),
            ({"range": {"code": {"gte": 5}}}, ["3", "4"]),
            ({"range": {"code": {"lt": 42}}}, ["2"]),
        ):
            status, body = _search(conn, name, {"query": query})
            assert status == 200, (query, body)
            assert sorted(h["_id"] for h in body["hits"]["hits"]) == expected, query
    finally:
        _request(conn, "DELETE", f"/{name}")


def test_boolean_on_keyword_and_number_on_text_compare_as_text(conn):
    name = "drv_es_text_scalars"
    _request(conn, "DELETE", f"/{name}")
    status, _ = _request(conn, "PUT", f"/{name}", {
        "mappings": {"properties": {
            "code": {"type": "keyword"},
            "word": {"type": "text"},
            "flag": {"type": "boolean"}}}})
    assert status == 200
    try:
        status, body = _bulk(
            conn, name,
            '{"index":{"_id":"1"}}\n{"code":"true","word":"7","flag":true}\n'
            '{"index":{"_id":"2"}}\n{"code":"false","word":"42","flag":false}\n'
            '{"index":{"_id":"3"}}\n{"code":"yes","word":"abc","flag":true}\n',
            refresh=True)
        assert status == 200 and body["errors"] is False, body
        for query, expected in (
            ({"term": {"code": True}}, ["1"]),
            ({"term": {"code": {"value": False}}}, ["2"]),
            ({"term": {"flag": True}}, ["1", "3"]),
            ({"term": {"flag": {"value": False}}}, ["2"]),
            ({"range": {"word": {"gte": 5}}}, ["1", "3"]),
            ({"range": {"word": {"lt": 5}}}, ["2"]),
        ):
            status, body = _search(conn, name, {"query": query})
            assert status == 200, (query, body)
            assert sorted(h["_id"] for h in body["hits"]["hits"]) == expected, query
    finally:
        _request(conn, "DELETE", f"/{name}")


def test_bulk_alternating_indexes(conn):
    names = [f"drv_es_alt_{i}" for i in range(3)]
    for name in names:
        _request(conn, "DELETE", f"/{name}")
        status, _ = _request(conn, "PUT", f"/{name}", MAPPINGS)
        assert status == 200
    try:
        for round_ in range(3):
            for name in names:
                status, body = _bulk(
                    conn, name, '{"index":{}}\n{"year":%d}\n' % round_,
                    refresh=True)
                assert status == 200 and body["errors"] is False, body
        _request(conn, "DELETE", f"/{names[0]}")
        status, _ = _request(conn, "PUT", f"/{names[0]}", {
            "mappings": {"properties": {"code": {"type": "keyword"}}}})
        assert status == 200
        status, body = _bulk(conn, names[0], '{"index":{}}\n{"code":"x"}\n',
                             refresh=True)
        assert status == 200 and body["errors"] is False, body
        for name, count in zip(names, (1, 3, 3)):
            status, body = _request(conn, "GET", f"/{name}/_count")
            assert body["count"] == count, name
    finally:
        for name in names:
            _request(conn, "DELETE", f"/{name}")


def test_bulk_bare_url_with_line_index(conn, index):
    """helpers.bulk posts to bare /_bulk and routes via per-line _index."""
    payload = (
        '{"index":{"_index":"%s","_id":"li1"}}\n{"year":1}\n'
        '{"index":{"_index":"%s","_id":"li2"}}\n{"year":2}\n'
    ) % (index, index)
    status, body = _bulk(conn, None, payload)
    assert status == 200, body
    assert len(body["items"]) == 2

    conn.request("POST", "/_bulk", body='{"index":{}}\n{"f":1}\n')
    response = conn.getresponse()
    body = json.loads(response.read())
    assert response.status == 400
    assert body["error"]["type"] == "action_request_validation_exception"


def test_doc_lifecycle(conn, index):
    doc = {"title": "The Client", "year": 1993, "rating": None}
    status, body = _request(conn, "PUT", f"/{index}/_doc/4", doc)
    assert status == 201
    assert body["_id"] == "4"
    assert body["result"] == "created"

    status, body = _request(conn, "POST", f"/{index}/_doc", doc)
    assert status == 201
    assert len(body["_id"]) == 20

    # source round trip is byte-faithful
    status, body = _request(conn, "GET", f"/{index}/_doc/4")
    assert status == 200
    assert body["found"] is True
    assert body["_source"] == doc

    status, body = _request(conn, "GET", f"/{index}/_source/4")
    assert status == 200
    assert body == doc


def test_doc_conflict_and_errors(conn, index):
    status, _ = _request(conn, "PUT", f"/{index}/_doc/dup", {"year": 1})
    assert status == 201
    status, body = _request(conn, "PUT", f"/{index}/_create/dup", {"year": 2})
    assert status == 409
    assert body["error"]["type"] == "version_conflict_engine_exception"
    for path in [f"/{index}/_doc/dup?op_type=bad", f"/{index}/_doc/" + "a" * 513]:
        status, body = _request(conn, "PUT", path, {})
        assert status == 400
        assert body["error"]["type"] == "illegal_argument_exception"
    status, body = _request(conn, "PUT", f"/{index}/_doc/dup", {"year": "x"})
    assert (status, body["error"]["type"]) == (400, "document_parsing_exception")
    for method in ("PUT", "DELETE"):
        for condition in ("if_seq_no=9&if_primary_term=9", "version=9&version_type=external"):
            status, body = _request(
                conn, method, f"/{index}/_doc/dup?{condition}", {"year": 3})
            assert status == 400, body
            assert body["error"]["type"] == "action_request_validation_exception"
    assert _request(conn, "GET", f"/{index}/_source/dup") == (200, {"year": 1})

    conn.request("POST", f"/{index}/_doc", body="")
    response = conn.getresponse()
    body = json.loads(response.read())
    assert response.status == 400
    assert body["error"]["type"] == "illegal_argument_exception"

    status, body = _request(conn, "PUT", "/drv_es_missing/_doc/1", {"a": 1})
    assert status == 201 and body["result"] == "created"
    assert _request(conn, "DELETE", "/drv_es_missing")[0] == 200


def test_doc_into_table_without_document_columns(conn):
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        pg.execute("CREATE SCHEMA IF NOT EXISTS es")
        for columns in ("a TEXT, b TEXT", "_id INT, _source TEXT", "_id TEXT, b TEXT"):
            pg.execute("DROP TABLE IF EXISTS es.drv_es_plain")
            pg.execute(f"CREATE TABLE es.drv_es_plain ({columns})")
            status, body = _request(conn, "PUT", "/drv_es_plain/_doc/1", {"b": "x"})
            assert status == 400, body
            assert body["error"]["type"] == "illegal_argument_exception"
            assert pg.execute("SELECT count(*) FROM es.drv_es_plain").fetchone() == (0,)
        pg.execute("DROP TABLE es.drv_es_plain")


def test_delete_from_table_with_number_ids(conn):
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        pg.execute("CREATE SCHEMA IF NOT EXISTS es")
        pg.execute("DROP TABLE IF EXISTS es.drv_es_numbers")
        pg.execute("CREATE TABLE es.drv_es_numbers (_id BIGINT PRIMARY KEY, _source TEXT)")
        pg.execute("INSERT INTO es.drv_es_numbers SELECT i, '{}' FROM generate_series(1, 6) g(i)")
        for doc_id, status, result in (("1", 200, "deleted"), ("002", 200, "deleted"), ("1", 404, "not_found")):
            found, body = _request(conn, "DELETE", f"/drv_es_numbers/_doc/{doc_id}")
            assert (found, body["result"]) == (status, result)
        assert _request(conn, "DELETE", "/drv_es_numbers/_doc/x")[0] == 400
        _, body = _bulk(
            conn, "drv_es_numbers", "".join('{"delete":{"_id":"%s"}}\n' % doc_id for doc_id in ("3", "9", "4"))
        )
        assert [item["delete"]["status"] for item in body["items"]] == [200, 404, 200]
        assert pg.execute("SELECT array_agg(_id ORDER BY _id) FROM es.drv_es_numbers").fetchone() == ([5, 6],)
        pg.execute("DROP TABLE es.drv_es_numbers")


def test_writes_after_columns_change(conn, index):
    def write(document):
        created = [_request(conn, "POST", f"/{index}/_doc", document)[0] for _ in range(2)]
        assert created == [201, 201]
        replaced = [_request(conn, "PUT", f"/{index}/_doc/1", document)[0] for _ in range(2)]
        assert replaced == [200, 200]
        payload = '{"index":{"_id":"1"}}\n%s\n{"index":{}}\n%s\n' % ((json.dumps(document),) * 2)
        for _ in range(2):
            _, body = _bulk(conn, index, payload)
            assert [item["index"]["status"] for item in body["items"]] == [200, 201]

    assert _request(conn, "PUT", f"/{index}/_doc/1", {})[0] == 201
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        write({"year": 1})
        pg.execute(f"ALTER TABLE es.{index} ADD COLUMN pages INT")
        write({"year": 2, "pages": 20})
        pg.execute(f"ALTER TABLE es.{index} DROP COLUMN year")
        write({"year": "gone", "pages": 30})
        pg.execute(f"ALTER TABLE es.{index} RENAME COLUMN pages TO sheets")
        write({"pages": "gone", "sheets": 40})
        rows = pg.execute(
            f"SELECT sheets, count(*) FROM es.{index} GROUP BY sheets ORDER BY sheets NULLS FIRST")
        assert rows.fetchall() == [(None, 4), (20, 4), (30, 4), (40, 5)]
        assert pg.execute(f"SELECT sheets FROM es.{index} WHERE _id = '1'").fetchone() == (40,)


def test_writes_after_privileges_change(conn, index):
    role = "drv_es_writer"
    credentials = base64.b64encode(f"{role}:drv_es_pw".encode()).decode()

    def write(key, authorization):
        conn.request("PUT", f"/{index}/_doc/{key}", body="{}",
                     headers={"Authorization": f"Basic {authorization}"})
        response = conn.getresponse()
        response.read()
        return response.status

    owner = AUTH.removeprefix("Basic ")
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        pg.execute(f"DROP ROLE IF EXISTS {role}")
        pg.execute(f"CREATE ROLE {role} LOGIN PASSWORD 'drv_es_pw'")
        try:
            pg.execute(f"GRANT USAGE ON SCHEMA es TO {role}")
            pg.execute(f"GRANT SELECT, INSERT, UPDATE ON es.{index} TO {role}")
            assert [write(key, credentials) for key in "aab"] == [201, 200, 201]
            pg.execute(f"REVOKE UPDATE ON es.{index} FROM {role}")
            assert [write(key, credentials) for key in "ac"] == [403, 201]
            assert [write(key, owner) for key in "ad"] == [200, 201]
            pg.execute(f"REVOKE INSERT ON es.{index} FROM {role}")
            assert [write(key, credentials) for key in "ae"] == [403, 403]
            assert write("e", owner) == 201
        finally:
            pg.execute(f"DROP OWNED BY {role}")
            pg.execute(f"DROP ROLE {role}")


def test_concurrent_writes_of_the_same_documents(index):
    import http.client

    def write(worker):
        connection = _authorize(http.client.HTTPConnection(HOST, PORT, timeout=600))
        seen = set()
        for turn in range(20):
            status, body = _request(
                connection, "PUT", f"/{index}/_doc/0", {"year": worker * 100 + turn})
            seen.add((status, body.get("result")))
            _, body = _bulk(connection, index, "".join(
                '{"index":{"_id":"%d"}}\n{"year":%d}\n' % (key, turn)
                for key in range(worker % 2, 10)))
            seen |= {(item["index"]["status"], item["index"].get("result"))
                     for item in body["items"]}
        connection.close()
        return seen

    with ThreadPoolExecutor(8) as pool:
        seen = set().union(*pool.map(write, range(8)))
    assert seen <= {(201, "created"), (200, "updated")}


def test_get_doc_missing(conn, index):
    status, body = _request(conn, "GET", f"/{index}/_doc/zzz")
    assert status == 404
    assert body == {"_index": index, "_id": "zzz", "found": False}

    status, body = _request(conn, "GET", f"/{index}/_source/zzz")
    assert status == 404
    assert body["error"]["type"] == "resource_not_found_exception"

    status, body = _request(conn, "GET", "/drv_es_missing/_doc/1")
    assert status == 404
    assert body["error"]["type"] == "index_not_found_exception"


def test_refresh(conn, index):
    status, body = _request(conn, "POST", f"/{index}/_refresh")
    assert status == 200
    assert body == {"_shards": {"total": 1, "successful": 1, "failed": 0}}

    status, body = _request(conn, "POST", "/_refresh")
    assert status == 200

    status, body = _request(conn, "POST", "/drv_es_missing/_refresh")
    assert status == 404
    assert body["error"]["type"] == "index_not_found_exception"


def test_count(conn, index):
    status, body = _request(conn, "GET", f"/{index}/_count")
    assert status == 200
    assert body["count"] == 0
    assert body["_shards"]["successful"] == 1

    # clients send an empty object body for match_all
    status, body = _request(conn, "POST", f"/{index}/_count", {})
    assert status == 200
    assert body["count"] == 0

    status, body = _request(conn, "POST", f"/{index}/_count",
                            {"query": {"match_all": {}}})
    assert status == 200
    assert body["count"] == 0

    # only a top-level "query" key is legal, like ES
    status, body = _request(conn, "POST", f"/{index}/_count",
                            {"match_all": {}})
    assert status == 400
    assert body["error"]["type"] == "parsing_exception"

    status, body = _request(conn, "GET", "/drv_es_missing/_count")
    assert status == 404
    assert body["error"]["type"] == "index_not_found_exception"


def test_product_header(conn, index):
    """Official ES clients gate on X-Elastic-Product on every response."""
    for method, path in [
        ("GET", "/"),
        ("GET", f"/{index}/_count"),
        ("GET", f"/{index}/_mapping"),
        ("GET", "/missing_index_zz/_mapping"),
    ]:
        conn.request(method, path)
        response = conn.getresponse()
        response.read()
        assert response.getheader("X-Elastic-Product") == "Elasticsearch", path


# --- _search -----------------------------------------------------------------


SEARCH_DOCS = (
    '{"index":{"_id":"1"}}\n'
    '{"title":"The Quick Brown Fox","author":"aesop","year":1900,'
    '"rating":4.5,"published":"1992-02-01T00:00:00Z"}\n'
    '{"index":{"_id":"2"}}\n'
    '{"title":"The lazy dog sleeps","author":"aesop","year":1950,'
    '"published":"1992-02-15T00:00:00Z"}\n'
    '{"index":{"_id":"3"}}\n'
    '{"title":"quick thinking saves the day","author":"verne","year":1950,'
    '"published":"1993-05-01T00:00:00Z"}\n'
)


@pytest.fixture()
def corpus(conn, index):
    status, body = _bulk(conn, index, SEARCH_DOCS, refresh=True)
    assert status == 200, body
    return index


def _search(conn, index, body=None, qs=""):
    return _request(conn, "POST", f"/{index}/_search{qs}", body)


def test_search_match_all_defaults(conn, corpus):
    status, body = _request(conn, "GET", f"/{corpus}/_search")
    assert status == 200
    assert body["timed_out"] is False
    assert body["_shards"]["successful"] == 1
    hits = body["hits"]
    assert hits["total"] == {"value": 3, "relation": "eq"}
    assert hits["max_score"] == 1.0
    assert len(hits["hits"]) == 3
    first = hits["hits"][0]
    assert first["_index"] == corpus
    assert first["_score"] == 1.0
    assert "_source" in first


def test_search_match(conn, corpus):
    # operator=or, analysis is case-insensitive; hits carry real BM25 scores
    # in descending order
    status, body = _search(conn, corpus,
                           {"query": {"match": {"title": "QUICK dog"}}})
    assert status == 200
    assert body["hits"]["total"]["value"] == 3
    scores = [h["_score"] for h in body["hits"]["hits"]]
    assert all(s > 0 for s in scores)
    assert scores == sorted(scores, reverse=True)
    assert body["hits"]["max_score"] == scores[0]

    status, body = _search(
        conn, corpus,
        {"query": {"match": {"title": {"query": "quick fox",
                                       "operator": "and"}}}})
    assert status == 200
    assert [h["_id"] for h in body["hits"]["hits"]] == ["1"]


def test_search_term_range_sort(conn, corpus):
    status, body = _search(conn, corpus, {
        "query": {"term": {"author": "aesop"}},
        "sort": [{"year": {"order": "desc"}}],
    })
    assert status == 200
    hits = body["hits"]
    assert [h["_id"] for h in hits["hits"]] == ["2", "1"]
    assert hits["max_score"] is None  # field sort -> unscored, like ES
    assert hits["hits"][0]["_score"] is None
    assert hits["hits"][0]["sort"] == [1950]

    status, body = _search(
        conn, corpus, {"query": {"range": {"year": {"gte": 1940}}}})
    assert sorted(h["_id"] for h in body["hits"]["hits"]) == ["2", "3"]


def test_search_bool(conn, corpus):
    status, body = _search(conn, corpus, {"query": {"bool": {
        "must": [{"match": {"title": "quick"}}],
        "filter": [{"range": {"year": {"gte": 1900}}}],
        "must_not": [{"term": {"author": "verne"}}],
    }}})
    assert status == 200
    assert [h["_id"] for h in body["hits"]["hits"]] == ["1"]

    status, body = _search(conn, corpus, {"query": {"bool": {
        "should": [{"match": {"title": "fox"}}, {"match": {"title": "dog"}}],
    }}})
    assert sorted(h["_id"] for h in body["hits"]["hits"]) == ["1", "2"]


@pytest.mark.parametrize("endpoint", ["_search", "_count"])
@pytest.mark.parametrize("query", [
    '{"term":{"year":%s}}',
    '{"term":{"year":{"value":%s}}}',
    '{"range":{"year":{"gt":%s}}}',
    '{"range":{"year":{"gte":%s}}}',
    '{"range":{"year":{"lt":%s}}}',
    '{"range":{"year":{"lte":%s}}}',
])
@pytest.mark.parametrize("token", [
    "1abc", "9999/**/OR/**/TRUE", "-1/**/OR/**/TRUE", "01", "1.",
    "1e", "1e+", "0x10", "1+1", "1e9999", "-",
    "100000000000000000000/**/OR/**/TRUE",
    "-9223372036854775809/**/OR/**/TRUE", "018446744073709551616",
])
def test_query_rejects_malformed_numbers(conn, corpus, endpoint, query, token):
    conn.request(
        "POST", f"/{corpus}/{endpoint}",
        body='{"query":' + query % token + '}',
        headers={"Content-Type": "application/json"},
    )
    response = conn.getresponse()
    body = json.loads(response.read())
    assert response.status == 400, body
    assert body["status"] == 400
    assert body["error"]["type"] == "parsing_exception"


@pytest.mark.parametrize("query, expected", [
    ('{"term":{"year":1900}}', ["1"]),
    ('{"term":{"year":{"value":1950.0}}}', ["2", "3"]),
    ('{"term":{"year":1.95e3}}', ["2", "3"]),
    ('{"term":{"year":1.9E+3 \t\r\n}}', ["1"]),
    ('{"term":{"year":-0}}', []),
    ('{"range":{"year":{"gt":0,"lte":1900}}}', ["1"]),
    ('{"range":{"year":{"gte":-42,"lt":1.95e3}}}', ["1"]),
    ('{"range":{"year":{"gte":9999}}}', []),
    ('{"range":{"year":{"gt":-9223372036854775808}}}', ["1", "2", "3"]),
    ('{"range":{"year":{"lt":18446744073709551615}}}', ["1", "2", "3"]),
    ('{"range":{"year":{"gt":-9223372036854775809}}}', ["1", "2", "3"]),
    ('{"range":{"year":{"lt":18446744073709551616}}}', ["1", "2", "3"]),
    ('{"range":{"year":{"lt":100000000000000000000}}}', ["1", "2", "3"]),
    ('{"term":{"year":100000000000000000000}}', []),
])
def test_search_numeric_literals(conn, corpus, query, expected):
    conn.request(
        "POST", f"/{corpus}/_search",
        body='{"query":' + query + '}',
        headers={"Content-Type": "application/json"},
    )
    response = conn.getresponse()
    body = json.loads(response.read())
    assert response.status == 200, body
    assert sorted(hit["_id"] for hit in body["hits"]["hits"]) == expected
    assert body["hits"]["total"]["value"] == len(expected)


def test_search_paging_and_source(conn, corpus):
    status, body = _search(conn, corpus, {
        "query": {"match_all": {}}, "size": 2, "from": 1, "sort": ["year"],
    })
    assert status == 200
    assert body["hits"]["total"]["value"] == 3
    assert len(body["hits"]["hits"]) == 2

    status, body = _search(
        conn, corpus, {"query": {"match_all": {}}, "_source": False})
    assert "_source" not in body["hits"]["hits"][0]

    # URL params override the body
    status, body = _search(conn, corpus, None, qs="?size=1&from=0")
    assert len(body["hits"]["hits"]) == 1
    assert body["hits"]["total"]["value"] == 3

    status, body = _search(conn, corpus, {"query": {"match_all": {}}},
                           qs="?rest_total_hits_as_int=true")
    assert body["hits"]["total"] == 3


def test_search_sees_a_written_document_at_once(conn, corpus):
    match_quick = {"query": {"match": {"title": "quick"}}}
    status, body = _request(conn, "POST", f"/{corpus}/_count", match_quick)
    assert body["count"] == 2

    _request(conn, "PUT", f"/{corpus}/_doc/4",
             {"title": "quick addendum", "year": 2000})
    status, body = _request(conn, "POST", f"/{corpus}/_count", match_quick)
    assert body["count"] == 3


def test_search_errors(conn, corpus):
    cases = [
        ({"query": {"fuzzy": {"title": "x"}}}, "illegal_argument_exception"),
        ({"query": {"bool": {"should": [{"match": {"title": "fox"}},
                                        {"term": {"author": "aesop"}}]}}},
         "illegal_argument_exception"),
        ({"size": 20000}, "illegal_argument_exception"),
        ({"highlight": {}}, "illegal_argument_exception"),
    ]
    for body, expected in cases:
        status, response = _search(conn, corpus, body)
        assert status == 400, body
        assert response["error"]["type"] == expected, body

    # unmapped fields match nothing, like ES
    status, body = _search(conn, corpus,
                           {"query": {"term": {"missing_field": "x"}}})
    assert status == 200
    assert body["hits"]["total"]["value"] == 0

    # term on a text field is an index token lookup
    status, body = _search(conn, corpus,
                           {"query": {"term": {"title": "quick"}}})
    assert sorted(h["_id"] for h in body["hits"]["hits"]) == ["1", "3"]

    # match on a keyword field is equality
    status, body = _search(conn, corpus,
                           {"query": {"match": {"author": "verne"}}})
    assert [h["_id"] for h in body["hits"]["hits"]] == ["3"]

    status, body = _request(conn, "GET", "/drv_es_missing/_search")
    assert status == 404
    assert body["error"]["type"] == "index_not_found_exception"


def test_bulk_coercion(conn, index):
    """ES default coercion: numeric strings parse, floats truncate for
    integer fields, and an empty string is null for numbers and booleans."""
    payload = (
        '{"index":{"_id":"c1"}}\n'
        '{"year":"1992","rating":"4.5","in_print":"true"}\n'
        '{"index":{"_id":"c2"}}\n'
        '{"year":1993.7,"rating":2}\n'
        '{"index":{"_id":"c3"}}\n'
        '{"year":"","rating":"","in_print":""}\n'
    )
    status, body = _bulk(conn, index, payload)
    assert status == 200, body

    status, body = _request(conn, "GET", f"/{index}/_count")
    assert body["count"] == 3
    status, body = _search(conn, index,
                           {"query": {"term": {"year": 1992}}})
    assert [h["_id"] for h in body["hits"]["hits"]] == ["c1"]
    status, body = _search(conn, index,
                           {"query": {"term": {"year": 1993}}})
    assert [h["_id"] for h in body["hits"]["hits"]] == ["c2"]


def test_search_match_phrase(conn, corpus):
    status, body = _search(
        conn, corpus, {"query": {"match_phrase": {"title": "quick brown"}}})
    assert status == 200
    assert [h["_id"] for h in body["hits"]["hits"]] == ["1"]
    status, body = _search(
        conn, corpus, {"query": {"match_phrase": {"title": "brown quick"}}})
    assert body["hits"]["total"]["value"] == 0


def test_search_explain(conn, corpus):
    status, body = _search(
        conn, corpus,
        {"query": {"match": {"title": "quick dog"}}, "explain": True})
    assert status == 200, body
    hits = body["hits"]["hits"]
    assert len(hits) == 3
    for hit in hits:
        explanation = hit["_explanation"]
        assert set(explanation) == {"value", "description", "details"}
        assert explanation["value"] == hit["_score"]
        assert explanation["details"]

    status, body = _search(
        conn, corpus, {"query": {"match": {"title": "quick"}}},
        qs="?explain=true")
    assert status == 200, body
    assert all("_explanation" in hit for hit in body["hits"]["hits"])

    status, body = _search(
        conn, corpus,
        {"query": {"match": {"title": "quick"}}, "explain": False},
        qs="?explain=true")
    assert status == 200, body
    assert all("_explanation" in hit for hit in body["hits"]["hits"])

    status, body = _search(
        conn, corpus, {"query": {"term": {"author": "aesop"}}, "explain": True})
    assert status == 200, body
    for hit in body["hits"]["hits"]:
        assert hit["_explanation"]["value"] == 1.0

    status, body = _search(conn, corpus, {
        "query": {"match": {"title": "quick"}},
        "sort": [{"year": {"order": "desc"}}],
        "explain": True,
    })
    assert status == 200, body
    for hit in body["hits"]["hits"]:
        assert hit["_score"] is None
        assert hit["_explanation"]["value"] > 0

    for extra in ({"explain": True}, {"sort": [{"year": {"order": "desc"}}]},
                  {"aggs": {"years": {"terms": {"field": "year"}}}},
                  {"from": 1}):
        status, body = _request(
            conn, "POST", f"/{corpus}/_search?scroll=1m",
            {"query": {"match": {"title": "quick"}}, **extra})
        assert status == 400, body
        assert body["error"]["reason"] == (
            "scroll supports only plain _doc-ordered requests yet")

    status, body = _search(conn, corpus, {"explain": "yes"})
    assert status == 400, body


def test_explain_one_document(conn, corpus):
    query = {"query": {"match": {"title": "quick"}}}
    status, body = _request(conn, "POST", f"/{corpus}/_explain/1", query)
    assert status == 200, body
    assert body["_index"] == corpus
    assert body["_id"] == "1"
    assert body["matched"] is True
    status, search = _search(conn, corpus, query)
    assert status == 200, search
    score = next(h["_score"] for h in search["hits"]["hits"] if h["_id"] == "1")
    assert body["explanation"]["value"] == score

    status, body = _request(conn, "POST", f"/{corpus}/_explain/2", query)
    assert status == 200, body
    assert body["matched"] is False

    status, body = _request(conn, "POST", f"/{corpus}/_explain/9", query)
    assert status == 404, body
    assert body["matched"] is False

    status, body = _request(conn, "GET", f"/{corpus}/_explain/2",
                            {"query": {"term": {"author": "aesop"}}})
    assert status == 200, body
    assert body["matched"] is True
    assert body["explanation"]["value"] == 1.0

    status, body = _request(conn, "POST", f"/{corpus}/_explain/3",
                            {"query": {"term": {"author": "aesop"}}})
    assert status == 200, body
    assert body["matched"] is False

    status, body = _request(conn, "POST", f"/{corpus}/_explain/9",
                            {"query": {"match_all": {}}})
    assert status == 404, body
    assert body == {"_index": corpus, "_id": "9", "matched": False}


def test_explain_errors(conn, corpus):
    cases = [
        (f"/{corpus}/_explain/1", None, 400,
         "action_request_validation_exception"),
        (f"/{corpus}/_explain/1", {}, 400,
         "action_request_validation_exception"),
        (f"/{corpus}/_explain/1", {"match_all": {}}, 400, "parsing_exception"),
        (f"/{corpus}/_explain/1", {"query": {"term": {"year": "abc"}}}, 400,
         "mapper_parsing_exception"),
        ("/drv_es_missing/_explain/1", {"query": {"match_all": {}}}, 404,
         "index_not_found_exception"),
    ]
    for path, body, status, error in cases:
        got, response = _request(conn, "POST", path, body)
        assert got == status, (path, body, response)
        assert response["error"]["type"] == error, (path, body, response)


TYPED_INDEX = "drv_es_typed_values"
TYPED_KEYWORD = 'q"\\é\n'


def _raw_search(conn, index, body):
    conn.request("POST", f"/{index}/_search", body=json.dumps(body),
                 headers={"Content-Type": "application/json"})
    response = conn.getresponse()
    return response.status, response.read().decode()


@pytest.fixture()
def typed(conn):
    _request(conn, "DELETE", f"/{TYPED_INDEX}")
    status, body = _request(conn, "PUT", f"/{TYPED_INDEX}", {"mappings": {
        "properties": {
            "i": {"type": "integer"}, "l": {"type": "long"},
            "f": {"type": "float"}, "d": {"type": "double"},
            "b": {"type": "boolean"}, "k": {"type": "keyword"},
            "t": {"type": "date"},
        }}})
    assert status == 200, body
    doc = json.dumps({"i": -5, "l": 9007199254740993, "f": 0.1, "d": 0.1,
                      "b": True, "k": TYPED_KEYWORD, "t": 1577836800123},
                     ensure_ascii=False)
    payload = ('{"index":{"_id":"1"}}\n' + doc +
               '\n{"index":{"_id":"2"}}\n{}\n')
    status, body = _bulk(conn, TYPED_INDEX, payload.encode(), refresh=True)
    assert status == 200 and not body["errors"], body
    yield TYPED_INDEX
    _request(conn, "DELETE", f"/{TYPED_INDEX}")


def _float32(value):
    return struct.unpack("f", struct.pack("f", value))[0]


def test_sort_values_render_per_type(conn, typed):
    status, raw = _raw_search(
        conn, typed, {"sort": ["i", "l", "f", "d", "b", "k", "t"]})
    assert status == 200, raw
    keyword = json.dumps(TYPED_KEYWORD, ensure_ascii=False)
    assert '"sort":[-5,9007199254740993,' in raw
    assert f',0.1,true,{keyword},1577836800123]' in raw
    assert '"sort":[null,null,null,null,null,null,null]' in raw
    hits = json.loads(raw)["hits"]["hits"]
    assert [h["_id"] for h in hits] == ["1", "2"]
    assert hits[0]["sort"][2] == _float32(0.1)


def test_metric_values_render_per_type(conn, typed):
    status, raw = _raw_search(conn, typed, {"size": 0, "aggs": {
        "min_f": {"min": {"field": "f"}},
        "max_d": {"max": {"field": "d"}},
        "min_k": {"min": {"field": "k"}},
        "max_b": {"max": {"field": "b"}},
        "min_t": {"min": {"field": "t"}},
        "max_l": {"max": {"field": "l"}},
        "sum_i": {"sum": {"field": "i"}},
        "avg_f": {"avg": {"field": "f"}},
        "count_k": {"value_count": {"field": "k"}},
        "by_b": {"terms": {"field": "b"}},
        "by_t": {"terms": {"field": "t"}},
    }})
    assert status == 200, raw
    keyword = json.dumps(TYPED_KEYWORD, ensure_ascii=False)
    assert '"max_d":{"value":0.1}' in raw
    assert f'"min_k":{{"value":{keyword}}}' in raw
    assert '"max_b":{"value":true}' in raw
    assert '"min_t":{"value":1577836800123}' in raw
    assert '"max_l":{"value":9007199254740993}' in raw
    assert '"count_k":{"value":1}' in raw
    assert '"buckets":[{"key":true,"doc_count":1}]' in raw
    assert '"buckets":[{"key":1577836800123,"doc_count":1}]' in raw
    aggs = json.loads(raw)["aggregations"]
    assert aggs["min_f"]["value"] == _float32(0.1)
    assert aggs["sum_i"]["value"] == -5
    assert aggs["avg_f"]["value"] == _float32(0.1)

    status, raw = _raw_search(conn, typed, {
        "size": 0, "query": {"term": {"k": "absent"}},
        "aggs": {"sum_i": {"sum": {"field": "i"}},
                 "min_t": {"min": {"field": "t"}}}})
    assert status == 200, raw
    assert '"sum_i":{"value":null}' in raw
    assert '"min_t":{"value":null}' in raw


# --- aggregations + scroll ---------------------------------------------------


def test_aggregations(conn, corpus):
    status, body = _search(conn, corpus, {"size": 0, "aggs": {
        "by_author": {"terms": {"field": "author", "size": 1}},
        "by_month": {"date_histogram": {"field": "published",
                                        "calendar_interval": "month"}},
        "min_year": {"min": {"field": "year"}},
        "avg_year": {"avg": {"field": "year"}},
        "authors": {"cardinality": {"field": "author"}},
    }})
    assert status == 200
    assert body["hits"]["hits"] == []
    aggs = body["aggregations"]
    assert aggs["by_author"]["buckets"] == [{"key": "aesop", "doc_count": 2}]
    assert aggs["by_author"]["sum_other_doc_count"] == 1
    months = aggs["by_month"]["buckets"]
    assert [(m["key_as_string"], m["doc_count"]) for m in months] == [
        ("1992-02-01T00:00:00.000Z", 2),
        ("1993-05-01T00:00:00.000Z", 1),
    ]
    assert aggs["min_year"]["value"] == 1900
    assert aggs["avg_year"]["value"] == (1900 + 1950 + 1950) / 3
    assert aggs["authors"]["value"] == 2

    # aggs scoped by the query
    status, body = _search(conn, corpus, {
        "size": 0, "query": {"match": {"title": "quick"}},
        "aggs": {"by_author": {"terms": {"field": "author"}}}})
    buckets = body["aggregations"]["by_author"]["buckets"]
    assert {b["key"]: b["doc_count"] for b in buckets} == \
        {"aesop": 1, "verne": 1}

    status, body = _search(conn, corpus, {"size": 0, "aggs": {
        "nested": {"terms": {"field": "author"},
                   "aggs": {"x": {"avg": {"field": "year"}}}}}})
    assert status == 400
    assert body["error"]["type"] == "illegal_argument_exception"


def test_scroll(conn, corpus):
    status, body = _request(
        conn, "GET", f"/{corpus}/_search?scroll=10s&sort=_doc&size=2")
    assert status == 200
    assert body["hits"]["total"] == {"value": 3, "relation": "eq"}
    assert body["hits"]["max_score"] is None
    ids = [h["_id"] for h in body["hits"]["hits"]]
    scroll_id = body["_scroll_id"]

    while True:
        status, body = _request(conn, "POST", "/_search/scroll",
                                {"scroll": "10s", "scroll_id": scroll_id})
        assert status == 200
        page = [h["_id"] for h in body["hits"]["hits"]]
        if not page:
            break
        ids += page
        scroll_id = body["_scroll_id"]
    assert sorted(ids) == ["1", "2", "3"]

    status, body = _request(conn, "DELETE", "/_search/scroll",
                            {"scroll_id": [scroll_id]})
    assert status == 200
    assert body["succeeded"] is True

    status, body = _request(conn, "POST", "/_search/scroll",
                            {"scroll_id": "bogus"})
    assert status == 404
    assert body["error"]["type"] == "search_context_missing_exception"

    # scroll with a query only pages the matching docs
    status, body = _request(
        conn, "POST", f"/{corpus}/_search?scroll=10s&size=1",
        {"query": {"match": {"title": "quick"}}})
    assert body["hits"]["total"]["value"] == 2
    assert len(body["hits"]["hits"]) == 1


# --- _mget / exists / index-info / _cat/count -------------------------------


def test_mget(conn, index):
    _bulk(conn, index,
          '{"index":{"_id":"a"}}\n{"title":"alpha","year":1}\n'
          '{"index":{"_id":"b"}}\n{"title":"beta","year":2}\n', refresh=True)
    status, body = _request(conn, "POST", f"/{index}/_mget",
                            {"ids": ["a", "missing", "b"]})
    assert status == 200
    docs = body["docs"]
    assert [(d["_id"], d["found"]) for d in docs] == \
        [("a", True), ("missing", False), ("b", True)]
    assert docs[0]["_source"] == {"title": "alpha", "year": 1}
    assert "_source" not in docs[1]

    # docs form, order preserved
    status, body = _request(conn, "POST", f"/{index}/_mget",
                            {"docs": [{"_id": "b"}, {"_id": "a"}]})
    assert [d["_id"] for d in body["docs"]] == ["b", "a"]

    status, body = _request(conn, "POST", "/drv_es_missing/_mget",
                            {"ids": ["a"]})
    assert status == 404
    assert body["error"]["type"] == "index_not_found_exception"


def test_doc_exists_head(conn, index):
    _request(conn, "PUT", f"/{index}/_doc/x", {"title": "t"})
    _request(conn, "POST", f"/{index}/_refresh")
    for doc_id, want in [("x", 200), ("nope", 404)]:
        conn.request("HEAD", f"/{index}/_doc/{doc_id}")
        r = conn.getresponse()
        r.read()
        assert r.status == want, doc_id


def test_index_info(conn, index):
    status, body = _request(conn, "GET", f"/{index}")
    assert status == 200
    info = body[index]
    assert set(info) == {"aliases", "mappings", "settings"}
    assert info["mappings"] == MAPPINGS["mappings"]
    assert info["settings"]["index"]["number_of_shards"] == "1"

    status, body = _request(conn, "GET", "/drv_es_missing")
    assert status == 404
    assert body["error"]["type"] == "index_not_found_exception"


def test_missing_privilege_is_forbidden(index):
    import http.client

    role = "drv_es_unprivileged"
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        pg.execute(f"DROP ROLE IF EXISTS {role}")
        pg.execute(f"CREATE ROLE {role} LOGIN PASSWORD 'drv_es_pw'")
    reader = http.client.HTTPConnection(HOST, PORT, timeout=600)
    credentials = base64.b64encode(f"{role}:drv_es_pw".encode()).decode()

    def request(method, path):
        reader.request(method, path,
                       headers={"Authorization": f"Basic {credentials}"})
        response = reader.getresponse()
        return response.status, json.loads(response.read())

    try:
        for method, path in [("GET", f"/{index}/_mapping"),
                             ("POST", f"/{index}/_search"),
                             ("POST", f"/{index}/_refresh")]:
            status, body = request(method, path)
            assert status == 404, (path, body)
            assert body["error"]["type"] == "index_not_found_exception", (path, body)
        with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
            pg.execute(f"GRANT USAGE ON SCHEMA es TO {role}")
            pg.execute(f'GRANT INSERT ON es."{index}" TO {role}')
        status, body = request("POST", f"/{index}/_search")
        assert status == 403, body
        assert body["error"]["type"] == "security_exception", body
    finally:
        reader.close()
        with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
            pg.execute(f"DROP OWNED BY {role}")
            pg.execute(f"DROP ROLE {role}")


def test_role_connection_limit_is_too_many_requests(index):
    import http.client

    role = "drv_es_limited"
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        pg.execute(f"DROP ROLE IF EXISTS {role}")
        pg.execute(
            f"CREATE ROLE {role} LOGIN PASSWORD 'drv_es_pw' CONNECTION LIMIT 0")
    client = http.client.HTTPConnection(HOST, PORT, timeout=600)
    try:
        credentials = base64.b64encode(f"{role}:drv_es_pw".encode()).decode()
        for method, path in [("GET", f"/{index}/_mapping"), ("PUT", f"/{index}/_doc/1")]:
            client.request(method, path, body="{}",
                           headers={"Authorization": f"Basic {credentials}"})
            response = client.getresponse()
            body = json.loads(response.read())
            assert response.status == 429, body
            assert body["error"]["type"] == "es_rejected_execution_exception", body
    finally:
        client.close()
        with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
            pg.execute(f"DROP ROLE {role}")


def test_cat_count(conn, index):
    conn.request("GET", "/_cat/count")
    r = conn.getresponse()
    text = r.read().decode()
    assert r.status == 200
    assert text.strip().isdigit()

    status, body = _request(conn, "GET", "/_cat/count?format=json")
    assert status == 200
    assert "count" in body[0]


def _authenticate(role=None, password=None, run_as=None, client=None):
    import http.client

    own = client is None
    if own:
        client = http.client.HTTPConnection(HOST, PORT, timeout=600)
    headers = {"Authorization": AUTH if role is None else "Basic " +
               base64.b64encode(f"{role}:{password}".encode()).decode()}
    if run_as is not None:
        headers["es-security-runas-user"] = run_as
    try:
        client.request("GET", "/_security/_authenticate", headers=headers)
        response = client.getresponse()
        return response.status, json.loads(response.read())
    finally:
        if own:
            client.close()


def test_authenticate_names_the_role_and_its_realm():
    status, body = _authenticate()
    assert status == 200, body
    assert body["username"] == USER, body
    assert body["enabled"] is True, body
    assert body["authentication_type"] == "realm", body
    assert body["authentication_realm"]["type"] == "native", body
    assert body["lookup_realm"] == body["authentication_realm"], body


def test_run_as_runs_the_request_as_another_role():
    target = "drv_es_runas"
    login = "drv_es_runas_login"
    group = "drv_es, group"
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        pg.execute(f"DROP ROLE IF EXISTS {target}")
        pg.execute(f"DROP ROLE IF EXISTS {login}")
        pg.execute(f'DROP ROLE IF EXISTS "{group}"')
        pg.execute(f"CREATE ROLE {target}")
        pg.execute(f'CREATE ROLE "{group}"')
        pg.execute(f"CREATE ROLE {login} LOGIN PASSWORD 'drv_es_pw'")
    try:
        status, body = _authenticate(run_as=target)
        assert (status, body["username"]) == (200, target), body
        status, body = _authenticate()
        assert (status, body["username"]) == (200, USER), body
        status, body = _authenticate(login, "drv_es_pw", run_as=target)
        assert status == 403, body
        assert body["error"]["type"] == "security_exception", body
        status, body = _authenticate(login, "drv_es_pw")
        assert (status, body["roles"]) == (200, []), body
        with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
            pg.execute(f"GRANT {target} TO {login}")
            pg.execute(f'GRANT "{group}" TO {login}')
        status, body = _authenticate(login, "drv_es_pw", run_as=target)
        assert (status, body["username"]) == (200, target), body
        status, body = _authenticate(login, "drv_es_pw")
        assert status == 200, body
        assert sorted(body["roles"]) == sorted([target, group]), body
        import http.client

        kept = http.client.HTTPConnection(HOST, PORT, timeout=600)
        try:
            status, body = _authenticate(login, "drv_es_pw", run_as=target,
                                         client=kept)
            assert (status, body["username"]) == (200, target), body
            with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
                pg.execute(f"REVOKE {target} FROM {login}")
            status, body = _authenticate(login, "drv_es_pw", run_as=target,
                                         client=kept)
            assert status == 403, body
        finally:
            kept.close()
        status, body = _authenticate(run_as="drv_es_runas_nobody")
        assert status == 403, body
        assert body["error"]["type"] == "security_exception", body
    finally:
        with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
            pg.execute(f"DROP ROLE {login}")
            pg.execute(f"DROP ROLE {target}")
            pg.execute(f'DROP ROLE "{group}"')


def test_update_after_revoke(client, index):
    import http.client

    role = "drv_es_update_writer"
    client.index(index=index, id="a", document={"year": 1})
    kept = http.client.HTTPConnection(HOST, PORT, timeout=600)
    auth = base64.b64encode(f"{role}:drv_es_pw".encode()).decode()

    def update(year):
        kept.request("POST", f"/{index}/_update/a",
                     headers={"Authorization": f"Basic {auth}", "Content-Type": "application/json"},
                     body=json.dumps({"doc": {"year": year}}))
        response = kept.getresponse()
        return response.status, json.loads(response.read())

    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        pg.execute(f"DROP ROLE IF EXISTS {role}")
        pg.execute(f"CREATE ROLE {role} LOGIN PASSWORD 'drv_es_pw'")
        try:
            pg.execute(f"GRANT USAGE ON SCHEMA es TO {role}")
            pg.execute(f"GRANT INSERT, SELECT, UPDATE ON es.{index} TO {role}")
            for year in (2, 3):
                status, body = update(year)
                assert status == 200 and body["result"] == "updated", body
            pg.execute(f"REVOKE UPDATE ON es.{index} FROM {role}")
            status, body = update(4)
            assert status == 403 and body["error"]["type"] == "security_exception", body
            assert client.get(index=index, id="a")["_source"] == {"year": 3}
        finally:
            kept.close()
            pg.execute(f"REVOKE ALL ON es.{index} FROM {role}")
            pg.execute(f"REVOKE USAGE ON SCHEMA es FROM {role}")
            pg.execute(f"DROP ROLE {role}")


def test_run_as_on_a_cached_bulk_statement_after_revoke_is_403(index):
    import http.client

    target = "drv_es_runas_bulk"
    login = "drv_es_runas_bulk_login"
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        pg.execute(f"DROP ROLE IF EXISTS {login}")
        pg.execute(f"DROP ROLE IF EXISTS {target}")
        pg.execute(f"CREATE ROLE {target}")
        pg.execute(f"CREATE ROLE {login} LOGIN PASSWORD 'drv_es_pw' "
                   f"IN ROLE {target}")
        pg.execute(f"GRANT USAGE ON SCHEMA es TO {target}")
        pg.execute(f"GRANT INSERT, SELECT ON es.{index} TO {target}")
    kept = http.client.HTTPConnection(HOST, PORT, timeout=600)
    headers = {
        "Authorization": "Basic " + base64.b64encode(
            f"{login}:drv_es_pw".encode()).decode(),
        "es-security-runas-user": target,
        "Content-Type": "application/x-ndjson",
    }

    def bulk(doc):
        kept.request("POST", f"/{index}/_bulk", headers=headers,
                     body='{"index":{}}\n' + json.dumps(doc) + "\n")
        response = kept.getresponse()
        return response.status, json.loads(response.read())

    try:
        status, body = bulk({"title": "first"})
        assert status == 200, body
        status, body = bulk({"title": "cached"})
        assert status == 200, body
        with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
            pg.execute(f"REVOKE {target} FROM {login}")
        status, body = bulk({"title": "revoked"})
        assert status == 403, body
        assert body["error"]["type"] == "security_exception", body
    finally:
        kept.close()
        with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
            pg.execute(f"REVOKE ALL ON es.{index} FROM {target}")
            pg.execute(f"REVOKE USAGE ON SCHEMA es FROM {target}")
            pg.execute(f"DROP ROLE {login}")
            pg.execute(f"DROP ROLE {target}")


# --- URL parameters: applied, or refused ------------------------------------

STRICT = "drv_es_strict"


@pytest.fixture()
def strict(conn):
    for name in (STRICT, STRICT + "_b"):
        _request(conn, "DELETE", f"/{name}")
    assert _request(conn, "PUT", f"/{STRICT}", {"mappings": {"properties": {
        "title": {"type": "text"}, "tag": {"type": "keyword"},
        "views": {"type": "long"}}}})[0] == 200
    for key, title, tag, views in [("1", "quick fox", "a", 5),
                                   ("2", "lazy dog dog", "b", 50),
                                   ("3", "quick dog", "a", 500)]:
        assert _request(conn, "PUT", f"/{STRICT}/_doc/{key}", {
            "title": title, "tag": tag, "views": views})[0] == 201
    yield STRICT
    for name in (STRICT, STRICT + "_b"):
        _request(conn, "DELETE", f"/{name}")


def _hits(body):
    return [hit["_id"] for hit in body["hits"]["hits"]]


def _refused(answer, reason, status=400, kind="illegal_argument_exception"):
    assert answer[0] == status, answer
    assert answer[1]["error"]["type"] == kind
    assert reason in answer[1]["error"]["reason"]


@pytest.mark.parametrize("query, body, ids", [
    ("size=1&sort=views", {"size": 2}, ["1"]),
    ("from=2&sort=views", {"from": 0}, ["3"]),
    ("sort=views:desc", None, ["3", "2", "1"]),
    ("sort=tag,views:desc", None, ["3", "1", "2"]),
    ("sort=views:desc", {"sort": ["tag"]}, ["3", "1", "2"]),
    ("sort=_score", {"query": {"match": {"title": "dog"}}}, ["2", "3"]),
])
def test_url_overrides_search_body(conn, strict, query, body, ids):
    status, answer = _request(conn, "POST", f"/{strict}/_search?{query}", body)
    assert status == 200, answer
    assert _hits(answer) == ids


@pytest.mark.parametrize("path, with_source", [
    ("_search?_source=false", False), ("_search?_source", True),
    ("_doc/1?_source=false", False), ("_doc/1?_source=true", True),
    ("_mget?_source=false", False), ("_mget", True)])
def test_url_source_flag(conn, strict, path, with_source):
    body = {"ids": ["1"]} if "_mget" in path else (
        {"_source": not with_source} if "_search" in path else None)
    method = "GET" if body is None else "POST"
    status, answer = _request(conn, method, f"/{strict}/{path}", body)
    assert status == 200, answer
    doc = answer
    if "docs" in answer:
        doc = answer["docs"][0]
    elif "hits" in answer:
        doc = answer["hits"]["hits"][0]
    assert ("_source" in doc) == with_source


def test_url_flags(conn, strict):
    status, body = _request(conn, "POST", f"/{strict}/_search?explain=false", {
        "explain": True})
    assert status == 200 and "_explanation" not in body["hits"]["hits"][0]
    status, body = _request(conn, "GET", f"/{strict}/_search?explain&size=1")
    assert status == 200 and "_explanation" in body["hits"]["hits"][0]
    path = f"/{strict}/_search?scroll=1m&size=2&rest_total_hits_as_int=true"
    status, body = _request(conn, "GET", path)
    assert status == 200 and body["hits"]["total"] == 3
    status, body = _request(
        conn, "POST", "/_search/scroll?rest_total_hits_as_int=true",
        {"scroll": "1m", "scroll_id": body["_scroll_id"]})
    assert status == 200 and body["hits"]["total"] == 3 and _hits(body) == ["3"]


@pytest.mark.parametrize("path, reason", [
    ("_search?bogus=1", "contains unrecognized parameter: [bogus]"),
    ("_search?q=title:lazy", "[q] is not supported yet"),
    ("_search?_source=tag", "only boolean [_source] is supported yet"),
    ("_search?_source_includes=tag", "[_source_includes] is not supported yet"),
    ("_search?stored_fields=tag", "[stored_fields] is not supported yet"),
    ("_search?terminate_after=1", "[terminate_after] is not supported yet"),
    ("_search?source=%7B%7D", "[source] is not supported yet"),
    ("_search?size=x", "Failed to parse int parameter [size] with value [x]"),
    ("_search?explain=maybe", "Failed to parse value [maybe]"),
    ("_search?timeout=bad", "failed to parse [bad]"),
    ("_search?sort=views:up", "unknown sort order [up]"),
    ("_search?scroll=1m&sort=views", "scroll supports only"),
    ("_search?format=yaml", "[format] [yaml] is not supported yet"),
    ("_count?q=title:lazy", "[q] is not supported yet"),
    ("_count?bogus=1", "contains unrecognized parameter: [bogus]"),
    ("_doc/1?_source_includes=tag", "[_source_includes] is not supported yet"),
    ("_doc/1?version=7", "[version] is not supported yet"),
    ("_mapping?bogus=1", "contains unrecognized parameter: [bogus]"),
])
def test_url_parameter_refused_on_read(conn, strict, path, reason):
    _refused(_request(conn, "GET", f"/{strict}/{path}"), reason)


def test_unknown_parameter_names_the_path(conn, strict):
    _refused(_request(conn, "GET", f"/{strict}/_search?size=1&bogus=1"),
             f"request [/{strict}/_search] contains unrecognized parameter")


@pytest.mark.parametrize("query, reason", [
    ("refresh=invalid", "Unknown value for refresh: [invalid]."),
    ("timeout=invalid", "failed to parse [invalid]"),
    ("timeout=1.5s", "failed to parse [1.5s]"),
    ("timeout=5", "unit is missing or unrecognized"),
    ("wait_for_active_shards=invalid",
     "cannot parse ActiveShardCount[invalid]"),
    ("wait_for_active_shards=-1", "shard count cannot be a negative value"),
    ("require_alias=maybe", "Failed to parse value [maybe]"),
    ("require_alias=true", "[require_alias] is not supported yet"),
    ("require_alias", "[require_alias] is not supported yet"),
    ("require_data_stream=true", "[require_data_stream] is not supported yet"),
    ("bogus=1", "contains unrecognized parameter: [bogus]"),
])
@pytest.mark.parametrize("path", ["_bulk", "_doc/w", "_create/w"])
def test_url_parameter_refused_on_write(conn, strict, path, query, reason):
    if path == "_bulk":
        conn.request("POST", f"/{strict}/_bulk?{query}",
                     body='{"index":{"_id":"w"}}\n{"tag":"z"}\n')
        response = conn.getresponse()
        answer = response.status, json.loads(response.read())
    else:
        answer = _request(conn, "PUT", f"/{strict}/{path}?{query}", {})
    _refused(answer, reason)
    assert _request(conn, "GET", f"/{strict}/_count")[1]["count"] == 3


@pytest.mark.parametrize("query", [
    "refresh", "refresh=false", "refresh=wait_for", "timeout=0", "timeout=-1",
    "timeout=30s", "timeout=500ms", "wait_for_active_shards=all",
    "wait_for_active_shards=1", "require_alias=false", "routing=r",
    "filter_path=items.*.error", "pretty", "human=false"])
def test_url_parameter_accepted_on_write(conn, strict, query):
    assert _request(conn, "PUT", f"/{strict}/_doc/1?{query}", {})[0] == 200


def test_index_patterns(conn, strict):
    pattern = STRICT[:-1] + "*"
    status, body = _request(conn, "GET", f"/{pattern}/_search?sort=views")
    assert status == 200 and _hits(body) == ["1", "2", "3"]
    assert {hit["_index"] for hit in body["hits"]["hits"]} == {strict}
    assert _request(conn, "GET", f"/{pattern}/_count")[1]["count"] == 3
    status, body = _request(
        conn, "GET", f"/{pattern}/_search?scroll=1m&size=2")
    status, body = _request(conn, "POST", "/_search/scroll", {
        "scroll_id": body["_scroll_id"]})
    assert status == 200 and _hits(body) == ["3"]
    assert _request(conn, "GET", "/drv_es_nope*/_search")[1]["hits"][
        "hits"] == []
    assert _request(conn, "GET", "/drv_es_nope*/_count")[1]["count"] == 0
    assert _request(conn, "PUT", f"/{STRICT}_b")[0] == 200
    for path in ("_search", "_count"):
        for name in (pattern, f"{STRICT},{STRICT}_b", "_all"):
            _refused(_request(conn, "GET", f"/{name}/{path}"),
                     "searching several indices")


def test_score_sort(conn, strict):
    query = {"match": {"title": "dog"}}
    status, body = _search(conn, strict, {"query": query, "sort": ["_score"]})
    assert status == 200 and _hits(body) == ["2", "3"]
    for sort in ([{"_score": "asc"}], ["_score", "views"], ["views", "_score"]):
        _refused(_search(conn, strict, {"query": query, "sort": sort}),
                 "sorting by [_score]")
    status, body = _search(conn, strict, {
        "query": {"term": {"tag": "a"}}, "sort": ["_score", "views"]})
    assert status == 200 and _hits(body) == ["1", "3"]


def test_cat_columns(conn, strict):
    def text(path):
        conn.request("GET", path)
        response = conn.getresponse()
        return response.status, response.read().decode()

    status, body = text("/_cat/indices?h=index")
    assert status == 200 and strict in body.split("\n")
    status, body = text("/_cat/indices?v")
    assert body.split("\n")[0] == (
        "health status index uuid pri rep docs.count docs.deleted store.size "
        "pri.store.size")
    status, body = text("/_cat/indices?v=true&h=docs.count,index")
    assert body.split("\n")[0] == "docs.count index"
    assert f"3 {strict}" in body.split("\n")
    status, body = _request(conn, "GET",
                            "/_cat/indices?format=json&h=index,docs.count")
    assert {"index": strict, "docs.count": "3"} in body
    assert text("/_cat/count?v")[1].startswith("count\n")
    for query, reason in [("h=nope", "[h] column [nope]"),
                          ("s=index", "[s] is not supported yet"),
                          ("format=yaml", "[format] [yaml]"),
                          ("bogus=1", "unrecognized parameter: [bogus]")]:
        _refused(_request(conn, "GET", f"/_cat/indices?{query}"), reason)


@pytest.mark.parametrize("field, what", [
    ({"type": "text", "analyzer": "english"}, "[analyzer]"),
    ({"type": "text", "search_analyzer": "whitespace"}, "[search_analyzer]"),
    ({"type": "keyword", "normalizer": "lower"}, "[normalizer]"),
    ({"type": "keyword", "null_value": "none"}, "[null_value]"),
    ({"type": "keyword", "copy_to": "all"}, "[copy_to]"),
])
def test_mapping_parameter_refused(conn, field, what):
    name = STRICT + "_m"
    _refused(_request(conn, "PUT", f"/{name}", {
        "mappings": {"properties": {"f": field}}}),
        f"{what} on field [f] is not supported yet",
        kind="mapper_parsing_exception")
    assert _request(conn, "HEAD", f"/{name}")[0] == 404


@pytest.mark.parametrize("settings", [
    {"analysis": {"analyzer": {"default": {"type": "english"}}}},
    {"index": {"analysis": {"analyzer": {"default": {"type": "english"}}}}},
    {"index.analysis.analyzer.default.type": "english"}])
def test_default_analyzer_refused(conn, settings):
    _refused(_request(conn, "PUT", f"/{STRICT}_m", {"settings": settings}),
             "this default analyzer is not supported yet")


NOON = 1774519872000  # 2026-03-26T10:11:12Z
DAY = 1774483200000


FOLDING = {"analysis": {"analyzer": {
    "folding": {"tokenizer": "standard", "filter": ["lowercase", "asciifolding"]}}}}


def _finds(conn, index, field, *texts):
    counts = []
    for text in texts:
        status, body = _request(conn, "POST", f"/{index}/_count", {"query": {"match": {field: text}}})
        assert status == 200, body
        counts.append(body["count"])
    return counts


@pytest.fixture()
def analyzed(conn):
    name = STRICT + "_a"
    _request(conn, "DELETE", f"/{name}")
    yield name
    _request(conn, "DELETE", f"/{name}")


def test_accents_count_in_new_indices(conn, analyzed):
    assert _request(conn, "PUT", f"/{analyzed}", {"mappings": {"properties": {"t": {"type": "text"}}}})[0] == 200
    assert _request(conn, "PUT", f"/{analyzed}/_doc/1?refresh=true", {"t": "Le Café", "late": "Über"})[0] == 201
    assert _finds(conn, analyzed, "t", "cafe", "café", "CAFÉ") == [0, 1, 1]
    assert _finds(conn, analyzed, "late", "uber", "über") == [0, 1]


def test_an_index_without_the_tag_keeps_folding_accents(conn, analyzed):
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        pg.execute(f"CREATE TABLE es.{analyzed} (_id TEXT PRIMARY KEY, _source TEXT)")
    fields = {"t": {"type": "text"}, "s": {"type": "text", "analyzer": "standard"},
              "w": {"type": "text", "analyzer": "whitespace"}}
    assert _request(conn, "PUT", f"/{analyzed}/_mapping", {"dynamic": True, "properties": fields})[0] == 200
    assert _request(conn, "PUT", f"/{analyzed}/_doc/1?refresh=true",
                    {"t": "Café", "s": "Café", "w": "Café", "late": "Café"})[0] == 201
    for field in ("t", "s", "late"):
        assert _finds(conn, analyzed, field, "cafe", "café") == [1, 1]
    assert _finds(conn, analyzed, "w", "cafe", "café", "Café") == [0, 0, 1]


def test_old_and_new_indices_in_one_statement(conn, analyzed):
    old = analyzed + "_old"
    _request(conn, "DELETE", f"/{old}")
    try:
        with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
            pg.execute(f"CREATE TABLE es.{old} (_id TEXT PRIMARY KEY, _source TEXT)")
            assert _request(conn, "PUT", f"/{old}/_mapping", {"dynamic": True})[0] == 200
            for index in (old, analyzed):
                assert _request(conn, "PUT", f"/{index}/_doc/1?refresh=true", {"t": "Café"})[0] == 201
            both = " UNION ALL ".join(
                f"""SELECT '{index}' FROM es."{index}$text" WHERE t @@ plainto_tsquery(%(q)s)"""
                for index in (old, analyzed))
            assert [r[0] for r in pg.execute(both, {"q": "cafe"}).fetchall()] == [old]
            assert sorted(r[0] for r in pg.execute(both, {"q": "café"}).fetchall()) == sorted([old, analyzed])
    finally:
        _request(conn, "DELETE", f"/{old}")


@pytest.fixture()
def old_and_new(conn, analyzed):
    old = analyzed + "_old"
    _request(conn, "DELETE", f"/{old}")
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        pg.execute(f"CREATE TABLE es.{old} (_id TEXT PRIMARY KEY, _source TEXT)")
    assert _request(conn, "PUT", f"/{analyzed}")[0] == 200
    fields = {"d": {"type": "date"}, "s": SLASH, "e": {"type": "date", "format": "dd/MM/yyyy"}}
    for name in (old, analyzed):
        assert _request(conn, "PUT", f"/{name}/_mapping", {"dynamic": True, "properties": fields})[0] == 200
    yield old, analyzed
    _request(conn, "DELETE", f"/{old}")


MIDNIGHT = "2026-03-26T00:00:00"
SPACED = "2026-03-26T10:11:12"


@pytest.mark.parametrize("field, value, old, new", [
    ("d", "2026-03-26 10:11:12", SPACED, 400),
    ("d", "2026/03/26 10:11:12", SPACED, 400),
    ("d", "", None, 400),
    ("d", 2026, "1970-01-01T00:00:02.026", "2026-01-01T00:00:00"),
    ("d", "2026", 400, "2026-01-01T00:00:00"),
    ("d", str(NOON), 400, SPACED),
    ("d", 1.5, 400, "1970-01-01T00:00:00.001"),
    ("d", NOON, SPACED, SPACED),
    ("d", "2026-03-26T12:11:12+02:00", SPACED, SPACED),
    ("d", "x", 400, 400),
    ("s", "2026-03-26", MIDNIGHT, 400),
    ("s", "2026/03/26", MIDNIGHT, MIDNIGHT),
    ("s", "", None, 400),
    ("e", "26/03/2026", MIDNIGHT, MIDNIGHT),
    ("e", "2026-03-26", 400, 400),
    ("late", "2026-03-26", MIDNIGHT, MIDNIGHT),
])
def test_old_indices_read_dates_leniently(conn, old_and_new, field, value, old, new):
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        for name, expected in zip(old_and_new, (old, new)):
            status, body = _request(conn, "PUT", f"/{name}/_doc/1?refresh=true", {field: value})
            assert status == (400 if expected == 400 else 201), body
            if status == 201:
                stored = pg.execute(f'SELECT "{field}" FROM es.{name}').fetchone()[0]
                assert (stored and stored.isoformat().removesuffix("000")) == expected


@pytest.mark.parametrize("query, old, new", [
    ({"range": {"d": {"gte": "2026-03-26 10:11:12"}}}, 1, 400),
    ({"range": {"d": {"lte": "2026-03-26"}}}, 0, 1),
    ({"range": {"d": {"gt": "2026-03-26"}}}, 1, 0),
    ({"range": {"s": {"lte": "2026-03-26"}}}, 0, 400),
    ({"term": {"d": "2026-03-26 10:11:12"}}, 1, 400),
    ({"term": {"d": "2026-03-26"}}, 0, 1),
    ({"term": {"d": "2026-03-26T10:11:12"}}, 1, 1),
    ({"range": {"d": {"gte": ""}}}, 400, 400),
    ({"range": {"d": {"lte": "26/03/2026", "format": "dd/MM/yyyy"}}}, 1, 1),
    ({"range": {"d": {"gte": NOON, "lte": NOON}}}, 1, 1),
    ({"range": {"e": {"lte": "26/03/2026"}}}, 1, 1),
    ({"term": {"y": 2026}}, 1, 0),
])
def test_old_indices_compare_dates_as_instants(conn, old_and_new, query, old, new):
    for name, expected in zip(old_and_new, (old, new)):
        document = {"d": "2026-03-26T10:11:12Z", "s": "2026/03/26 10:11:12", "e": "26/03/2026",
                    "y": "1970-01-01T00:00:02.026"}
        assert _request(conn, "PUT", f"/{name}/_doc/1?refresh=true", document)[0] == 201
        status, body = _request(conn, "POST", f"/{name}/_count", {"query": query})
        assert (body["count"] if status == 200 else status) == expected, body


def test_old_indices_do_not_show_it(conn, old_and_new):
    old, new = (_request(conn, "GET", f"/{name}/_mapping")[1][name] for name in old_and_new)
    assert old == new


@pytest.mark.parametrize("analyzer, found, missed", [
    ("standard", ["wi", "FI", "l'été", "x_y"], ["wi_fi", "ete"]),
    ("whitespace", ["Wi-Fi,", "L'Été"], ["wi-fi,", "Wi", "l'été"]),
    ("simple", ["wi", "été", "Y"], ["ete", "7"]),
    ("keyword", ["Wi-Fi, L'Été x_y 7"], ["Wi", "wi-fi, l'été x_y 7"]),
    ("folding", ["ETE L'ete", "l'été"], ["ete"]),
    ("letters", ["Wi", "Été"], ["wi", "7"]),
    ("lower", ["été"], ["Ete"]),
    ("spaces", ["wi-fi,", "L'ÉTÉ"], ["Wi", "l'ete"]),
    ("exact_fold", ["wi-fi, l'ete X_Y 7"], ["wi"]),
])
def test_analyzers(conn, analyzed, analyzer, found, missed):
    settings = {"analysis": {"analyzer": {
        **FOLDING["analysis"]["analyzer"],
        "letters": {"type": "custom", "tokenizer": "letter"},
        "lower": {"tokenizer": "lowercase", "filter": []},
        "spaces": {"tokenizer": "whitespace", "filter": "lowercase"},
        "exact_fold": {"tokenizer": "keyword", "filter": ["asciifolding", "lowercase"]},
    }}}
    field = {"type": "text", "analyzer": analyzer}
    assert _request(conn, "PUT", f"/{analyzed}", {
        "settings": settings, "mappings": {"properties": {"a": field}}})[0] == 200
    # An analyzer can be named by a field that comes later.
    assert _request(conn, "PUT", f"/{analyzed}/_mapping", {"properties": {"b": field}})[0] == 200
    text = "Wi-Fi, L'Été x_y 7"
    assert _request(conn, "PUT", f"/{analyzed}/_doc/1?refresh=true", {"a": text, "b": text})[0] == 201
    for name in ("a", "b"):
        assert _finds(conn, analyzed, name, *found) == [1] * len(found)
        assert _finds(conn, analyzed, name, *missed) == [0] * len(missed)
    mapping = _request(conn, "GET", f"/{analyzed}/_mapping")[1][analyzed]["mappings"]
    assert mapping["properties"] == {"a": field, "b": field}


def test_default_analyzer_of_an_index(conn, analyzed):
    settings = {"analysis": {"analyzer": {"default": {"tokenizer": "whitespace", "filter": ["asciifolding"]}}}}
    assert _request(conn, "PUT", f"/{analyzed}", {
        "settings": settings, "mappings": {"properties": {
            "t": {"type": "text"}, "s": {"type": "text", "analyzer": "standard"}}}})[0] == 200
    assert _request(conn, "PUT", f"/{analyzed}/_doc/1?refresh=true",
                    {"t": "Le Café", "s": "Le Café", "late": "Le Café"})[0] == 201
    for field in ("t", "late"):
        assert _finds(conn, analyzed, field, "Cafe", "cafe") == [1, 0]
    assert _finds(conn, analyzed, "s", "cafe", "café") == [0, 1]
    mapping = _request(conn, "GET", f"/{analyzed}/_mapping")[1][analyzed]["mappings"]
    assert mapping["properties"]["t"] == {"type": "text"}


def test_the_analyzer_of_a_field_stays(conn, analyzed):
    field = {"type": "text", "analyzer": "whitespace"}
    assert _request(conn, "PUT", f"/{analyzed}", {"mappings": {"properties": {"t": field}}})[0] == 200
    assert _request(conn, "PUT", f"/{analyzed}/_mapping", {"properties": {"t": field}})[0] == 200
    for changed in ({"type": "text"}, {"type": "text", "analyzer": "simple"}):
        _refused(_request(conn, "PUT", f"/{analyzed}/_mapping", {"properties": {"t": changed}}),
                 "Mapper for [t] conflicts with existing mapper")


@pytest.mark.parametrize("field, reason", [
    ({"analyzer": "nope"}, "analyzer [nope] has not been configured in mappings"),
    ({"analyzer": "english"}, "[analyzer] on field [f] is not supported yet"),
    ({"analyzer": "stop"}, "[analyzer] on field [f] is not supported yet"),
    ({"analyzer": "folding", "search_analyzer": "standard"}, "[search_analyzer] on field [f] is not supported yet"),
    ({"analyzer": "stems"}, "[analyzer] on field [f] is not supported yet"),
])
def test_analyzers_refused(conn, field, reason):
    name = STRICT + "_m"
    settings = {"analysis": {"analyzer": {
        **FOLDING["analysis"]["analyzer"], "stems": {"tokenizer": "standard", "filter": ["porter_stem"]}}}}
    _refused(_request(conn, "PUT", f"/{name}", {
        "settings": settings, "mappings": {"properties": {"f": {"type": "text", **field}}}}),
        reason, kind="mapper_parsing_exception")
    assert _request(conn, "HEAD", f"/{name}")[0] == 404


@pytest.mark.parametrize("analyzer, reason", [
    ({"type": "nope"}, "Unknown analyzer type [nope] for [a]"),
    ({"tokenizer": "nope"}, "Custom Analyzer [a] failed to find tokenizer under name [nope]"),
    ({"filter": ["lowercase"]}, "analyzer [a] must specify either an analyzer type, or a tokenizer"),
])
def test_analyzer_definitions_refused(conn, analyzer, reason):
    _refused(_request(conn, "PUT", f"/{STRICT}_m", {
        "settings": {"analysis": {"analyzer": {"a": analyzer}}}}), reason)


TEXT = {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}}
SLASH = {"type": "date", "format": "yyyy/MM/dd HH:mm:ss||yyyy/MM/dd||epoch_millis"}
DETECTED = {"s": TEXT, "n": {"type": "long"}, "f": {"type": "float"}, "b": {"type": "boolean"},
            "d": {"type": "date"}, "sl": SLASH, "x_y": TEXT}


@pytest.mark.parametrize("mappings, changed", [
    ({"dynamic_templates": []}, {}),
    ({"date_detection": False}, {"d": TEXT, "sl": TEXT}),
    ({"date_detection": False, "dynamic_templates": [{"strings_as_keyword": {
        "match_mapping_type": "string", "mapping": {"type": "keyword", "ignore_above": 1024}}}]},
     dict.fromkeys(("s", "d", "sl", "x_y"), {"type": "keyword", "ignore_above": 1024})),
    ({"dynamic_templates": [
        {"message_field": {"path_match": "s", "match_mapping_type": "string",
                           "mapping": {"type": "text", "norms": False}}},
        {"string_fields": {"match": "*", "match_mapping_type": "string",
                           "mapping": {"norms": False, **TEXT}}}]},
     {"s": {"type": "text"}}),
    ({"dynamic_templates": [{"a": {"match_mapping_type": "*", "mapping": {"store": False}}}]},
     {"s": {"type": "text"}, "x_y": {"type": "text"}}),
    ({"dynamic_templates": [
        {"a": {"match": ["n", "f*"], "unmatch": "foo", "mapping": {"type": "{dynamic_type}"}}},
        {"b": {"match": "*_*", "mapping": {"type": "keyword", "meta": {"was": "{name}"}}}}]},
     {"x_y": {"type": "keyword", "meta": {"was": "x_y"}}}),
    ({"dynamic_templates": [{"a": {"match_mapping_type": "date", "mapping": {"type": "keyword"}}}]},
     {"d": {"type": "keyword"}, "sl": {"type": "keyword"}}),
    ({"dynamic_templates": [{"a": {"unmatch_mapping_type": ["long", "date"], "path_unmatch": "x*",
                                   "mapping": {"type": "keyword"}}}]},
     dict.fromkeys(("s", "f", "b"), {"type": "keyword"})),
    ({"dynamic_templates": [{"a": {"match_mapping_type": "long", "mapping": {"type": "integer"}}},
                            {"b": {"match_mapping_type": "string",
                                   "mapping": {"type": "text", "analyzer": "whitespace"}}}]},
     {"n": {"type": "integer"}, **dict.fromkeys(("s", "x_y"), {"type": "text", "analyzer": "whitespace"})}),
])
def test_dynamic_templates(conn, analyzed, mappings, changed):
    assert _request(conn, "PUT", f"/{analyzed}", {"mappings": mappings})[0] == 200
    document = {"s": "a b", "n": 1, "f": 1.5, "b": True, "d": "2026-03-26", "sl": "2026/03/26", "x_y": "q"}
    assert _request(conn, "PUT", f"/{analyzed}/_doc/1", document)[0] == 201
    mapping = _request(conn, "GET", f"/{analyzed}/_mapping")[1][analyzed]["mappings"]
    assert mapping == {**mappings, "properties": {**DETECTED, **changed}}


def test_dynamic_templates_are_replaced(conn, analyzed):
    def templates(name, type_):
        return {"dynamic_templates": [{name: {"match": f"{name}*", "mapping": {"type": type_}}}]}

    assert _request(conn, "PUT", f"/{analyzed}", {"mappings": templates("a", "keyword")})[0] == 200
    assert _request(conn, "PUT", f"/{analyzed}/_mapping", templates("z", "long"))[0] == 200
    assert _request(conn, "PUT", f"/{analyzed}/_doc/1", {"z1": "abc"})[0] == 400
    assert _request(conn, "PUT", f"/{analyzed}/_doc/1", {"z1": "7", "a1": "abc"})[0] == 201
    mapping = _request(conn, "GET", f"/{analyzed}/_mapping")[1][analyzed]["mappings"]
    assert mapping == {**templates("z", "long"), "properties": {"z1": {"type": "long"}, "a1": TEXT}}


@pytest.mark.parametrize("template, reason", [
    ({"match": "x"}, "template [a] must have either mapping or runtime set"),
    ({"match_mapping_type": "text", "mapping": {"type": "keyword"}}, "No field type matched on [text]"),
    ({"match": "x", "nope": 1, "mapping": {"type": "keyword"}}, "Illegal dynamic template parameter: [nope]"),
    ({"match": "x", "mapping": {"type": "nope"}}, "dynamic template [a] is not supported"),
    ({"match": "x", "mapping": {"type": "text", "analyzer": "nope"}}, "dynamic template [a] is not supported"),
    ({"match": "x", "match_pattern": "regex", "mapping": {"type": "keyword"}}, "[match_pattern]"),
    ({"match": "x", "runtime": {}}, "[runtime] of dynamic template [a] is not supported yet"),
])
def test_dynamic_templates_refused(conn, template, reason):
    name = STRICT + "_m"
    _refused(_request(conn, "PUT", f"/{name}", {"mappings": {"dynamic_templates": [{"a": template}]}}),
             reason, kind="mapper_parsing_exception")
    assert _request(conn, "HEAD", f"/{name}")[0] == 404


def test_indices_created_at_once_share_an_analyzer(conn):
    names = [f"{STRICT}_at_once_{i}" for i in range(8)]
    body = {"settings": {"analysis": {"analyzer": {"a": {
                "tokenizer": "letter", "filter": ["asciifolding", "lowercase", "asciifolding"]}}}},
            "mappings": {"properties": {"t": {"type": "text", "analyzer": "a"}}}}
    barrier = Barrier(len(names))

    def create(name):
        import http.client
        own = _authorize(http.client.HTTPConnection(HOST, PORT, timeout=60))
        _request(own, "DELETE", f"/{name}")
        barrier.wait()
        return _request(own, "PUT", f"/{name}", body)[0]

    try:
        with ThreadPoolExecutor(len(names)) as pool:
            assert list(pool.map(create, names)) == [200] * len(names)
    finally:
        for name in names:
            _request(conn, "DELETE", f"/{name}")


@pytest.mark.parametrize("settings, reason", [
    ({"nope": 1}, "unknown setting [index.nope]"),
    ({"index": {"a": {"b": 1}}}, "unknown setting [index.a.b]"),
    ({"index.uuid": "x"}, "unknown setting [index.uuid]"),
    ({"number_of_shards": "x"}, "Failed to parse value [x] for setting [index.number_of_shards]"),
    ({"number_of_shards": 0}, "must be >= 1"),
    ({"number_of_replicas": -1}, "must be >= 0"),
    ({"refresh_interval": "zz"}, "as a time value"),
    ({"codec": "zz"}, "unknown value for [index.codec]"),
    ({"mode": "zz"}, "is an invalid index mode"),
    ({"mode": "columnar"}, "index mode [columnar] is not supported yet"),
    ({"index": {"mode": "lookup", "number_of_shards": 2}}, "must have [index.number_of_shards] set to 1 or unset"),
    ({"soft_deletes.enabled": False}, "soft-deletes disabled is no longer supported"),
    ({"index.blocks.write": True}, "[index.blocks.write] with value [true] is not supported yet"),
    ({"mapping.ignore_malformed": True}, "[index.mapping.ignore_malformed] with value [true] is not supported yet"),
])
def test_settings_refused(conn, settings, reason):
    _refused(_request(conn, "PUT", f"/{STRICT}_m", {"settings": settings}), reason)
    assert _request(conn, "HEAD", f"/{STRICT}_m")[0] == 404


@pytest.mark.parametrize("body, reason, kind", [
    ({"mapping": {}}, "unknown key [mapping] for create index", "parse_exception"),
    ({"mappings": []}, "key [mappings] must be an object", "parse_exception"),
    ({"mappings": None}, "key [mappings] must be an object", "parse_exception"),
    ({"settings": "x"}, "key [settings] must be an object", "parse_exception"),
    *(({"mappings": mapping}, reason, "mapper_parsing_exception") for mapping, reason in [
        ({"bogus": 1}, "Root mapping definition has unsupported parameters:  [bogus : 1]"),
        ({"_routing": {"required": True}}, "[_routing.required] is not supported yet"),
        ({"_routing": {"bogus": 1}}, "unknown parameter [bogus] on metadata field [_routing]"),
        ({"_source": {"enabled": False}}, "[_source.enabled] is not supported yet"),
        ({"_source": {"includes": ["a"]}}, "[_source.includes] is not supported yet"),
        ({"runtime": {"r": {"type": "long"}}}, "[runtime] is not supported yet"),
        ({"subobjects": False}, "[subobjects] is not supported yet"),
        ({"properties": {"f": {"type": "long", "analyzer": "standard"}}},
         "Mapping definition for [f] has unsupported parameters:  [analyzer : standard]"),
        ({"properties": {"f": {"type": "keyword", "format": "x"}}}, "unsupported parameters:  [format : x]"),
        ({"properties": {"f": {"type": "text", "ignore_above": 5}}}, "unsupported parameters:  [ignore_above : 5]"),
        ({"properties": {"f": {"type": "long", "enabled": False}}}, "unsupported parameters:  [enabled : false]"),
        ({"properties": {"f": {"type": "date", "bogus": [1]}}}, "unsupported parameters:  [bogus : [1]]"),
    ]),
])
def test_create_refused(conn, body, reason, kind):
    _refused(_request(conn, "PUT", f"/{STRICT}_m", body), reason, kind=kind)
    assert _request(conn, "HEAD", f"/{STRICT}_m")[0] == 404


def test_es9_routing_not_required(conn, client, fresh_indices):
    name = fresh_indices("routing")
    client.indices.create(index=name, mappings={"_routing": {"required": False}, "_source": {}})
    client.indices.put_mapping(index=name, routing={})
    _refused(_request(conn, "PUT", f"/{name}/_mapping", {"_routing": {"required": True}}),
             "[_routing.required] is not supported yet", kind="mapper_parsing_exception")
    assert client.indices.get_mapping(index=name).body == {name: {"mappings": {}}}


def test_es9_mapping_meta(client, fresh_indices):
    name = fresh_indices("meta")
    client.indices.create(index=name, mappings={
        "_meta": {"owner": "a"}, "properties": {"n": {"type": "long", "meta": {"unit": "ms"}}}})
    assert client.indices.get_mapping(index=name)[name]["mappings"] == {
        "_meta": {"owner": "a"}, "properties": {"n": {"type": "long", "meta": {"unit": "ms"}}}}
    client.indices.put_mapping(index=name, meta={"owner": "b"})
    assert client.indices.get_mapping(index=name)[name]["mappings"]["_meta"] == {"owner": "b"}


@pytest.mark.parametrize("document", [
    '{"n":1,"n":2}', '{"n":1,"k":"a","n":1}', '{"n":1,"n":null}', '{"new":1,"new":1}', '{"new":null,"new":1}'])
def test_duplicate_fields_refused(conn, client, fresh_indices, document):
    name = fresh_indices("duplicates")
    client.indices.create(index=name, mappings={"properties": {"n": {"type": "long"}, "k": {"type": "keyword"}}})
    def send(method, path, body):
        conn.request(method, f"/{name}/{path}", body=body, headers={"Content-Type": "application/json"})
        response = conn.getresponse()
        return response.status, json.loads(response.read())
    _refused(send("PUT", "_doc/1", document), "Duplicate field", kind="document_parsing_exception")
    lines = ['{"index":{"_id":"1"}}', '{"n":1,"k":"a"}', '{"index":{"_id":"2"}}', document,
             '{"index":{"_id":"3"}}', '{"n":1,"k":"a"}', ""]
    status, body = send("POST", "_bulk?refresh=true", "\n".join(lines))
    assert [item["index"]["status"] for item in body["items"]] == [201, 400, 201], body
    status, body = send("POST", "_update/1", '{"doc":%s}' % document)
    assert (status, "Duplicate field" in body["error"]["reason"]) == (400, True), body
    assert client.count(index=name, query={"term": {"n": 1}})["count"] == 2




@pytest.mark.parametrize("format, accepted, refused", [
    (None, {"2026-03-26T10:11:12Z": NOON, "2026-03-26T10:11:12.5+02:00": NOON - 7199500, "2026-03-26T": DAY,
            "2026-03-26T10-01": DAY + 39600000, "2026": 1767225600000, str(NOON): NOON, NOON: NOON, 2026: 1767225600000,
            "-1.5": -2, 1.5: 1, "20260326": 20260326, 5: 5},
     ["2026-03-26 10:11:12", "2026-3-6", "2026/03/26", "2026-02-30", "2026-03-26T24:00:00", "", " ", "2026-03-26 ",
      "26/03/2026", "now", "2026-03-26T10:11:12 UTC", True]),
    ("yyyy-MM-dd", {"2026-03-26": DAY}, ["2026-03-26T10", "2026-3-26", "2026", NOON, str(NOON), 2026]),
    ("dd/MM/yyyy||epoch_second", {"26/03/2026": DAY, NOON // 1000: NOON, "1774519872.123456": NOON + 123},
     ["03/26/2026", "2026-03-26"]),
    ("yyyy-MM-dd HH:mm:ss.SSS", {"2026-03-26 10:11:12.001": NOON + 1}, ["2026-03-26 10:11:12", "2026-03-26 10:11:12.1"]),
    ("dd/MMM/yyyy:HH:mm:ss Z", {"26/Mar/2026:10:11:12 +0200": NOON - 7200000},
     ["26/mar/2026:10:11:12 +0200", "26/Mar/2026:10:11:12 +02:00", "26/Mar/2026:10:11:12 Z"]),
    ("yyyy-MM-dd'T'HH:mm:ss[.SSS][XXX]", {
        "2026-03-26T10:11:12": NOON, "2026-03-26T10:11:12.001Z": NOON + 1, "2026-03-26T10:11:12-01:00": NOON + 3600000},
     ["2026-03-26T10:11:12.1", "2026-03-26T10:11:12+0100"]),
    ("yyyyMMddHHmmss", {"20260326101112": NOON}, ["2026032610111", "20261326101112"]),
    ("d.M.yy", {"26.3.26": DAY, "26.03.26": DAY}, ["26.3.2026"]),
    ("HH 'o''clock'", {"10 o'clock": 36000000}, ["10 oclock"]),
    ("date", {"2026-3-26": DAY, "2026": 1767225600000}, ["2026-03-26T10"]),
    ("strict_date", {"2026-03-26": DAY}, ["2026-3-26", "2026"]),
    ("basic_date_time", {"20260326T101112.000Z": NOON}, ["20260326T101112Z"]),
    ("strict_date_time_no_millis", {"2026-03-26T10:11:12Z": NOON}, ["2026-03-26T10:11:12", "2026-03-26T10:11:12.1Z"]),
])
def test_es9_date_formats(client, fresh_indices, format, accepted, refused):
    name = fresh_indices("dates")
    field = {"type": "date", **({"format": format} if format else {})}
    client.indices.create(index=name, mappings={"properties": {"d": field}})
    assert _fields(client, name) == {"d": field}
    values = [*accepted, *refused]
    reply = client.bulk(index=name, refresh=True, operations=[
        line for key, value in enumerate(values) for line in ({"index": {"_id": str(key)}}, {"d": value})])
    assert [item["index"]["status"] for item in reply["items"]] == [201] * len(accepted) + [400] * len(refused)
    hits = client.search(index=name, sort=["d"], size=50)["hits"]["hits"]
    assert {values[int(hit["_id"])]: hit["sort"][0] for hit in hits} == accepted


@pytest.mark.parametrize("format, reason", [
    ("bogus", "Invalid format: [bogus]"), ("yyyy-MM-dd||", "Cannot have empty element"),
    ("yyyy-MM-dd'T", "incomplete string literal"), ("yyyy]", "contains ] without previous ["),
    ("yyyy#MM", "reserved character: '#'"), ("YYYY-MM-dd", "not supported yet"), ("week_date", "not supported yet"),
    ("yyyyMd", "not supported yet"), ("yyyy-MM-dd hh:mm a", "not supported yet")])
def test_date_format_refused(conn, format, reason):
    body = {"mappings": {"properties": {"d": {"type": "date", "format": format}}}}
    _refused(_request(conn, "PUT", f"/{STRICT}_m", body), reason, kind="mapper_parsing_exception")


def test_es9_date_format_changes(conn, client, fresh_indices):
    name = fresh_indices("date_change")
    client.indices.create(index=name, mappings={"properties": {
        "d": {"type": "date", "format": "strict_date_optional_time||epoch_millis"}, "e": {"type": "date", "format": "yyyy"}}})
    assert _fields(client, name) == {"d": {"type": "date"}, "e": {"type": "date", "format": "yyyy"}}
    _refused(_request(conn, "PUT", f"/{name}/_mapping", {"properties": {"d": {"type": "date", "format": "yyyy"}}}),
             "Cannot update parameter [format]")


@pytest.fixture
def two_dates(client, fresh_indices):
    name = fresh_indices("two_dates")
    client.indices.create(index=name, mappings={"properties": {
        "d": {"type": "date"}, "e": {"type": "date", "format": "dd/MM/yyyy"}, "n": {"type": "long"}}})
    client.index(index=name, id="1", document={"d": "2026-03-26T10:11:12.123Z", "e": "26/03/2026"})
    client.index(index=name, id="2", document={"e": "01/01/2027"}, refresh=True)
    return name


@pytest.mark.parametrize("field, bounds, ids", [
    ("d", {"gte": "26/03/2026", "format": "dd/MM/yyyy"}, "1"),
    ("d", {"gt": "26/03/2026", "format": "dd/MM/yyyy"}, ""),
    ("d", {"lte": "26/03/2026", "format": "dd/MM/yyyy"}, "1"),
    ("d", {"format": "yyyy", "lte": "2026"}, ""),
    ("d", {"gt": "2026", "format": "yyyy"}, "1"),
    ("d", {"gt": "2026-03-26T10:11"}, ""),
    ("d", {"lte": "2026-03-26T10:11"}, "1"),
    ("d", {"lt": "2026-03-26T10:11:12.123"}, ""),
    ("d", {"lte": NOON // 1000, "format": "epoch_second"}, "1"),
    ("d", {"gte": NOON, "lte": NOON + 123}, "1"),
    ("e", {"gt": "26/03/2026"}, "2"),
    ("e", {"gte": DAY, "lt": "2027-01-01", "format": "epoch_millis||yyyy-MM-dd"}, "1"),
])
def test_es9_date_ranges(client, two_dates, field, bounds, ids):
    hits = client.search(index=two_dates, query={"range": {field: bounds}})["hits"]["hits"]
    assert sorted(hit["_id"] for hit in hits) == list(ids)


def test_es9_date_terms(conn, client, two_dates):
    for field, value in (("d", "2026-03-26"), ("e", "26/03/2026"), ("d", NOON + 123)):
        hits = client.search(index=two_dates, query={"term": {field: value}})["hits"]["hits"]
        assert [hit["_id"] for hit in hits] == ["1"]
    for query in ({"range": {"d": {"gte": "26/03/2026"}}}, {"range": {"e": {"gte": "2026-03-26"}}}, {"term": {"e": "x"}}):
        _refused(_request(conn, "POST", f"/{two_dates}/_search", {"query": query}), "failed to parse date field",
                 kind="parse_exception")


def test_es9_date_output(conn, client, two_dates):
    for format, first in (("dd/MM/yyyy", "26/03/2026"), ("epoch_second", "1774519872.123"), ("MMM d yy H:m:s.SS X", "Mar 26 26 10:11:12.12 Z"),
                          ("strict_date_optional_time", "2026-03-26T10:11:12.123Z"), ("yyyy||epoch_millis", "2026")):
        hits = client.search(index=two_dates, sort=[{"d": {"order": "asc", "format": format}}])["hits"]["hits"]
        assert [hit["sort"] for hit in hits] == [[first], [None]]
    _refused(_request(conn, "POST", f"/{two_dates}/_search", {"sort": [{"n": {"format": "yyyy"}}]}), "custom formats")
    _refused(_request(conn, "POST", f"/{two_dates}/_search", {"sort": [{"d": {"format": "nope"}}]}), "Invalid format")
    buckets = client.search(index=two_dates, size=0, aggs={"y": {"date_histogram": {
        "field": "e", "calendar_interval": "year"}}})["aggregations"]["y"]["buckets"]
    assert [bucket["key_as_string"] for bucket in buckets] == ["01/01/2026", "01/01/2027"]


DOCUMENT = {"n": 1, "k": "a", "o": {"p": 1, "q": 2}}


@pytest.mark.parametrize("url, body, expected", [
    ("", None, None),
    ("_source=true", None, {**DOCUMENT, "n": 2}),
    ("_source=false", None, None),
    ("_source=n,o.p", None, {"n": 2, "o": {"p": 1}}),
    ("_source_includes=o.*&_source_excludes=o.q", None, {"o": {"p": 1}}),
    ("", True, {**DOCUMENT, "n": 2}),
    ("", False, None),
    ("", "k", {"k": "a"}),
    ("", ["k", "n"], {"k": "a", "n": 2}),
    ("", {"excludes": ["o"]}, {"k": "a", "n": 2}),
    ("_source=k", ["n"], {"n": 2}),
    ("_source=true", False, None),
    ("_source=false", True, {**DOCUMENT, "n": 2}),
])
def test_es9_update_returns_source(conn, client, fresh_indices, url, body, expected):
    name = fresh_indices("returned")
    client.index(index=name, id="1", document=DOCUMENT)
    request = {"doc": {"n": 2}}
    if body is not None:
        request["_source"] = body
    for result in ("updated", "noop"):
        status, answer = _request(conn, "POST", f"/{name}/_update/1?{url}", request)
        assert (status, answer["result"]) == (200, result), answer
        if expected is None:
            assert "get" not in answer
        else:
            assert answer["get"] == {"_seq_no": 0, "_primary_term": 1, "found": True, "_source": expected}


def test_es9_bulk_update_returns_source(conn, client, fresh_indices):
    name = fresh_indices("returned_bulk")
    def bulk(url, *actions):
        lines = [json.dumps(line) for action, request in actions for line in ({"update": action}, request)]
        conn.request("POST", f"/{name}/_bulk?refresh=true&{url}", body="\n".join([*lines, ""]),
                     headers={"Content-Type": "application/x-ndjson"})
        response = conn.getresponse()
        answer = json.loads(response.read())
        if response.status != 200:
            return response.status, answer
        return [item["update"].get("get", {}).get("_source") for item in answer["items"]]
    upsert = {"doc": {"n": 1, "k": "a"}, "doc_as_upsert": True}
    assert bulk("", ({"_id": "1"}, upsert), ({"_id": "2", "_source": True}, upsert),
                ({"_id": "2", "_source": "k"}, {"doc": {"n": 2}}),
                ({"_id": "1"}, {"doc": {"n": 3}, "_source": ["n"]}),
                ({"_id": "1", "_source": True}, {"doc": {"new": 1}, "_source": False}),
                ({"_id": "3", "_source": True}, {"doc": {"n": 1}})) == [
        None, {"n": 1, "k": "a"}, {"k": "a"}, {"n": 3}, {"n": 3, "k": "a", "new": 1}, None]
    for value in ("true", "false", "k"):
        shown = {"true": {"n": 3, "k": "a", "new": 1}, "false": None, "k": {"k": "a"}}[value]
        assert bulk(f"_source={value}", ({"_id": "1"}, {"doc": {"n": 3}, "_source": ["n"]}),
                    ({"_id": "1", "_source": "new"}, {"doc": {"n": 3}})) == [shown, {"new": 1}]
    _refused(bulk("", ({"_id": "1", "_source": ["n"]}, {"doc": {"n": 3}})),
             "expected a simple value for field [_source] but found [START_ARRAY]")


def test_mapping_parameters_without_effect(conn):
    name = STRICT + "_m"
    try:
        assert _request(conn, "PUT", f"/{name}", {
            "settings": {"number_of_shards": 1, "index": {
                "refresh_interval": "1s", "analysis": {"analyzer": {
                    "mine": {"type": "english"}}}}},
            "mappings": {"dynamic": False, "properties": {
                "t": {"type": "text", "analyzer": "standard"},
                "k": {"type": "keyword", "ignore_above": 256},
                "d": {"type": "date", "format":
                      "strict_date_optional_time||epoch_millis"}}}})[0] == 200
    finally:
        _request(conn, "DELETE", f"/{name}")


@pytest.mark.parametrize("body", [
    {"sort": ["title"]}, {"sort": ["tag", {"title": "desc"}]},
    {"query": {"match": {"title": "zzz"}}, "sort": ["title"]},
    *({"size": 0, "aggs": {"x": {kind: {"field": "title"}}}}
      for kind in ("terms", "cardinality", "value_count", "min", "max", "sum",
                   "avg")),
    {"size": 0, "aggs": {"x": {"date_histogram": {
        "field": "title", "calendar_interval": "day"}}}},
])
def test_text_field_refuses_sort_and_aggregation(conn, strict, body):
    _refused(_search(conn, strict, body), "Fielddata is disabled on [title]")


def test_text_field_refuses_url_sort(conn, strict):
    _refused(_request(conn, "GET", f"/{strict}/_search?sort=title:desc"),
             "Fielddata is disabled on [title]")
