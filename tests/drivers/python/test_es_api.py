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

import psycopg
import pytest
from elasticsearch import Elasticsearch, helpers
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
    assert body == {"drv_es_nobody": {"mappings": {"properties": {}}}}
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
        {"mappings": {"properties": {"_meta": {"type": "long"}}}},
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


def test_update_missing_index(client):
    from elasticsearch import NotFoundError

    name = "drv_es_missing_update"
    with pytest.raises(NotFoundError) as exc:
        client.update(index=name, id="a", doc={"year": 1}, doc_as_upsert=True)
    assert exc.value.body["error"]["type"] == "index_not_found_exception"
    assert not client.indices.exists(index=name)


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


def test_large_bulk_with_documents_shaped_like_actions(conn, index):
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
        assert status == 200 and body["errors"]
        assert body["items"][0]["index"]["error"]["type"] == "index_not_found_exception"
        status, body = _request(conn, "POST", f"/{name}/_update/b", {"doc": {"code": "z"}})
        assert status == 404 and body["error"]["type"] == "index_not_found_exception"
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
    assert status == 404
    assert body["error"]["type"] == "index_not_found_exception"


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

    # URL params apply when the body does not override them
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
    integer fields, and an empty string is null for non-string fields."""
    payload = (
        '{"index":{"_id":"c1"}}\n'
        '{"year":"1992","rating":"4.5","in_print":"true"}\n'
        '{"index":{"_id":"c2"}}\n'
        '{"year":1993.7,"rating":2}\n'
        '{"index":{"_id":"c3"}}\n'
        '{"year":"","published":"","rating":"","in_print":""}\n'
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
    assert all("_explanation" not in hit for hit in body["hits"]["hits"])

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
    assert '"sum_i":{"value":0.0}' in raw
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


def _hits(body):
    return [(hit["_index"], hit["_id"]) for hit in body["hits"]["hits"]]


def _aliases(conn, *actions):
    return _request(conn, "POST", "/_aliases", {"actions": list(actions)})


@pytest.fixture()
def pair(conn):
    """Two indices with different field types; dropped afterwards."""
    names = ("drv_es_pair_a", "drv_es_pair_b")
    types = ({"title": "text", "tag": "keyword", "views": "long", "n": "integer"},
             {"title": "text", "tag": "keyword", "views": "integer", "n": "float"})
    docs = ([("1", {"title": "quick brown fox", "tag": "a", "views": 5, "n": 1}),
             ("2", {"title": "lazy dog", "tag": "b", "views": 50, "n": 2}),
             ("3", {"title": "quick quick dog", "tag": "a", "views": 500})],
            [("1", {"title": "the quick fox jumps", "tag": "c", "views": 7, "n": 1.5}),
             ("4", {"title": "a very slow turtle", "tag": "a", "views": 50, "n": 2}),
             ("5", {"title": "fox", "tag": "b", "views": 1})])
    for name, fields, rows in zip(names, types, docs):
        _request(conn, "DELETE", f"/{name}")
        status, body = _request(conn, "PUT", f"/{name}", {"mappings": {
            "properties": {k: {"type": v} for k, v in fields.items()}}})
        assert status == 200, body
        for key, row in rows:
            assert _request(conn, "PUT", f"/{name}/_doc/{key}", row)[0] == 201
    yield names
    for name in names:
        _request(conn, "DELETE", f"/{name}")


def test_alias_lifecycle(conn, pair):
    a, b = pair
    done = {"acknowledged": True, "errors": False}
    assert _request(conn, "PUT", f"/{a}/_alias/drv_al") == (200, done)
    assert _request(conn, "POST", f"/{b}/_alias/drv_al",
                    {"is_write_index": True}) == (200, done)
    both = {a: {"aliases": {"drv_al": {}}},
            b: {"aliases": {"drv_al": {"is_write_index": True}}}}
    assert _request(conn, "GET", "/_alias/drv_al") == (200, both)
    assert _request(conn, "GET", "/drv_al/_alias") == (200, both)
    assert _request(conn, "GET", f"/{b}")[1][b]["aliases"] == both[b]["aliases"]
    assert _request(conn, "HEAD", "/_alias/drv_al")[0] == 200
    assert _request(conn, "HEAD", "/_alias/drv_nope")[0] == 404
    assert _request(conn, "GET", "/_alias/drv_nope") == (
        404, {"error": "alias [drv_nope] missing", "status": 404})
    assert _request(conn, "GET", "/_alias/drv_nope*") == (200, {})
    assert _request(conn, "DELETE", f"/{a}/_alias/drv_al") == (200, done)
    status, body = _request(conn, "DELETE", f"/{a}/_alias/drv_al")
    assert (status, body["error"]["type"]) == (404, "aliases_not_found_exception")
    assert _request(conn, "DELETE", f"/{b}")[0] == 200
    assert _request(conn, "GET", "/_alias/drv_al")[0] == 404
    assert _request(conn, "PUT", f"/{b}", {"aliases": {
        "drv_al": {}, "drv_al2": {"is_write_index": False}}})[0] == 200
    assert _request(conn, "GET", f"/{b}/_alias") == (200, {b: {"aliases": {
        "drv_al": {}, "drv_al2": {"is_write_index": False}}}})


def test_alias_refusals(conn, pair):
    a, b = pair
    assert _request(conn, "PUT", f"/{a}/_alias/drv_al")[0] == 200
    for method, path, body, status, kind in [
        ("PUT", f"/{a}/_alias/{b}", None, 400, "invalid_alias_name_exception"),
        ("PUT", f"/{a}/_alias/_x", None, 400, "invalid_alias_name_exception"),
        ("PUT", f"/{a}/_alias/x%20y", None, 400, "invalid_alias_name_exception"),
        ("PUT", "/drv_nope/_alias/x", None, 404, "index_not_found_exception"),
        ("PUT", "/drv_al/_alias/x", None, 400, "illegal_argument_exception"),
        ("PUT", "/drv_al", None, 400, "invalid_index_name_exception"),
        ("DELETE", "/drv_al", None, 400, "illegal_argument_exception"),
        ("PUT", f"/{a}/_alias/x", {"filter": {"term": {"tag": "a"}}}, 400,
         "illegal_argument_exception"),
        ("PUT", f"/{a}/_alias/x", {"routing": "1"}, 400,
         "illegal_argument_exception"),
        ("PUT", f"/{a}/_alias/x", {"bogus": 1}, 400, "x_content_parse_exception"),
        ("POST", "/_aliases", {"actions": []}, 400,
         "illegal_argument_exception"),
        ("PUT", "/drv_es_never", {"aliases": {b: {}}}, 400,
         "invalid_alias_name_exception"),
        ("PUT", "/drv_es_never", {"aliases": {"drv_es_never": {}}}, 400,
         "illegal_argument_exception"),
    ]:
        got, answer = _request(conn, method, path, body)
        assert (got, answer["error"]["type"]) == (status, kind), (path, answer)
    assert _request(conn, "HEAD", "/drv_es_never")[0] == 404
    assert _request(conn, "GET", f"/{a}/_alias")[1] == {
        a: {"aliases": {"drv_al": {}}}}


def test_alias_actions_are_atomic(conn, pair):
    a, b = pair
    add = lambda index, **more: {"add": {"index": index, "alias": "drv_al", **more}}
    remove = lambda index, **more: {
        "remove": {"index": index, "alias": "drv_al", **more}}
    assert _aliases(conn, add(a), add("drv_nope"))[0] == 404
    assert _aliases(conn, add(a), remove(b, must_exist=True))[0] == 404
    assert _aliases(conn, add(a, is_write_index=True),
                    add(b, is_write_index=True))[0] == 400
    assert _aliases(conn, add("drv_zz*"))[0] == 404
    assert _request(conn, "GET", "/_alias/drv_al")[0] == 404
    status, body = _aliases(conn, add(a), remove(b))
    assert (status, body["errors"]) == (200, True), body
    assert [r["status"] for r in body["action_results"]] == [200, 404], body
    assert _aliases(conn, {"remove_index": {"index": a}},
                    {"add": {"index": b, "alias": a}})[0] == 200
    assert _request(conn, "GET", f"/{a}/_doc/5")[1]["_index"] == b
    assert _request(conn, "GET", "/_alias/drv_al")[0] == 404
    assert _request(conn, "DELETE", f"/{b}/_alias/{a}")[0] == 200


def test_alias_reads_and_writes(conn, client, pair):
    a, b = pair
    assert _request(conn, "PUT", f"/{a}/_alias/drv_al")[0] == 200
    status, body = _request(conn, "PUT", "/drv_al/_doc/9", {"tag": "z"})
    assert (status, body["_index"]) == (201, a), body
    status, body = _request(conn, "POST", "/drv_al/_update/9", {"doc": {"views": 1}})
    assert (status, body["_index"], body["result"]) == (200, a, "updated"), body
    assert _request(conn, "PUT", "/drv_al/_create/9", {})[0] == 409
    status, body = _request(conn, "GET", "/drv_al/_doc/9")
    assert (body["_index"], body["_source"]) == (a, {"tag": "z", "views": 1})
    assert _request(conn, "GET", "/drv_al/_source/9")[1] == {"tag": "z", "views": 1}
    assert _request(conn, "HEAD", "/drv_al/_doc/9")[0] == 200
    docs = _request(conn, "POST", "/drv_al/_mget", {"ids": ["9", "none"]})[1]["docs"]
    assert [(d["_index"], d["found"]) for d in docs] == [(a, True), (a, False)]
    body = _request(conn, "POST", "/drv_al/_explain/9",
                    {"query": {"term": {"tag": "z"}}})[1]
    assert (body["_index"], body["matched"]) == (a, True), body
    status, body = _request(conn, "DELETE", "/drv_al/_doc/9")
    assert (status, body["_index"], body["result"]) == (200, a, "deleted"), body

    # Every line names the alias, as the bulk helper sends it, and mixed with
    # the index itself: both are the same documents.
    assert helpers.bulk(client, ({"_index": "drv_al", "_id": f"h{i}", "tag": "h"}
                                 for i in range(5))) == (5, [])
    items = client.bulk(operations=[
        {"index": {"_index": "drv_al", "_id": "m"}}, {"tag": "one"},
        {"index": {"_index": a, "_id": "m"}}, {"tag": "two"},
        {"delete": {"_index": "drv_al", "_id": "h0"}},
        {"index": {"_index": b, "_id": "m"}}, {"tag": "other"},
        {"index": {"_index": "drv_al", "_id": "r", "require_alias": True}}, {},
        {"index": {"_index": a, "_id": "r", "require_alias": True}}, {},
    ])["items"]
    items = [next(iter(item.values())) for item in items]
    assert [item["status"] for item in items] == [201, 200, 200, 201, 201, 404]
    assert [item["_index"] for item in items] == [a, a, a, b, a, a]
    assert _request(conn, "GET", f"/{a}/_doc/m")[1]["_source"] == {"tag": "two"}

    status, body = _request(conn, "PUT", f"/{a}/_doc/1?require_alias=true", {})
    assert status == 404 and "is not an alias" in body["error"]["reason"], body
    assert _request(conn, "PUT", "/drv_al/_doc/1?require_alias=true", {})[0] == 200

    # Two indices: no single document reads, and writes need a write index.
    assert _request(conn, "PUT", f"/{b}/_alias/drv_al")[0] == 200
    for method, path, body in [("GET", "/drv_al/_doc/1", None),
                               ("PUT", "/drv_al/_doc/1", {}),
                               ("DELETE", "/drv_al/_doc/1", None)]:
        status, answer = _request(conn, method, path, body)
        assert status == 400, answer
        assert answer["error"]["type"] == "illegal_argument_exception", answer
    assert _request(conn, "PUT", f"/{b}/_alias/drv_al",
                    {"is_write_index": True})[0] == 200
    assert _request(conn, "PUT", "/drv_al/_doc/w", {})[1]["_index"] == b


def test_switched_alias_reaches_open_connections(pair):
    """The next request on each connection sees the switch, also where the
    connection holds statements prepared for the name."""
    import http.client

    a, b = pair
    connections = [_authorize(http.client.HTTPConnection(HOST, PORT, timeout=600))
                   for _ in range(3)]
    admin = _authorize(http.client.HTTPConnection(HOST, PORT, timeout=600))
    bulk = "".join('{"index":{"_index":"drv_sw","_id":"b%d"}}\n{"tag":"s"}\n' % i
                   for i in range(3))

    def targets(conn):
        seen = set()
        for method, path, body in [
            ("PUT", "/drv_sw/_doc/s", {"tag": "s"}),
            ("POST", "/drv_sw/_update/s", {"doc": {"tag": "t"}}),
            ("GET", "/drv_sw/_doc/s", None),
            ("DELETE", "/drv_sw/_doc/s", None),
        ]:
            status, answer = _request(conn, method, path, body)
            assert status in (200, 201), answer
            seen.add(answer["_index"])
        conn.request("POST", "/_bulk", body=bulk,
                     headers={"Content-Type": "application/x-ndjson"})
        answer = json.loads(conn.getresponse().read())
        assert not answer["errors"], answer
        seen |= {item["index"]["_index"] for item in answer["items"]}
        for query in ({"match": {"title": "fox"}}, {"term": {"tag": "s"}}):
            status, answer = _request(conn, "POST", "/drv_sw/_search",
                                      {"query": query})
            assert status == 200, answer
            seen |= {hit["_index"] for hit in answer["hits"]["hits"]}
        return seen

    try:
        assert _request(admin, "PUT", f"/{a}/_alias/drv_sw")[0] == 200
        for old, new in ((a, b), (b, a)) * 2:
            for conn in connections * 2:
                assert targets(conn) == {old}
            assert _aliases(
                admin, {"remove": {"index": old, "alias": "drv_sw"}},
                {"add": {"index": new, "alias": "drv_sw"}})[0] == 200
            for conn in connections:
                assert targets(conn) == {new}
        assert _request(admin, "DELETE", f"/{a}/_alias/drv_sw")[0] == 200

        # An index that an alias of the same name replaces, and back.
        assert _request(admin, "PUT", "/drv_sw", {"mappings": {"properties": {
            "title": {"type": "text"}, "tag": {"type": "keyword"}}}})[0] == 200
        for conn in connections * 2:
            assert targets(conn) == {"drv_sw"}
        assert _aliases(admin, {"remove_index": {"index": "drv_sw"}},
                        {"add": {"index": b, "alias": "drv_sw"}})[0] == 200
        for conn in connections:
            assert targets(conn) == {b}
        assert _request(admin, "DELETE", f"/{b}/_alias/drv_sw")[0] == 200
        for conn in connections:
            assert _request(conn, "PUT", "/drv_sw/_doc/1", {})[0] == 404
            assert _request(conn, "GET", "/drv_sw/_doc/1")[0] == 404
    finally:
        for conn in [admin, *connections]:
            conn.close()


def test_switching_an_alias_fails_no_request(conn, pair):
    """Readers and writers run while an alias moves between rebuilt indices and
    the old index goes away with the switch."""
    import http.client
    import threading

    names = ("drv_es_gen_a", "drv_es_gen_b")
    stop = threading.Event()
    failures = []

    def build(name):
        assert _request(conn, "PUT", f"/{name}", {"mappings": {"properties": {
            "title": {"type": "text"}}}})[0] == 200
        assert _request(conn, "PUT", f"/{name}/_doc/1", {"title": "fox"})[0] == 201

    def work(method, path, body):
        own = _authorize(http.client.HTTPConnection(HOST, PORT, timeout=600))
        try:
            while not stop.is_set():
                status, answer = _request(own, method, path, body)
                if status not in (200, 201):
                    failures.append((method, path, status, answer))
        finally:
            own.close()

    for name in names:
        _request(conn, "DELETE", f"/{name}")
    build(names[0])
    assert _request(conn, "PUT", f"/{names[0]}/_alias/drv_gen")[0] == 200
    threads = [threading.Thread(target=work, args=args) for args in [
        ("GET", "/drv_gen/_doc/1", None),
        ("POST", "/drv_gen/_search", {"query": {"match": {"title": "fox"}}}),
        ("POST", "/drv_gen/_count", {"query": {"match": {"title": "fox"}}}),
        ("PUT", "/drv_gen/_doc/2", {"title": "dog"}),
    ]]
    try:
        for thread in threads:
            thread.start()
        for turn in range(12):
            old, new = names[turn % 2], names[1 - turn % 2]
            build(new)
            status, body = _aliases(
                conn, {"add": {"index": new, "alias": "drv_gen"}},
                {"remove_index": {"index": old}})
            assert status == 200, body
    finally:
        stop.set()
        for thread in threads:
            thread.join()
        for name in names:
            _request(conn, "DELETE", f"/{name}")
    assert not failures, failures[:3]


def test_alias_privileges(conn, pair):
    import http.client

    a, b = pair
    role = "drv_es_alias_role"
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        pg.execute(f"DROP ROLE IF EXISTS {role}")
        pg.execute(f"CREATE ROLE {role} LOGIN PASSWORD 'drv_es_pw'")
        pg.execute(f"GRANT USAGE ON SCHEMA es TO {role}")
        pg.execute(f'GRANT SELECT ON es."{a}" TO {role}')
    assert _aliases(conn, {"add": {"indices": [a, b], "alias": "drv_al"}},
                    {"add": {"index": a, "alias": "drv_a"}},
                    {"add": {"index": b, "alias": "drv_b"}})[0] == 200
    other = http.client.HTTPConnection(HOST, PORT, timeout=600)
    credentials = base64.b64encode(f"{role}:drv_es_pw".encode()).decode()

    def request(method, path, body=None):
        other.request(method, path, body=json.dumps(body) if body else None,
                      headers={"Authorization": f"Basic {credentials}",
                               "Content-Type": "application/json"})
        response = other.getresponse()
        return response.status, json.loads(response.read())

    try:
        for method, path, body in [
            ("GET", "/drv_b/_doc/1", None), ("POST", "/drv_b/_search", None),
            ("POST", "/drv_al/_search", None), ("GET", "/drv_b/_count", None),
            ("PUT", "/drv_b/_doc/1", {"tag": "x"}),
            ("DELETE", "/drv_b/_doc/1", None),
            ("PUT", "/drv_a/_doc/1", {"tag": "x"}),
            ("DELETE", "/drv_a/_doc/1", None),
            ("PUT", f"/{a}/_alias/drv_mine", None),
            ("DELETE", f"/{a}/_alias/drv_al", None),
        ]:
            status, answer = request(method, path, body)
            assert status == 403, (method, path, answer)
        # The rights on the index are enough, none on the alias are needed.
        for method, path in [("GET", "/drv_a/_doc/1"), ("GET", "/drv_a/_search"),
                             ("GET", "/drv_a/_count"), ("GET", "/drv_a")]:
            status, answer = request(method, path)
            assert status == 200, (method, path, answer)
        status, body = request("POST", "/drv_es_pair_*/_search")
        assert status == 200 and {i for i, _ in _hits(body)} == {a}, body
        status, body = request("GET", "/_alias/drv_*")
        assert (status, body) == (200, {a: {"aliases": {"drv_a": {}, "drv_al": {}}}})
        # Rights on the alias's view give none on the tables behind it.
        with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
            pg.execute(f"GRANT SELECT ON es.drv_b TO {role}")
        with psycopg.connect(**{**conn_kwargs(), "user": role,
                                "password": "drv_es_pw"},
                             autocommit=True) as pg:
            with pytest.raises((psycopg.errors.InsufficientPrivilege,
                                psycopg.errors.UndefinedTable)):
                pg.execute("SELECT * FROM es.drv_b")
    finally:
        other.close()
        with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
            pg.execute(f"DROP OWNED BY {role}")
            pg.execute(f"DROP ROLE {role}")


def test_several_indices_expressions(conn, pair):
    a, b = pair
    assert _request(conn, "PUT", f"/{b}/_alias/drv_al")[0] == 200
    for path, found in [
        (f"/{a},{b}", [a, b]), (f"/{b},{a},{a}", [a, b]), (f"/{a},drv_al", [a, b]),
        ("/drv_es_pair_*", [a, b]), (f"/drv_es_pair_*,-{a}", [b]),
        ("/drv_es_pair_*,-drv_al*", [a]), ("/drv_a*", [b]), ("/drv_zz*", []),
        (f"/{a},drv_nope?ignore_unavailable=true", [a]),
        ("/drv_nope?ignore_unavailable=true", []),
        (f"/{a},{b}?expand_wildcards=none", [a, b]),
    ]:
        path, _, options = path.partition("?")
        status, body = _request(conn, "GET", f"{path}/_search?size=100&{options}")
        assert status == 200, (path, body)
        assert sorted({i for i, _ in _hits(body)}) == found, (path, body)
        assert body["hits"]["total"]["value"] == 3 * len(found), (path, body)
        assert body["_shards"]["total"] == len(found), (path, body)
        status, body = _request(conn, "GET", f"{path}/_count?{options}")
        assert (status, body["count"]) == (200, 3 * len(found)), (path, body)
    for path, status, kind in [
        (f"/{a},drv_nope", 404, "index_not_found_exception"),
        ("/drv_zz*?allow_no_indices=false", 404, "index_not_found_exception"),
        ("/drv_es*?expand_wildcards=none", 404, "index_not_found_exception"),
        (f"/{a}?expand_wildcards=bad", 400, "illegal_argument_exception"),
        (f"/{a}?ignore_unavailable=bad", 400, "illegal_argument_exception"),
        (f"/,{a}", 400, "invalid_index_name_exception"),
        (f"/{a},_all", 400, "invalid_index_name_exception"),
    ]:
        path, _, options = path.partition("?")
        for endpoint in ("_search", "_count"):
            got, body = _request(conn, "GET", f"{path}/{endpoint}?{options}")
            assert (got, body["error"]["type"]) == (status, kind), (path, body)
    for path in ("", "/_all", "/*"):
        body = _request(conn, "GET", f"{path}/_search?size=1000")[1]
        assert {a, b} <= {i for i, _ in _hits(body)}, (path, body)
        assert _request(conn, "GET", f"{path}/_count")[1]["count"] >= 6


def test_search_over_several_indices(conn, pair):
    a, b = pair

    def search(**body):
        status, answer = _request(conn, "POST", f"/{a},{b}/_search", body)
        assert status == 200, answer
        return answer

    fox = {"match": {"title": "fox"}}
    # Each index scores with its own statistics.
    body = search(query=fox)
    alone = {(name, i): score for name in pair for i, score in [
        (hit["_id"], hit["_score"]) for hit in _request(
            conn, "POST", f"/{name}/_search", {"query": fox})[1]["hits"]["hits"]]}
    ranked = [((hit["_index"], hit["_id"]), hit["_score"])
              for hit in body["hits"]["hits"]]
    assert dict(ranked) == alone
    assert [score for _, score in ranked] == sorted(alone.values(), reverse=True)
    assert body["hits"]["max_score"] == ranked[0][1]
    pages = [_hits(search(query=fox, size=1, **{"from": i})) for i in range(4)]
    assert pages == [[hit] for hit, _ in ranked] + [[]]
    for page in (1, 3):
        assert search(query=fox, size=1, **{"from": page})["hits"][
            "max_score"] == ranked[0][1]
    body = search(query=fox, size=1)
    assert body["hits"]["total"]["value"] == 3

    body = search(sort=[{"views": "desc"}, {"tag": "asc"}], size=4)
    assert _hits(body) == [(a, "3"), (b, "4"), (a, "2"), (b, "1")]
    assert [hit["sort"] for hit in body["hits"]["hits"]] == [
        [500, "a"], [50, "a"], [50, "b"], [7, "c"]]
    assert body["hits"]["hits"][3]["_source"]["title"] == "the quick fox jumps"
    body = search(sort=[{"n": "asc"}, {"views": "asc"}], query=fox)
    assert [hit["sort"][0] for hit in body["hits"]["hits"]] == [1.0, 1.5, None]

    body = search(size=0, aggs={
        "tags": {"terms": {"field": "tag"}}, "top": {"max": {"field": "views"}},
        "n": {"terms": {"field": "n"}}, "avg": {"avg": {"field": "views"}},
        "count": {"value_count": {"field": "n"}},
        "none": {"terms": {"field": "unmapped"}},
        "kinds": {"cardinality": {"field": "views"}}})["aggregations"]
    buckets = lambda name: [(x["key"], x["doc_count"]) for x in body[name]["buckets"]]
    assert buckets("tags") == [("a", 3), ("b", 2), ("c", 1)]
    assert buckets("n") == [(2.0, 2), (1.0, 1), (1.5, 1)]
    assert buckets("none") == []
    assert [body[k]["value"] for k in ("top", "count", "kinds")] == [500, 4, 5]
    assert body["avg"]["value"] == pytest.approx(613 / 6)


def test_search_over_different_mappings(conn, pair):
    a, b = pair
    other = "drv_es_pair_c"
    _request(conn, "DELETE", f"/{other}")
    assert _request(conn, "PUT", f"/{other}", {"mappings": {"properties": {
        "title": {"type": "keyword"}, "tag": {"type": "long"},
        "only": {"type": "keyword"}}}})[0] == 200
    try:
        assert _request(conn, "PUT", f"/{other}/_doc/9",
                        {"title": "fox", "tag": 1, "only": "x"})[0] == 201
        search = lambda **body: _request(
            conn, "POST", f"/{a},{b},{other}/_search", body)
        status, body = search(query={"term": {"only": "x"}})
        assert (status, _hits(body)) == (200, [(other, "9")]), body
        status, body = search(query={"bool": {
            "must": [{"match": {"title": "fox"}}],
            "filter": [{"range": {"views": {"gte": 1}}}]}})
        assert (status, body["hits"]["total"]["value"]) == (200, 3), body
        status, body = search(size=0, aggs={"o": {"terms": {"field": "only"}},
                                            "v": {"value_count": {"field": "tag"}}})
        assert status == 200, body
        assert body["aggregations"]["v"]["value"] == 7
        assert body["aggregations"]["o"]["buckets"] == [{"key": "x", "doc_count": 1}]
        status, body = search(size=0, query={"match": {"title": "fox"}},
                              aggs={"s": {"sum": {"field": "unmapped"}}})
        assert (status, body["hits"]["total"]["value"]) == (200, 4), body
        assert body["aggregations"]["s"]["value"] == 0.0
        for refused in (
            {"query": {"match": {"title": "fox"}}},
            {"sort": [{"views": "asc"}]}, {"sort": [{"tag": "asc"}]},
            {"aggs": {"t": {"terms": {"field": "tag"}}}},
            {"aggs": {"t": {"max": {"field": "tag"}}}},
        ):
            assert search(**refused)[0] == 400, refused
        assert _request(conn, "GET", f"/{a},{b}/_search?scroll=1m")[0] == 400
    finally:
        _request(conn, "DELETE", f"/{other}")
