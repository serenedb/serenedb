"""ES-compatible REST API tests (index lifecycle).

Exercises the es_*() table functions through the thin HTTP handlers:
create/exists/mapping/_cat/delete plus every error envelope. Skipped
wholesale when no Elasticsearch endpoint is configured (SDB_DRV_ES_PORT).
"""

from __future__ import annotations

import base64
import contextlib
import http.client
import datetime
import json
import math
import os
import re
import socket
import struct
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from itertools import product
from pathlib import Path
from threading import Barrier
from urllib.parse import quote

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
    c = _connect()
    yield c
    c.close()


@pytest.fixture()
def index(conn):
    """A fresh index for one test; dropped afterwards."""
    _request(conn, "DELETE", f"/{INDEX}")
    status, body = _request(conn, "PUT", f"/{INDEX}", MAPPINGS)
    assert status == 200, body
    yield INDEX
    _request(conn, "DELETE", f"/{INDEX}")


def _connect():
    return _authorize(http.client.HTTPConnection(HOST, PORT, timeout=600))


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


def test_removed_settings_forget_no_field(conn, fresh_indices):
    name = fresh_indices("settings_fields")
    assert _request(conn, "PUT", f"/{name}", {
        "settings": {"max_result_window": 100}, "mappings": {"properties": {
            "n": {"type": "long"}, "m": {"type": "long"}, "x": {"type": "alias", "path": "n"}, "a": DISABLED}}})[0] == 200
    assert _request(conn, "PUT", f"/{name}/_settings", {"index.max_result_window": None})[0] == 200
    for field in "bcde":
        assert _request(conn, "PUT", f"/{name}/_doc/{field}", {field: {"v": 1}})[0] == 201
    assert _request(conn, "PUT", f"/{name}/_mapping", {"properties": {
        "f": DISABLED, "x": {"type": "alias", "path": "m"}, "y": {"type": "alias", "path": "n"}}})[0] == 200
    assert _request(conn, "GET", f"/{name}/_mapping")[1][name]["mappings"]["properties"] == {
        "n": {"type": "long"}, "m": {"type": "long"}, "x": {"type": "alias", "path": "m"},
        "y": {"type": "alias", "path": "n"}, **dict.fromkeys("abcdef", DISABLED)}
    assert _request(conn, "PUT", f"/{name}/_doc/1", {"a": 5})[0] == 201
    assert _request(conn, "GET", f"/{name}/_mapping")[1][name]["mappings"]["properties"]["a"] == DISABLED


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
    ({"type": "text", "fields": {"n": {"type": "long"}}}, "type [long] on field [t.n]"),
    ({"type": "text", "fields": {"n": {}}}, "No type specified for field [t.n]"),
    ({"type": "text", "fields": {"n": "keyword"}}, "Failed to parse mapping"),
    ({"type": "text", "fields": {"n.m": {"type": "keyword"}}}, "cannot contain '.'"),
    ({"type": "text", "fields": {"en": {"type": "text", "analyzer": "english"}}}, "[analyzer] on field [t.en]"),
    ({"type": "text", "fields": {"n": {"type": "keyword", "normalizer": "nope"}}}, "normalizer [nope] not found for field"),
    ({"type": "text", "fields": {"n": {"type": "keyword", "null_value": "x"}}}, "[null_value] on field [t.n]"),
    ({"type": "text", "fields": {"n": {"type": "keyword", "fields": {}}}}, "Encountered a multi-field [n] which itself contains a multi-field"),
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


def test_two_writers_add_one_field(conn, client, fresh_indices):
    """The field that a transaction adds has its type for the writes that wait for it."""
    name = fresh_indices("two_types")
    client.indices.create(index=name)
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg, ThreadPoolExecutor(2) as pool:
        def write(key, document):
            other = _connect()
            answer = _request(other, "PUT", f"/{name}/_doc/{key}", document)
            other.close()
            return answer

        pg.execute("BEGIN")
        pg.execute(f"""SELECT * FROM sdb_es_apply_bulk('{name}', '{{"index":{{"_id":"1"}}}}\n{{"f":1}}\n')""")
        text = pool.submit(write, "2", {"f": "word", "g": 1})
        number = pool.submit(write, "3", {"f": "7", "h": 1})
        pg.execute("COMMIT")
        status, body = text.result(timeout=60)
        assert (status, body["error"]["type"]) == (400, "document_parsing_exception"), body
        assert number.result(timeout=60)[0] == 201
    assert _types(client, name) == {"f": "long", "h": "long"}
    assert _rows(name, "_id, f") == [("1", 1), ("3", 7)]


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
                "dynamic": "false", "properties": {"n": {"type": "long", "index": False}}}
        finally:
            pg.execute("DROP TABLE es.drv_es_sql")


def test_sql_arrays_are_no_vectors(conn):
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        pg.execute("CREATE SCHEMA IF NOT EXISTS es")
        pg.execute("DROP TABLE IF EXISTS es.drv_es_arrays")
        pg.execute("CREATE TABLE es.drv_es_arrays (_id TEXT PRIMARY KEY, f REAL[2], i INT[2], n BIGINT, _source TEXT)")
        try:
            pg.execute("""INSERT INTO es.drv_es_arrays VALUES ('1', [1, 2], [3, 4], 5, '{"f": [1, 2], "i": [3, 4], "n": 5}')""")
            for path in ("_doc/1", "_doc/1?_source=*"):
                assert _request(conn, "GET", f"/drv_es_arrays/{path}")[1]["_source"] == {"f": [1, 2], "i": [3, 4], "n": 5}
            assert _request(conn, "PUT", "/drv_es_arrays/_doc/2", {"i": [1, 2]})[0] == 400
            status, answer = _search(conn, "drv_es_arrays", {"knn": {"field": "f", "query_vector": [1, 2]}})
            assert (status, _hits(answer)) == (200, [])
        finally:
            pg.execute("DROP TABLE es.drv_es_arrays")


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


def test_bulk_takes_a_number_as_id(conn, index):
    payload = (
        '{"index":{"_id":7}}\n{"title":"seven"}\n'
        '{"create":{"_id": 12345678901234567890123 }}\n{"title":"many"}\n'
        '{"index":{"_id":"8"}}\n{"title":"eight"}\n'
        '{"index":{"_id":-7.50}}\n{"title":"fraction"}\n'
        '{"index":{"_id":1e400}}\n{"title":"huge"}\n'
    )
    status, body = _bulk(conn, index, payload)
    assert status == 200, body
    ids = ["7", "12345678901234567890123", "8", "-7.50", "1e400"]
    assert [next(iter(item.values()))["_id"] for item in body["items"]] == ids
    for key, title in zip(ids, ["seven", "many", "eight", "fraction", "huge"]):
        status, body = _request(conn, "GET", f"/{index}/_doc/{key}")
        assert status == 200
        assert body["_source"] == {"title": title}
    status, body = _bulk(conn, index, '{"delete":{"_id":12345678901234567890123}}\n'
                                      '{"update":{"_id":7}}\n{"doc":{"title":"new"}}\n')
    assert [next(iter(item.values()))["status"] for item in body["items"]] == [200, 200]


BROKEN_VALUES = ["undefined", "NaN", "nulll", "01", "[tru]", "[1,]", "[1 2]", '{"a": [1,,2]}',
                 '{"a" 1}', "[Infinity]", r'{"a": "\x"}',
                 "12345678901234567890123x", "[-12345678901234567890123.]"]


def test_a_document_is_json_in_its_unmapped_fields_too(conn, index):
    for value in BROKEN_VALUES:
        for document in (f'{{"junk": {value}, "year": 1}}', f'{{"new": 5, "junk": {value}}}'):
            conn.request("PUT", f"/{index}/_doc/x", body=document,
                         headers={"Content-Type": "application/json"})
            response = conn.getresponse()
            body = json.loads(response.read())
            assert response.status == 400, document
            assert body["error"]["type"] == "document_parsing_exception", document
            status, body = _bulk(conn, index, '{"index":{"_id":"x"}}\n' + document + "\n")
            assert status == 200, document
            assert body["items"][0]["index"]["status"] == 400, document
    status, body = _request(conn, "GET", f"/{index}/_count")
    assert body["count"] == 0
    mapping = _request(conn, "GET", f"/{index}/_mapping")[1][index]["mappings"]
    assert not {"new", "junk"} & mapping["properties"].keys()


@pytest.mark.parametrize("mapping", [
    {"dynamic": False, "properties": {"n": {"type": "long"}}},
    {"properties": {"n": {"type": "long"}, "junk": {"type": "object", "enabled": False}}},
], ids=["dynamic-false", "enabled-false"])
def test_a_document_is_json_in_the_fields_it_only_keeps(conn, fresh_indices, mapping):
    name = fresh_indices("broken")
    assert _request(conn, "PUT", f"/{name}", {"mappings": mapping})[0] == 200
    assert _request(conn, "PUT", f"/{name}/_doc/kept", {"n": 1})[0] == 201
    for value in BROKEN_VALUES:
        document = f'{{"n": 2, "junk": {value}}}'
        for method, path, body in (
                ("PUT", "_doc/x", document),
                ("POST", "_update/kept", f'{{"doc": {document}}}'),
                ("POST", "_update/x", f'{{"doc": {document}, "doc_as_upsert": true}}')):
            conn.request(method, f"/{name}/{path}", body=body,
                         headers={"Content-Type": "application/json"})
            response = conn.getresponse()
            response.read()
            assert response.status == 400, (path, body)
        status, body = _bulk(conn, name, f'{{"index":{{"_id":"x"}}}}\n{document}\n'
                                         f'{{"update":{{"_id":"kept"}}}}\n{{"doc":{document}}}\n')
        assert status == 200, document
        assert [next(iter(item.values()))["status"] for item in body["items"]] == [400, 400]
    assert _request(conn, "GET", f"/{name}/_doc/x")[0] == 404
    assert _request(conn, "GET", f"/{name}/_doc/kept")[1]["_source"] == {"n": 1}


def test_bulk_errors(conn, index):
    cases = [
        ('{"delete":{}}\n', "action_request_validation_exception"),
        ('{}\n{"f":1}\n', "illegal_argument_exception"),
        ('{"index":{"_index":2}}\n{"f":1}\n', "illegal_argument_exception"),
        ('{"index":{"_id":[]}}\n{}\n', "illegal_argument_exception"),
        ('{"index":{"_id":nope}}\n{}\n', "illegal_argument_exception"),
        ('{"index":{"_id":[7]}}\n{"f":1}\n', "illegal_argument_exception"),
        ('{"index":{"_id":7x}}\n{"f":1}\n', "illegal_argument_exception"),
        ('{"index":{"_id":12345678901234567890123x}}\n{}\n', "illegal_argument_exception"),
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


FOX = {"match": {"title": "fox"}}
DOG = {"match": {"title": "dog"}}
VERNE = {"term": {"author": "verne"}}
SINCE_1950 = {"range": {"year": {"gte": 1950}}}
UNMAPPED = {"term": {"missing_field": "x"}}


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


@pytest.mark.parametrize("groups, expected", [
    ({"should": [FOX, DOG], "minimum_should_match": 0}, ["1", "2"]),
    ({"should": [FOX, DOG], "minimum_should_match": 1}, ["1", "2"]),
    ({"should": VERNE, "minimum_should_match": 0}, ["3"]),
    ({"should": DOG, "filter": [], "minimum_should_match": 0}, ["2"]),
    ({"should": FOX, "must_not": VERNE, "minimum_should_match": 0}, ["1"]),
    ({"should": FOX, "must": SINCE_1950, "minimum_should_match": 0},
     ["2", "3"]),
    ({"should": FOX, "filter": SINCE_1950}, ["2", "3"]),
    ({"should": DOG, "filter": SINCE_1950, "minimum_should_match": 1}, ["2"]),
    ({"should": [], "minimum_should_match": 0}, ["1", "2", "3"]),
    ({"should": [FOX, VERNE], "minimum_should_match": 0}, ["1", "3"]),
    ({"should": [FOX, DOG], "minimum_should_match": 2}, []),
    ({"should": [FOX, DOG, SINCE_1950], "minimum_should_match": "75%"}, ["2"]),
    ({"should": [FOX, DOG, SINCE_1950], "minimum_should_match": None},
     ["1", "2", "3"]),
    ({"must": SINCE_1950, "minimum_should_match": 1}, []),
    ({"must_not": {"bool": {"should": [FOX, DOG, SINCE_1950],
                            "minimum_should_match": 2}}}, ["1", "3"]),
    ({"should": [FOX, UNMAPPED]}, ["1"]),
    ({"should": [UNMAPPED, VERNE]}, ["3"]),
    ({"should": UNMAPPED}, []),
])
def test_search_bool_minimum_should_match(conn, corpus, groups, expected):
    query = {"query": {"bool": groups}}
    status, body = _search(conn, corpus, query)
    assert status == 200, body
    assert sorted(h["_id"] for h in body["hits"]["hits"]) == expected
    status, body = _request(conn, "POST", f"/{corpus}/_count", query)
    assert status == 200, body
    assert body["count"] == len(expected)


SPARSE_DOCS = (
    '{"index":{"_id":"1"}}\n'
    '{"title":"quick fox","author":"12","year":7,"rating":7.5,'
    '"in_print":true,"published":"2024-01-01"}\n'
    '{"index":{"_id":"2"}}\n'
    '{"title":"lazy dog","author":"verne","year":8,"rating":8,'
    '"in_print":"","published":"2024-01-01T10:00:00.123456Z"}\n'
    '{"index":{"_id":"3"}}\n'
    '{"author":"","published":"2024-02-01T01:00:00+05:00"}\n'
    '{"index":{"_id":"4"}}\n'
    '{"title":null,"year":null,"published":"2024-02"}\n'
    '{"index":{"_id":"5"}}\n'
    '{}\n'
)


@pytest.fixture()
def sparse(conn, index):
    status, body = _bulk(conn, index, SPARSE_DOCS, refresh=True)
    assert status == 200 and not body["errors"], body
    return index


def _assert_finds(conn, index, query, expected):
    status, body = _search(conn, index, {"query": query})
    assert status == 200, body
    assert sorted(h["_id"] for h in body["hits"]["hits"]) == expected
    status, body = _request(conn, "POST", f"/{index}/_count", {"query": query})
    assert status == 200, body
    assert body["count"] == len(expected)


@pytest.mark.parametrize("clause, expected", [
    ({"match": {"title": "fox"}}, ["2", "3", "4", "5"]),
    ({"match": {"title": {"query": "quick fox", "operator": "and"}}},
     ["2", "3", "4", "5"]),
    ({"match_phrase": {"title": "quick fox"}}, ["2", "3", "4", "5"]),
    ({"term": {"title": "fox"}}, ["2", "3", "4", "5"]),
    ({"match": {"author": "verne"}}, ["1", "3", "4", "5"]),
    ({"term": {"author": ""}}, ["1", "2", "4", "5"]),
    ({"term": {"year": 7}}, ["2", "3", "4", "5"]),
    ({"range": {"year": {"gte": 8}}}, ["1", "3", "4", "5"]),
    ({"range": {"rating": {"gt": 1, "lt": 8}}}, ["2", "3", "4", "5"]),
    ({"term": {"in_print": True}}, ["2", "3", "4", "5"]),
    ({"range": {"published": {"lte": "2024-01-01"}}}, ["3", "4", "5"]),
    ({"term": {"nosuch": 1}}, ["1", "2", "3", "4", "5"]),
    ([{"match": {"title": "fox"}}, {"term": {"year": 8}}], ["3", "4", "5"]),
    ({"bool": {"must": [{"term": {"year": 7}}, {"term": {"author": "12"}}]}},
     ["2", "3", "4", "5"]),
    ({"bool": {"should": [{"match": {"title": "fox"}},
                          {"match_phrase": {"title": "lazy dog"}}]}},
     ["3", "4", "5"]),
    ({"bool": {"must": [{"match": {"title": "fox"}},
                        {"match": {"title": "dog"}}]}},
     ["1", "2", "3", "4", "5"]),
    ({"bool": {"must_not": {"term": {"year": 7}}}}, ["1"]),
    ({"bool": {"must_not": {"match": {"title": "dog"}}}}, ["2"]),
])
def test_must_not_keeps_documents_without_the_field(conn, sparse, clause,
                                                    expected):
    _assert_finds(conn, sparse, {"bool": {"must_not": clause}}, expected)


@pytest.mark.parametrize("clause, expected", [
    ({"term": {"year": "7"}}, ["1"]),
    ({"term": {"year": "7.0"}}, ["1"]),
    ({"term": {"year": "+7"}}, ["1"]),
    ({"term": {"year": "007"}}, ["1"]),
    ({"term": {"year": "0.7e1"}}, ["1"]),
    ({"term": {"year": "7.5"}}, []),
    ({"term": {"year": {"value": "7.5"}}}, []),
    ({"match": {"year": "7.5"}}, []),
    ({"match_phrase": {"year": "6.5"}}, []),
    ({"match": {"year": 7}}, ["1"]),
    ({"match": {"author": 12}}, ["1"]),
    ({"match": {"in_print": False}}, ["2"]),
    ({"range": {"year": {"gt": "7.5"}}}, ["2"]),
    ({"range": {"year": {"gte": "6.5", "lt": "7.5"}}}, ["1"]),
    ({"range": {"year": {"lte": "7.5"}}}, ["1"]),
    ({"range": {"year": {"gt": "-0.5"}}}, ["1", "2"]),
    ({"term": {"rating": "7.5"}}, ["1"]),
    ({"range": {"rating": {"gt": "7.5"}}}, ["2"]),
    ({"range": {"rating": {"gte": "7.25", "lte": "8.0"}}}, ["1", "2"]),
])
def test_quoted_numbers_are_numbers(conn, sparse, clause, expected):
    _assert_finds(conn, sparse, clause, expected)


@pytest.mark.parametrize("clause, expected", [
    ({"term": {"published": "2024"}}, ["1", "2"]),
    ({"term": {"published": "2024-01"}}, ["1", "2"]),
    ({"term": {"published": "2024-01-01"}}, ["1", "2"]),
    ({"term": {"published": "2024-01-01T"}}, ["1", "2"]),
    ({"term": {"published": "2024-01-01T10"}}, ["2"]),
    ({"term": {"published": "2024-01-01T10:00"}}, ["2"]),
    ({"term": {"published": "2024-01-01T10:00:00"}}, ["2"]),
    ({"term": {"published": "2024-01-01T10:00:00.123Z"}}, ["2"]),
    ({"term": {"published": "2024-01-01T10:00:00.124Z"}}, []),
    ({"term": {"published": "2024-01-01T12:00+02:00"}}, ["2"]),
    ({"term": {"published": "2024-02-01T01:00:00+05:00"}}, ["3"]),
    ({"match": {"published": "2024-02"}}, ["4"]),
    ({"match": {"published": {"query": "2024-02"}}}, ["4"]),
    ({"term": {"published": 1706731200000}}, ["3"]),
    ({"term": {"published": "1706731200000"}}, ["3"]),
    ({"term": {"published": 2024}}, []),
    ({"range": {"published": {"gte": "2024-01-01"}}}, ["1", "2", "3", "4"]),
    ({"range": {"published": {"gt": "2024-01-01"}}}, ["3", "4"]),
    ({"range": {"published": {"lte": "2024-01-01"}}}, ["1", "2"]),
    ({"range": {"published": {"lt": "2024-01-01"}}}, []),
    ({"range": {"published": {"gt": "2024-01"}}}, ["3", "4"]),
    ({"range": {"published": {"lte": "2024-01"}}}, ["1", "2"]),
    ({"range": {"published": {"gt": "2023", "lte": "2024"}}}, ["1", "2"]),
    ({"range": {"published": {"gte": "2024-02-01T02:00:00+02:00"}}}, ["4"]),
    ({"range": {"published": {"gt": "2024-01-01T10:00:00.123Z"}}}, ["3", "4"]),
    ({"range": {"published": {"gte": 1704103200123, "lt": 1706731200000}}},
     ["2"]),
])
def test_dates_cover_what_they_leave_open(conn, sparse, clause, expected):
    _assert_finds(conn, sparse, clause, expected)


@pytest.mark.parametrize("value, stored", [
    ("2024", 1704067200000),
    (2024, 1704067200000),
    ("2024-03", 1709251200000),
    ("2024-03-05T10", 1709632800000),
    ("2024-03-05T10+02:00", 1709625600000),
    ("2024-03-05T10:30", 1709634600000),
    ("1704067200123", 1704067200123),
    ("-86400000", -86400000),
    (-86400000, -86400000),
])
def test_date_documents(conn, index, value, stored):
    status, body = _request(conn, "PUT", f"/{index}/_doc/1?refresh=true",
                            {"published": value})
    assert status == 201, body
    status, body = _search(conn, index, {"sort": "published"})
    assert [h["sort"] for h in body["hits"]["hits"]] == [[stored]]
    if isinstance(value, str):
        _assert_finds(conn, index, {"term": {"published": value}}, ["1"])


@pytest.mark.parametrize("field, value", [
    ("published", "2024-1x"), ("published", "2024-01-01T1"),
    ("published", "20240101T10"),
    ("published", "now/x"), ("published", ""),
    ("year", "seven"), ("year", ""), ("in_print", "maybe"),
])
def test_unreadable_query_values_are_refused(conn, sparse, field, value):
    for query in ({"term": {field: value}}, {"range": {field: {"lte": value}}},
                  {"bool": {"must_not": {"match": {field: value}}}}):
        for endpoint in ("_search", "_count"):
            status, body = _request(conn, "POST", f"/{sparse}/{endpoint}",
                                    {"query": query})
            assert status == 400, body
            assert body["status"] == 400


@pytest.mark.parametrize("method, path", [
    ("PUT", f"/{INDEX}/_doc/1"), ("POST", f"/{INDEX}/_doc"),
    ("PUT", "/drv_es_invalid_utf8"), ("POST", f"/{INDEX}/_bulk"),
    ("POST", f"/{INDEX}/_search"), ("POST", f"/{INDEX}/_mget"),
])
def test_invalid_utf8_in_a_body_is_refused(conn, index, method, path):
    conn.request(method, path, body=b'{"title":"\xff"}',
                 headers={"Content-Type": "application/json"})
    response = conn.getresponse()
    body = json.loads(response.read())
    assert response.status == 400, body
    assert body["status"] == 400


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
    ('{"range":{"year":{"gt":-2147483648}}}', ["1", "2", "3"]),
    ('{"range":{"year":{"lt":2147483647}}}', ["1", "2", "3"]),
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
        ({"query": {"nested": {"path": "x"}}}, "illegal_argument_exception"),
        ({"size": 20000}, "illegal_argument_exception"),
        ({"suggest": {}}, "illegal_argument_exception"),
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
    integer fields, and an empty string is null for numbers."""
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
        assert hit["_explanation"]["value"] == hit["_score"] == pytest.approx(0.4700037)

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
    assert body["explanation"]["value"] == pytest.approx(0.4700037)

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
         "query_shard_exception"),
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
    assert f',0.1,1,{keyword},1577836800123]' in raw
    assert ('"sort":[2147483647,9223372036854775807,"Infinity","Infinity",'
            '9223372036854775807,null,9223372036854775807]') in raw
    hits = json.loads(raw)["hits"]["hits"]
    assert [h["_id"] for h in hits] == ["1", "2"]
    assert hits[0]["sort"][2] == 0.1


def test_metric_values_render_per_type(conn, typed):
    status, raw = _raw_search(conn, typed, {"size": 0, "aggs": {
        "min_f": {"min": {"field": "f"}},
        "max_d": {"max": {"field": "d"}},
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
    assert '"max_d":{"value":0.1}' in raw
    assert '"max_b":{"value":1.0,"value_as_string":"true"}' in raw
    assert '"value_as_string":"2020-01-01T00:00:00.123Z"' in raw
    assert '"count_k":{"value":1}' in raw
    assert '"buckets":[{"key":1,"key_as_string":"true","doc_count":1}]' in raw
    assert '"buckets":[{"key":1577836800123,"key_as_string":"2020-01-01T00:00:00.123Z","doc_count":1}]' in raw
    aggs = json.loads(raw)["aggregations"]
    for name, value in (("min_t", 1577836800123.0), ("max_l", 9007199254740992.0)):
        assert aggs[name]["value"] == value and isinstance(aggs[name]["value"], float)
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
    assert status == 200
    assert body["docs"][0]["error"]["type"] == "index_not_found_exception"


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


def test_write_beside_an_open_drop_of_the_index(conn, index):
    with psycopg.connect(**conn_kwargs()) as pg:
        pg.execute("CALL es_drop_index(%s)", (index,))
        status, body = _request(conn, "PUT", f"/{index}/_doc/1", {"title": "kept"})
        assert status == 201, body
        pg.rollback()
    status, body = _request(conn, "GET", f"/{index}/_doc/1")
    assert status == 200 and body["_source"] == {"title": "kept"}, body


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


def _index_hits(body):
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
    a, b = pair
    connections = [_connect()
                   for _ in range(3)]
    admin = _connect()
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
            assert _request(conn, "GET", "/drv_sw/_doc/1")[0] == 404
        # The name is free: a write creates an index.
        for conn in connections:
            status, answer = _request(conn, "PUT", "/drv_sw/_doc/1", {})
            assert (status, answer["_index"]) == (
                201 if conn is connections[0] else 200, "drv_sw")
    finally:
        _request(admin, "DELETE", "/drv_sw")
        for conn in [admin, *connections]:
            conn.close()


def _generation(conn, name):
    assert _request(conn, "PUT", f"/{name}", {"mappings": {"properties": {
        "title": {"type": "text"}, "tag": {"type": "keyword"}}}})[0] == 200
    assert _request(conn, "PUT", f"/{name}/_doc/1", {"title": "fox", "tag": "x"})[0] == 201


FOX_SEARCH = {"query": FOX}
GENERATION_REQUESTS = [
    ("GET", "/drv_gen/_doc/1", None), ("GET", "/drv_gen/_source/1", None),
    ("POST", "/drv_gen/_mget", {"ids": ["1"]}),
    ("POST", "/drv_gen/_search", FOX_SEARCH), ("POST", "/drv_gen/_search?scroll=1m", FOX_SEARCH),
    ("POST", "/drv_gen/_search", {"size": 0, "aggs": {"a": {
        "terms": {"field": "tag"}, "aggs": {"b": {"filter": FOX, "aggs": {"c": {"terms": {"field": "tag"}}}}}}}}),
    ("POST", "/_msearch", [{"index": "drv_gen"}, FOX_SEARCH]),
    ("POST", "/drv_gen/_count", FOX_SEARCH), ("POST", "/drv_gen/_explain/1", FOX_SEARCH),
    ("PUT", "/drv_gen/_doc/2", {"title": "dog"}), ("POST", "/drv_gen/_doc", {"title": "dog"}),
    ("POST", "/drv_gen/_update/3", {"doc": {"title": "dog"}, "doc_as_upsert": True}),
    ("DELETE", "/drv_gen/_doc/4", None),
    ("POST", "/drv_gen/_delete_by_query?refresh=true", {"query": {"match": {"title": "cat"}}}),
    ("POST", "/drv_gen/_bulk", [{"index": {}}, {"title": "dog"}, {"create": {}}, {"title": "cat"}]),
    ("POST", "/drv_gen/_bulk", [
        {"index": {"_id": "5"}}, {"title": "dog"}, {"delete": {"_id": "6"}},
        {"update": {"_id": "7"}}, {"doc": {"title": "dog"}, "doc_as_upsert": True}]),
]


def _generation_failure(conn, method, path, body):
    """The answer if anything in it failed. A write that finds nothing to delete didn't."""
    if isinstance(body, list):
        conn.request(method, path, body="".join(json.dumps(line) + "\n" for line in body),
                     headers={"Content-Type": "application/x-ndjson"})
        response = conn.getresponse()
        status, answer = response.status, json.loads(response.read())
    else:
        status, answer = _request(conn, method, path, body)
    if status not in (200, 201) and answer.get("result") != "not_found":
        return method, path, status, answer
    parts = answer.get("responses", []) + answer.get("docs", []) + [
        result for item in answer.get("items", []) for result in item.values()]
    return next(((method, path, part) for part in parts if "error" in part), None)


@pytest.fixture()
def generations(conn):
    names = ("drv_es_gen_a", "drv_es_gen_b")
    for name in names:
        _request(conn, "DELETE", f"/{name}")
    _generation(conn, names[0])
    assert _request(conn, "PUT", f"/{names[0]}/_alias/drv_gen")[0] == 200
    yield names
    for name in names:
        _request(conn, "DELETE", f"/{name}")


def _switch(old, new):
    return {"actions": [{"add": {"index": new, "alias": "drv_gen"}},
                        {"remove_index": {"index": old}}]}


def test_switching_an_alias_fails_no_request(conn, generations):
    """Readers and writers run while an alias moves between rebuilt indices and
    the old index goes away with the switch."""
    stop = threading.Event()
    failures = []

    def work(request):
        own = _connect()
        try:
            while not stop.is_set():
                if failure := _generation_failure(own, *request):
                    failures.append(failure)
        finally:
            own.close()

    threads = [threading.Thread(target=work, args=(request,)) for request in GENERATION_REQUESTS]
    try:
        for thread in threads:
            thread.start()
        for turn in range(40):
            old, new = generations[turn % 2], generations[1 - turn % 2]
            _generation(conn, new)
            status, body = _request(conn, "POST", "/_aliases", _switch(old, new))
            assert status == 200, body
    finally:
        stop.set()
        for thread in threads:
            thread.join()
    assert not failures, (len(failures), failures[:3])


@pytest.mark.parametrize("end", ["COMMIT", "ROLLBACK"])
def test_requests_during_an_open_switch(conn, generations, end):
    """The switch is a transaction that stays open while the requests come in: they use the old index."""
    old, new = generations
    _generation(conn, new)
    failures = []

    def work(request):
        own = _connect()
        try:
            failures.append(_generation_failure(own, *request))
        finally:
            own.close()

    threads = [threading.Thread(target=work, args=(request,)) for request in GENERATION_REQUESTS]
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        pg.execute("BEGIN")
        pg.execute("SELECT * FROM sdb_es_update_aliases(%s::text)" % (
            "'" + json.dumps(_switch(old, new)) + "'"))
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        pg.execute(end)
    assert failures == [None] * len(threads)
    kept = new if end == "COMMIT" else old
    assert list(_request(conn, "GET", "/_alias/drv_gen")[1]) == [kept]
    count = _request(conn, "GET", f"/{kept}/_count")[1]["count"]
    # The delete by query may or may not have met the one "cat". The switch deletes the old index with these writes.
    assert count in ((1,) if end == "COMMIT" else (7, 8))
    if end == "COMMIT":
        assert _request(conn, "GET", f"/{old}")[0] == 404


CHANGES_INDEX = ("ALTER TABLE es.{} ADD COLUMN added bigint",)
DROPS_INDEX = ("DROP TABLE es.{}",)


@contextlib.contextmanager
def _held(*statements):
    with psycopg.connect(**conn_kwargs()) as pg:
        for statement in statements:
            pg.execute(statement)
        yield pg


@pytest.mark.parametrize("statements, end, kept", [
    (DROPS_INDEX, "commit", False), (CHANGES_INDEX + DROPS_INDEX, "commit", False),
    (CHANGES_INDEX, "commit", True), (CHANGES_INDEX + DROPS_INDEX, "rollback", True)])
def test_a_wait_ends_with_the_change(conn, fresh_indices, statements, end, kept):
    """Requests that wait for a transaction go on when it ends, also when it drops the index."""
    name = fresh_indices("wait_ends")
    mapping = {"properties": {"t": {"type": "text"}}}
    for method, path, body, dropped in (
            ("PUT", "_mapping", {"properties": {"z": {"type": "long"}}}, 404), ("PUT", "_doc/9", {"new": "x"}, 201)):
        _request(conn, "DELETE", f"/{name}")
        assert _request(conn, "PUT", f"/{name}", {"mappings": mapping})[0] == 200
        with _held(*(statement.format(name) for statement in statements)) as pg, \
                ThreadPoolExecutor(1) as pool:
            waiting = pool.submit(lambda: _request(_connect(), method, f"/{name}/{path}", body))
            with pytest.raises(TimeoutError):
                waiting.result(1)
            getattr(pg, end)()
            status, answer = waiting.result(5)
        assert status == ((200 if path == "_mapping" else 201) if kept else dropped), answer


def test_waits_of_a_request_share_their_time(conn, fresh_indices):
    names = [fresh_indices(f"wait_{x}") for x in "ab"]
    for name in names:
        assert _request(conn, "PUT", f"/{name}")[0] == 200
    held = [_held(*(statement.format(name) for statement in CHANGES_INDEX)) for name in names]
    with held[0] as first, held[1], ThreadPoolExecutor(1) as pool:
        start = time.monotonic()
        waiting = pool.submit(lambda: _request(
            _connect(), "PUT", f"/{','.join(names)}/_mapping", {"properties": {"z": {"type": "long"}}}))
        time.sleep(6)
        first.commit()
        status, answer = waiting.result()
        assert (status, answer["error"]["type"]) == (429, "es_rejected_execution_exception"), answer
        assert 9 < time.monotonic() - start < 14


def test_first_indices_of_a_server_at_once(tmp_path):
    with _serened(tmp_path) as server:
        server.start()
        barrier = threading.Barrier(12)
        answers = []

        def create(i):
            own = _authorize(http.client.HTTPConnection("127.0.0.1", server.http_port, timeout=600))
            barrier.wait()
            answers.append(_request(own, "PUT", f"/i{i}") if i % 2 else
                           _request(own, "PUT", f"/i{i}/_doc/1", {"a": 1}))
            own.close()

        threads = [threading.Thread(target=create, args=(i,)) for i in range(12)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        assert sorted(status for status, _ in answers) == [200] * 6 + [201] * 6, answers


def test_alias_privileges(conn, pair):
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
        assert status == 200 and {i for i, _ in _index_hits(body)} == {a}, body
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
        assert sorted({i for i, _ in _index_hits(body)}) == found, (path, body)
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
        assert {a, b} <= {i for i, _ in _index_hits(body)}, (path, body)
        assert _request(conn, "GET", f"{path}/_count")[1]["count"] >= 6


def test_refresh_options(conn, pair):
    for path, status in ((",".join(pair), 200), ("drv_nope", 404), ("drv_nope*", 200),
                         ("drv_nope?ignore_unavailable=true", 200),
                         ("drv_nope*?allow_no_indices=false", 404),
                         ("drv_nope*?expand_wildcards=bad", 400)):
        path, _, query = path.partition("?")
        assert _request(conn, "POST", f"/{path}/_refresh?{query}")[0] == status, path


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
    pages = [_index_hits(search(query=fox, size=1, **{"from": i})) for i in range(4)]
    assert pages == [[hit] for hit, _ in ranked] + [[]]
    for page in (1, 3):
        assert search(query=fox, size=1, **{"from": page})["hits"][
            "max_score"] == ranked[0][1]
    body = search(query=fox, size=1)
    assert body["hits"]["total"]["value"] == 3

    body = search(sort=[{"views": "desc"}, {"tag": "asc"}], size=4)
    assert _index_hits(body) == [(a, "3"), (b, "4"), (a, "2"), (b, "1")]
    assert [hit["sort"] for hit in body["hits"]["hits"]] == [
        [500, "a"], [50, "a"], [50, "b"], [7, "c"]]
    assert body["hits"]["hits"][3]["_source"]["title"] == "the quick fox jumps"
    body = search(sort=[{"n": "asc"}, {"views": "asc"}], query=fox)
    assert [hit["sort"][0] for hit in body["hits"]["hits"]] == [1.0, 1.5, "Infinity"]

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
        assert (status, _index_hits(body)) == (200, [(other, "9")]), body
        status, body = search(query={"bool": {
            "must": [{"match": {"title": "fox"}}],
            "filter": [{"range": {"views": {"gte": 1}}}]}})
        assert (status, body["hits"]["total"]["value"]) == (200, 3), body
        status, body = search(size=0, aggs={"o": {"terms": {"field": "only"}},
                                            "v": {"value_count": {"field": "tag"}}})
        assert status == 200, body
        assert body["aggregations"]["v"]["value"] == 7
        assert body["aggregations"]["o"]["buckets"] == [{"key": "x", "doc_count": 1}]
        status, body = search(query={"match": {"title": "fox"}})
        assert (status, body["hits"]["total"]["value"]) == (200, 4), body
        assert {type(hit["_score"]) for hit in body["hits"]["hits"]} == {float}
        status, body = search(size=0, query={"match": {"title": "fox"}},
                              aggs={"s": {"sum": {"field": "unmapped"}}})
        assert (status, body["hits"]["total"]["value"]) == (200, 4), body
        assert body["aggregations"]["s"]["value"] == 0.0
        for refused in (
            {"sort": [{"views": "asc"}]}, {"sort": [{"tag": "asc"}]},
            {"aggs": {"t": {"terms": {"field": "tag"}}}},
            {"aggs": {"t": {"max": {"field": "tag"}}}},
        ):
            assert search(**refused)[0] == 400, refused
        assert _request(conn, "GET", f"/{a},{b}/_search?scroll=1m")[0] == 400
    finally:
        _request(conn, "DELETE", f"/{other}")


# --- clauses -----------------------------------------------------------------


CLAUSE_DOCS = {
    "1": {"title": "Quick brown Fox", "author": "Abc", "year": 5,
          "in_print": True, "published": "2026-09-01T10:00:00Z"},
    "2": {"title": "", "author": "", "in_print": False},
    "3": {"title": "lazy dog, fox and foxes", "author": "a*c", "year": 50},
    "4": {"title": "...", "author": "a\\c", "rating": 1.5},
    "5": {"author": "\u00e9\na", "year": 5},
}


@pytest.fixture()
def clauses(conn, index):
    payload = "".join(
        json.dumps({"index": {"_id": key}}) + "\n" + json.dumps(doc) + "\n"
        for key, doc in CLAUSE_DOCS.items())
    status, body = _bulk(conn, index, payload, refresh=True)
    assert status == 200 and not body["errors"], body
    return index


def _found(conn, index, query):
    status, body = _search(conn, index, {"query": query})
    assert status == 200, (query, body)
    return "".join(sorted(hit["_id"] for hit in body["hits"]["hits"]))


CLAUSES = [
    ({"terms": {"author": ["Abc", "", "zz"]}}, "12"),
    ({"terms": {"author": []}}, ""),
    ({"terms": {"year": [5, "50", 5.5]}}, "135"),
    ({"terms": {"in_print": [True, "false"]}}, "12"),
    ({"terms": {"published": ["2026-09-01"]}}, "1"),
    ({"terms": {"title": ["fox", "lazy"]}}, "13"),
    ({"terms": {"title": ["Fox"]}}, ""),
    ({"terms": {"_id": ["1", 5]}}, "15"),
    ({"terms": {"unmapped": ["x"]}}, ""),
    ({"exists": {"field": "title"}}, "1234"),
    ({"exists": {"field": "year"}}, "135"),
    ({"exists": {"field": "_id"}}, "12345"),
    ({"exists": {"field": "unmapped"}}, ""),
    ({"ids": {"values": ["1", 3, "nope"]}}, "13"),
    ({"ids": {"values": "2"}}, "2"),
    ({"ids": {"values": []}}, ""),
    ({"prefix": {"author": "a"}}, "34"),
    ({"prefix": {"author": {"value": "a", "case_insensitive": True}}}, "134"),
    ({"prefix": {"author": ""}}, "12345"),
    ({"prefix": {"title": "fox"}}, "13"),
    ({"prefix": {"title": "Fox"}}, ""),
    ({"prefix": {"title": {"value": "Fox", "case_insensitive": True}}}, "13"),
    ({"prefix": {"unmapped": "a"}}, ""),
    ({"wildcard": {"author": "?*c"}}, "134"),
    ({"wildcard": {"author": {"wildcard": "a\\*c"}}}, "3"),
    ({"wildcard": {"author": {"value": "\u00c9?A",
                              "case_insensitive": True}}}, "5"),
    ({"wildcard": {"author": {"value": "\\ABC", "case_insensitive": True}}}, "1"),
    ({"wildcard": {"author": {"value": "\\abc", "case_insensitive": True}}}, "1"),
    ({"wildcard": {"title": {"value": "\\fox", "case_insensitive": True}}}, "13"),
    ({"wildcard": {"title": {"value": "\\Fox", "case_insensitive": True}}}, ""),
    ({"wildcard": {"author": ""}}, ""),
    ({"wildcard": {"title": "fox?*"}}, "3"),
    ({"wildcard": {"title": {"value": "*UIC*", "case_insensitive": True}}}, "1"),
    ({"multi_match": {"query": "fox abc", "fields": ["title"]}}, "13"),
    ({"multi_match": {"query": "fox lazy", "fields": "title",
                      "operator": "and"}}, "3"),
    ({"multi_match": {"query": "Abc", "fields": ["author", "unmapped"]}}, "1"),
    ({"multi_match": {"query": "x", "fields": ["unmapped"]}}, ""),
    ({"multi_match": {"query": "Abc fox", "fields": ["title", "author"]}}, "13"),
    ({"bool": {"should": [FOX, {"term": {"year": 5}}]}}, "135"),
    ({"bool": {"must": [FOX, {"term": {"year": 5}}]}}, "1"),
    ({"bool": {"should": [{"term": {"year": 50}}, {"bool": {"must": [
        FOX, {"term": {"year": 5}}]}}]}}, "13"),
    ({"term": {"title": "fox"}}, "13"),
    ({"term": {"title": "Fox"}}, ""),
    ({"term": {"title": "brown fox"}}, ""),
    ({"match_phrase": {"title": "..."}}, ""),
]


@pytest.mark.parametrize("query, expected", CLAUSES)
def test_clauses(conn, clauses, query, expected):
    everything = "".join(CLAUSE_DOCS)
    rest = "".join(key for key in everything if key not in expected)
    assert _found(conn, clauses, query) == expected
    for occur in ("must", "filter", "should"):
        assert _found(conn, clauses, {"bool": {occur: [query]}}) == expected
    assert _found(conn, clauses, {"bool": {"must_not": query}}) == rest
    nested = {"bool": {"must_not": {"bool": {"must_not": query}}}}
    assert _found(conn, clauses, nested) == expected


@pytest.mark.parametrize("query", [
    {"terms": {"author": "Abc"}},
    {"terms": {"author": [None]}},
    {"terms": {"author": [["a"]]}},
    {"terms": {"author": ["a"], "year": [1]}},
    {"terms": {"author": {"index": "x", "id": "1", "path": "y"}}},
    {"terms": {}},
    {"terms": {"year": ["x"]}},
    {"exists": {}},
    {"exists": {"field": ""}},
    {"exists": {"field": "ti*"}},
    {"exists": {"field": "_source"}},
    {"ids": {"values": [""]}},
    {"ids": {"values": [None]}},
    {"ids": {"values": 1}},
    {"ids": {"type": "x"}},
    {"prefix": {"year": "5"}},
    {"prefix": {"_id": "5"}},
    {"prefix": {"author": {"value": None}}},
    {"prefix": {"author": {}}},
    {"prefix": {"author": "a", "title": "b"}},
    {"prefix": {"author": {"value": "a", "rewrite": "constant_score"}}},
    {"wildcard": {"published": "2026*"}},
    {"wildcard": {"author": {"value": "a", "case_insensitive": "yes"}}},
    {"multi_match": {"query": "x"}},
    {"multi_match": {"fields": ["title"]}},
    {"multi_match": {"query": "x", "fields": ["*"]}},
    {"multi_match": {"query": "x", "fields": ["title^x"]}},
    {"multi_match": {"query": "x", "fields": ["title"], "type": "cross_fields"}},
    {"multi_match": {"query": "x", "fields": ["title"], "operator": "nor"}},
    {"bool": {"should": [FOX], "minimum_should_match": "x"}},
    {"terms": {"year": [1e30]}},
    {"fuzzy": {"year": 5}},
    {"fuzzy": {"_id": "1"}},
    {"fuzzy": {"title": {"fuzziness": 1}}},
    {"fuzzy": {"title": {"value": "x", "fuzziness": 3}}},
    {"fuzzy": {"title": {"value": "x", "fuzziness": "x"}}},
    {"fuzzy": {"title": {"value": "x", "fuzziness": "AUTO:3"}}},
    {"fuzzy": {"title": {"value": "x", "fuzziness": "AUTO:4,3"}}},
    {"fuzzy": {"title": {"value": "x", "max_expansions": 0}}},
    {"fuzzy": {"title": {"value": "x", "prefix_length": -1}}},
    {"fuzzy": {"title": {"value": "x", "rewrite": "constant_score"}}},
    {"match": {"year": {"query": "5", "fuzziness": 1}}},
    {"match_phrase": {"title": {"query": "abc", "fuzziness": 1}}},
    {"regexp": {"year": "5"}},
    {"regexp": {"_id": "1"}},
    {"regexp": {"title": {"flags": "ALL"}}},
    {"regexp": {"title": {"value": "x", "flags": "X"}}},
    {"regexp": {"title": {"value": "x", "rewrite": "constant_score"}}},
    {"regexp": {"title": "a" * 1001}},
    {"regexp": {"title": "((.{1000}){1000}){1000}"}},
    *({"regexp": {"author": pattern}} for pattern in (
        "a&b", "~a", "<1-5>", "#", "a|", "a)", "(a", "[a", "[]", "\\", "\\q",
        "a{2,1}", "a{x}", '"a', "[b-a]")),
    {"bool": {"should": [FOX], "minimum_should_match": 1.5}},
])
def test_clauses_refuse(conn, clauses, query):
    status, body = _search(conn, clauses, {"query": query})
    assert status == 400, body


def test_term_level_clauses_fold_accents(conn, index):
    _request(conn, "PUT", f"/{index}/_doc/1?refresh=true", {"title": "Caf\u00e9"})
    for query in ({"terms": {"title": ["café"]}},
                  {"prefix": {"title": "café"}},
                  {"wildcard": {"title": {"value": "?AF\u00c9",
                                          "case_insensitive": True}}}):
        assert _found(conn, index, query) == "1"
    assert _found(conn, index, {"terms": {"title": ["Caf\u00e9"]}}) == ""


def test_too_many_terms(conn, clauses):
    query = {"terms": {"year": list(range(65537))}}
    status, body = _search(conn, clauses, {"query": query})
    assert status == 400, body
    assert "[65536]" in body["error"]["reason"]


def test_multi_match_scores(conn):
    name = "drv_es_multi_match"
    _request(conn, "DELETE", f"/{name}")
    status, body = _request(conn, "PUT", f"/{name}", {"mappings": {
        "properties": {"t": {"type": "text"}, "u": {"type": "text"}}}})
    assert status == 200, body
    try:
        docs = [{"t": "Quick brown Fox"}, {"t": ""},
                {"t": "lazy dog *star fox", "u": "quick quick"}, {"t": "..."},
                {}, {"t": "café dog", "u": "fox fox"}]
        payload = "".join(
            json.dumps({"index": {"_id": str(key)}}) + "\n" + json.dumps(doc)
            + "\n" for key, doc in enumerate(docs, 1))
        _bulk(conn, name, payload, refresh=True)

        def scores(query):
            status, body = _search(conn, name, {"query": query})
            assert status == 200, body
            return {h["_id"]: h["_score"] for h in body["hits"]["hits"]}

        def multi(*fields, **options):
            return scores({"multi_match": {"query": "fox quick",
                                           "fields": fields, **options}})

        # what Elasticsearch 9.6.0 answers
        assert scores({"match": {"t": "fox quick"}}) == pytest.approx(
            {"1": 1.4508327, "3": 0.41360325}, rel=1e-5)
        assert multi("t", "u") == pytest.approx(
            {"1": 1.4508327, "3": 0.9530773, "6": 0.9530773}, rel=1e-5)
        assert multi("t", "u", type="most_fields") == pytest.approx(
            {"1": 1.4508327, "3": 1.3666806, "6": 0.9530773}, rel=1e-5)
        assert multi("t^2", "u") == pytest.approx(
            {"1": 2.9016654, "3": 0.9530773, "6": 0.9530773}, rel=1e-5)
        assert multi("t^2.5", "u", type="most_fields", operator="and") \
            == pytest.approx({"1": 3.6270819}, rel=1e-5)
        assert scores({"prefix": {"t": "f"}}) == {"1": 1.0, "3": 1.0}
        assert scores({"terms": {"t": ["fox", "quick"]}}) == {"1": 1.0, "3": 1.0}
    finally:
        _request(conn, "DELETE", f"/{name}")


SCORE_DOCS = [
    {"t": "quick brown fox", "u": "red", "k": "a", "n": 1, "b": True},
    {"t": "quick quick dog", "k": "b", "n": 2, "b": False},
    {"t": "lazy brown dog", "u": "red fox", "k": "a", "n": 3},
    {"u": "only", "k": "c", "n": 4},
    {"t": "fox"},
]

# what Elasticsearch 9.6.0 answers
SCORES = [
    ({"bool": {"must": {"match": {"t": "fox"}},
               "should": [{"match": {"t": "dog"}},
                          {"match": {"u": "red"}},
                          {"range": {"n": {"gte": 2}}}]}},
     {"1": 1.1642727, "5": 0.9186288}),
    ({"bool": {"filter": {"range": {"n": {"gte": 2}}},
               "should": [{"match": {"t": "dog"}},
                          {"match": {"u": "red"}}]}},
     {"2": 0.6407243, "3": 1.030916, "4": 0.0}),
    ({"bool": {"must": [{"match": {"t": "brown"}}],
               "should": [{"term": {"k": "a"}}]}},
     {"1": 1.3338714, "3": 1.3338714}),
    ({"bool": {"should": [{"match": {"t": "fox"}},
                          {"match": {"t": "dog"}},
                          {"match": {"t": "brown"}}],
               "minimum_should_match": 2}},
     {"1": 1.2814486, "3": 1.2814486}),
    ({"bool": {"should": [{"match": {"t": "fox"}},
                          {"match": {"t": "dog"}},
                          {"match": {"t": "brown"}}],
               "minimum_should_match": "-1"}},
     {"1": 1.2814486, "3": 1.2814486}),
    ({"bool": {"should": [{"match": {"t": "fox"}},
                          {"match": {"t": "dog"}},
                          {"match": {"t": "brown"}}],
               "minimum_should_match": "67%"}},
     {"1": 1.2814486, "3": 1.2814486}),
    ({"bool": {"should": [{"match": {"t": "fox"}},
                          {"match": {"t": "dog"}},
                          {"match": {"t": "brown"}}],
               "minimum_should_match": "2<75%"}},
     {"1": 1.2814486, "3": 1.2814486}),
    ({"bool": {"should": [{"match": {"t": "fox"}},
                          {"match": {"t": "dog"}},
                          {"match": {"t": "brown"}}],
               "minimum_should_match": "-30%"}},
     {}),
    ({"bool": {"must": {"match": {"t": "fox"}},
               "should": [{"match": {"t": "dog"}}],
               "minimum_should_match": 2}},
     {}),
    ({"bool": {"must": {"match": {"t": "fox"}}, "minimum_should_match": 1}},
     {}),
    ({"bool": {"should": [{"match": {"t": "quick dog"}},
                          {"match": {"u": "red"}},
                          {"match": {"t": "brown"}}],
               "minimum_should_match": 2}},
     {"1": 1.804997, "3": 1.6716403}),
    ({"bool": {"must": [{"match": {"t": "brown"}}],
               "should": [{"match": {"t": "fox"}},
                          {"match": {"t": "fox"}}]}},
     {"1": 1.9221729, "3": 0.6407243}),
    ({"bool": {"should": [{"match": {"t": "fox"}},
                          {"match": {"t": "fox"}}]}},
     {"1": 1.2814486, "5": 1.8372576}),
    ({"bool": {"should": [{"range": {"n": {"gte": 2}}},
                          {"exists": {"field": "u"}}]}},
     {"1": 1.0, "2": 1.0, "3": 2.0, "4": 2.0}),
    ({"bool": {"should": [{"match": {"t": "fox"}},
                          {"range": {"n": {"gte": 2}}},
                          {"term": {"k": "a"}}]}},
     {"1": 1.3338714, "2": 1.0, "3": 1.6931472, "4": 1.0, "5": 0.9186288}),
    ({"bool": {"should": [{"match": {"t": "fox"}},
                          {"bool": {"must": [{"match": {"t": "brown"}}],
                                    "filter": [{"term": {"k": "a"}}]}}]}},
     {"1": 1.2814486, "3": 0.6407243, "5": 0.9186288}),
    ({"bool": {"filter": {"match": {"t": "fox"}}}},
     {"1": 0.0, "5": 0.0}),
    ({"bool": {"filter": {"match": {"t": "fox"}},
               "must": {"match": {"t": "brown"}}}},
     {"1": 0.6407243}),
    ({"bool": {"filter": [{"bool": {"must": [{"match": {"t": "fox"}},
                                             {"range": {"n": {"gte": 2}}}],
                                    "should": [{"match": {"t": "dog"}}]}}],
               "must": {"range": {"n": {"gte": 2}}}}},
     {}),
    ({"bool": {"must": {"match": {"t": "brown"}},
               "must_not": [{"match": {"t": "dog"}}]}},
     {"1": 0.6407243}),
    ({"bool": {"must_not": [{"match": {"t": "dog"}}]}},
     {"1": 0.0, "4": 0.0, "5": 0.0}),
    ({"bool": {"must_not": [{"bool": {"must_not": [{"match": {"t": "fox"}}]}}]}},
     {"1": 0.0, "5": 0.0}),
    ({"bool": {"must": [{"match": {"t": "brown"}}],
               "must_not": [{"bool": {"must_not": [{"match": {"t": "fox"}}]}}]}},
     {"1": 0.6407243}),
    ({"bool": {"must": [{"match": {"u": "red"}}],
               "must_not": [{"exists": {"field": "t"}}]}},
     {}),
    ({"bool": {"should": [{"match": {"u": "only"}},
                          {"range": {"n": {"gte": 2}}}],
               "must_not": [{"exists": {"field": "t"}}]}},
     {"4": 2.0925694}),
    ({"bool": {"must": [{"bool": {"should": [{"match": {"t": "fox"}},
                                             {"match": {"t": "dog"}}]}},
                        {"match_all": {}}],
               "must_not": [{"bool": {"should": [{"match": {"t": "fox"}},
                                                 {"term": {"k": "a"}},
                                                 {"range": {"n": {"gte": 2}}}],
                                      "minimum_should_match": 2}}]}},
     {"2": 1.6407243, "5": 1.9186288}),
    ({"match": {"t": "fox fox"}},
     {"1": 1.2814486, "5": 1.8372576}),
    ({"match": {"t": "quick dog quick Quick"}},
     {"1": 1.9221733, "2": 3.34769, "3": 0.6407243}),
    ({"match": {"t": {"query": "dog quick dog", "operator": "and"}}},
     {"2": 2.1837704}),
    ({"multi_match": {"query": "fox a", "fields": ["t", "k"]}},
     {"1": 0.6407243, "5": 0.9186288}),
    ({"multi_match": {"query": "red red fox", "fields": ["t", "u^3"]}},
     {"1": 3.1412902, "3": 4.78397, "5": 0.9186288}),
    ({"match_phrase": {"t": "quick quick"}},
     {"2": 1.2814486}),
    ({"match_phrase": {"t": "..."}},
     {}),
    ({"match": {"t": "..."}},
     {}),
    ({"term": {"t": "quick"}},
     {"1": 0.6407243, "2": 0.9023218}),
    ({"term": {"t": "Quick"}},
     {}),
    ({"term": {"t": "quick brown"}},
     {}),
    ({"term": {"t": ""}},
     {}),
    ({"bool": {"must": [{"match": {"t": "fox"}},
                        {"range": {"n": {"gte": 2}}}]}},
     {}),
    ({"bool": {"must": [{"match_all": {}}, {"range": {"n": {"gte": 2}}}]}},
     {"2": 2.0, "3": 2.0, "4": 2.0}),
    ({"bool": {}},
     {"1": 1.0, "2": 1.0, "3": 1.0, "4": 1.0, "5": 1.0}),
    ({"match": {"t": {"query": "fox dog", "boost": 2}}},
     {"1": 1.2814486, "2": 1.2814486, "3": 1.2814486, "5": 1.8372576}),
    ({"match_phrase": {"t": {"query": "brown fox", "boost": "0.5"}}},
     {"1": 0.6407243}),
    ({"match_all": {"boost": 1.5}},
     {"1": 1.5, "2": 1.5, "3": 1.5, "4": 1.5, "5": 1.5}),
    ({"bool": {"should": [{"term": {"t": {"value": "fox", "boost": 2}}},
                          {"term": {"k": {"value": "a", "boost": 2}}},
                          {"term": {"n": {"value": 3, "boost": 4}}}]}},
     {"1": 2.6677427, "3": 5.3862944, "5": 1.8372576}),
    ({"bool": {"should": [{"terms": {"t": ["fox", "dog"], "boost": 2}},
                          {"terms": {"n": [1, 2], "boost": 0.5}},
                          {"prefix": {"t": {"value": "qu", "boost": 3}}},
                          {"wildcard": {"k": {"value": "?",
                                              "boost": 0.25}}}]}},
     {"1": 5.75, "2": 5.75, "3": 2.25, "4": 0.25, "5": 2.0}),
    ({"bool": {"should": [{"range": {"n": {"gt": 3, "boost": 2}}},
                          {"exists": {"field": "u", "boost": 3}},
                          {"ids": {"values": ["2"], "boost": 5}}]}},
     {"1": 3.0, "2": 5.0, "3": 3.0, "4": 5.0}),
    ({"multi_match": {"query": "fox a",
                      "fields": ["t^2", "k^3"],
                      "boost": 2}},
     {"1": 2.5628972, "5": 3.6745152}),
    ({"multi_match": {"query": "red fox",
                      "fields": ["t", "u^2"],
                      "type": "most_fields",
                      "boost": 0.5}},
     {"1": 0.8439105, "3": 1.2044649, "5": 0.4593144}),
    ({"bool": {"must": [{"match": {"t": "fox"}},
                        {"bool": {"should": [{"match": {"t": "dog"}},
                                             {"match": {"t": "fox"}}],
                                  "boost": 2}}],
               "boost": 3}},
     {"1": 5.7665195, "5": 8.26766}),
    ({"bool": {"must": {"match": {"t": "fox"}}, "boost": 0}},
     {"1": 0.0, "5": 0.0}),
    ({"constant_score": {"filter": {"match": {"t": "fox"}}}},
     {"1": 1.0, "5": 1.0}),
    ({"constant_score": {"filter": {"match": {"t": "dog"}}, "boost": 2.5}},
     {"2": 2.5, "3": 2.5}),
    ({"constant_score": {"filter": {"bool": {"should": [{"match": {"t": "fox"}},
                                                        {"term": {"k": "a"}}]}},
                         "boost": 0}},
     {"1": 0.0, "3": 0.0, "5": 0.0}),
    ({"bool": {"should": [{"constant_score": {"filter": {"match": {"t": "fox"}},
                                              "boost": 2}},
                          {"constant_score": {"filter": {"constant_score": {"filter": {"match": {"t": "dog"}}}},
                                              "boost": 3}},
                          {"match": {"t": "fox"}}]}},
     {"1": 2.6407242, "2": 3.0, "3": 3.0, "5": 2.9186287}),
    ({"bool": {"must": [{"match": {"t": "fox"}}],
               "should": [{"constant_score": {"filter": {"term": {"k": "a"}},
                                              "boost": 1.5}}],
               "boost": 2}},
     {"1": 4.2814484, "5": 1.8372576}),
    ({"bool": {"filter": [{"terms": {"n": [3, 2.0, 5.5]}}], "should": [{"match": {"t": "fox"}}]}},
     {"2": 0.0, "3": 0.0}),
    ({"bool": {"should": [{"terms": {"n": [5.5]}}, {"match": {"t": "fox"}}]}},
     {"1": 0.6407243, "5": 0.9186288}),
    ({"bool": {"must": [{"wildcard": {"k": "*"}}], "should": [{"match": {"t": "fox"}}]}},
     {"1": 1.6407243, "2": 1.0, "3": 1.0, "4": 1.0}),
    ({"bool": {"must": [{"prefix": {"k": ""}}], "should": [{"match": {"t": "fox"}}]}},
     {"1": 1.6407243, "2": 1.0, "3": 1.0, "4": 1.0}),
    ({"bool": {"must": [{"wildcard": {"k": "a"}}], "should": [{"ids": {"values": ["3"]}}]}},
     {"1": 1.0, "3": 2.0}),
    ({"bool": {"must_not": [{"bool": {
        "should": [{"exists": {"field": "n"}}, {"term": {"b": True}}, {"prefix": {"k": "b"}}],
        "minimum_should_match": 2}}]}},
     {"3": 0.0, "4": 0.0, "5": 0.0}),
    ({"fuzzy": {"t": "fxo"}},
     {"1": 0.42714947, "5": 0.6124191}),
    ({"fuzzy": {"t": {"value": "qick"}}},
     {"1": 0.48054332, "2": 0.6767414}),
    ({"fuzzy": {"t": {"value": "lzy", "boost": 2}}},
     {"3": 1.4838881}),
    ({"fuzzy": {"t": {"value": "bronw", "transpositions": False}}},
     {}),
    ({"fuzzy": {"t": {"value": "Fox", "fuzziness": 1}}},
     {"1": 0.42714947, "5": 0.6124191}),
    ({"fuzzy": {"t": {"value": "fog", "fuzziness": 2}}},
     {"1": 0.42714947, "2": 0.42714947, "3": 0.42714947, "5": 0.6124191}),
    ({"fuzzy": {"t": {"value": "fog",
                      "fuzziness": 2,
                      "max_expansions": 1}}},
     {"2": 0.42714947, "3": 0.42714947}),
    ({"fuzzy": {"t": {"value": "qick", "prefix_length": 2}}},
     {}),
    ({"fuzzy": {"t": {"value": "fx", "fuzziness": "AUTO:2,4"}}},
     {"1": 0.32036215, "5": 0.4593144}),
    ({"fuzzy": {"t": {"value": "fox", "fuzziness": 0}}},
     {"1": 0.6407243, "5": 0.9186288}),
    ({"fuzzy": {"t": {"value": "cat"}}},
     {}),
    ({"fuzzy": {"zz": {"value": "cat"}}},
     {}),
    ({"match": {"t": {"query": "borwn dgo", "fuzziness": "AUTO"}}},
     {"1": 0.5125795, "2": 0.42714947, "3": 0.939729}),
    ({"match": {"t": {"query": "borwn dgo",
                      "fuzziness": "AUTO",
                      "operator": "and"}}},
     {"3": 0.939729}),
    ({"match": {"t": {"query": "fx dog", "fuzziness": "auto"}}},
     {"2": 0.6407243, "3": 0.6407243}),
    ({"match": {"t": {"query": "Lazi",
                      "fuzziness": 1,
                      "prefix_length": 3}}},
     {"3": 0.8346871}),
    ({"match": {"t": {"query": "borwn",
                      "fuzziness": 1,
                      "fuzzy_transpositions": False}}},
     {}),
    ({"multi_match": {"query": "foks rad",
                      "fields": ["t", "u^2"],
                      "fuzziness": 2}},
     {"1": 0.6980644, "3": 1.0631044, "5": 0.30620956}),
    ({"multi_match": {"query": "onyl fxo",
                      "fields": ["t", "u"],
                      "type": "most_fields",
                      "fuzziness": 1}},
     {"1": 0.42714947, "3": 0.5428488, "4": 0.819427, "5": 0.6124191}),
    ({"bool": {"must": [{"match": {"t": {"query": "dgo",
                                         "fuzziness": 1}}}],
               "should": [{"fuzzy": {"u": {"value": "rad"}}},
                          {"term": {"n": 3}}]}},
     {"2": 0.42714947, "3": 1.6872773}),
    ({"bool": {"must_not": [{"fuzzy": {"t": {"value": "fxo"}}}]}},
     {"2": 0.0, "3": 0.0, "4": 0.0}),
    ({"regexp": {"t": {"value": "q.*"}}},
     {"1": 1.0, "2": 1.0}),
    ({"regexp": {"t": {"value": "(fo|do)[gx]", "boost": 2}}},
     {"1": 2.0, "2": 2.0, "3": 2.0, "5": 2.0}),
    ({"regexp": {"k": {"value": "[a-b]"}}},
     {"1": 1.0, "2": 1.0, "3": 1.0}),
    ({"regexp": {"k": {"value": "A", "case_insensitive": True}}},
     {"1": 1.0, "3": 1.0}),
    ({"bool": {"must": [{"match": {"t": "fox"}}],
               "should": [{"regexp": {"t": {"value": "bro.*"}}}]}},
     {"1": 1.6407243, "5": 0.9186288}),
]


@pytest.fixture(scope="module")
def score_index():
    import http.client

    conn = http.client.HTTPConnection(HOST, PORT, timeout=30)
    _authorize(conn)
    name = "drv_es_scores"
    _request(conn, "DELETE", f"/{name}")
    status, body = _request(conn, "PUT", f"/{name}", {"mappings": {
        "properties": {"t": {"type": "text"}, "u": {"type": "text"},
                       "k": {"type": "keyword"}, "n": {"type": "long"},
                       "b": {"type": "boolean"}}}})
    assert status == 200, body
    payload = "".join(
        json.dumps({"index": {"_id": str(key)}}) + "\n" + json.dumps(doc) + "\n"
        for key, doc in enumerate(SCORE_DOCS, 1))
    status, body = _bulk(conn, name, payload, refresh=True)
    assert status == 200 and not body["errors"], body
    yield name
    conn.close()  # The server closes a connection that was idle for long.
    _request(conn, "DELETE", f"/{name}")


@pytest.mark.parametrize("query, expected", SCORES)
def test_scores(conn, score_index, query, expected):
    status, body = _search(conn, score_index, {"query": query, "explain": True})
    assert status == 200, body
    hits = body["hits"]["hits"]
    assert {h["_id"]: h["_score"] for h in hits} == pytest.approx(
        expected, rel=2e-5)
    assert [h["_score"] for h in hits] == sorted(
        (h["_score"] for h in hits), reverse=True)
    for hit in hits:
        assert hit["_explanation"]["value"] == pytest.approx(hit["_score"])
        status, body = _request(
            conn, "POST", f"/{score_index}/_explain/{hit['_id']}",
            {"query": query})
        assert status == 200, body
        assert body["explanation"]["value"] == pytest.approx(hit["_score"])
    status, body = _request(conn, "POST", f"/{score_index}/_count",
                            {"query": query})
    assert body["count"] == len(expected)


# what Elasticsearch 9.6.0 answers
MIN_SCORES = [
    ({"match": {"t": "fox"}}, 0.7, "5"),
    ({"match": {"t": "fox"}}, 5, ""),
    ({"bool": {"should": [{"match": {"t": "fox"}}, {"match": {"t": "dog"}}]}},
     0.64,
     "1235"),
    ({"match_all": {}}, 1, "12345"),
    ({"match_all": {}}, 1.1, ""),
    ({"term": {"k": "a"}}, 0.9, ""),
    ({"term": {"k": "a"}}, 0.8, ""),
    ({"bool": {"must": {"match": {"t": "fox"}},
               "should": [{"term": {"n": 1}}]}},
     1.2,
     "1"),
    ({"constant_score": {"filter": {"match": {"t": "dog"}}, "boost": 2}},
     2,
     "23"),
    ({"bool": {"filter": {"match": {"t": "fox"}}}}, 0.1, ""),
    ({"bool": {"filter": {"match": {"t": "fox"}}}}, 0, "15"),
    ({"match": {"t": "fox"}}, -1, "15"),
]


@pytest.mark.parametrize("query, min_score, expected", MIN_SCORES)
def test_min_score(conn, score_index, query, min_score, expected):
    for extra in ({}, {"sort": [{"n": "asc"}]}):
        status, body = _search(conn, score_index, {
            "query": query, "min_score": min_score,
            "aggs": {"n": {"value_count": {"field": "n"}}}, **extra})
        assert status == 200, body
        assert "".join(sorted(h["_id"] for h in body["hits"]["hits"])) == expected
        assert body["hits"]["total"]["value"] == len(expected)
        assert body["aggregations"]["n"]["value"] == len(expected.replace("5", ""))
    status, body = _request(
        conn, "POST", f"/{score_index}/_count?min_score={min_score}",
        {"query": query})
    assert (status, body["count"]) == (200, len(expected))


@pytest.fixture(scope="module")
def rarity_index():
    import http.client

    conn = http.client.HTTPConnection(HOST, PORT, timeout=30)
    _authorize(conn)
    name = "drv_es_rarity"
    _request(conn, "DELETE", f"/{name}")
    status, body = _request(conn, "PUT", f"/{name}", {"mappings": {
        "properties": {"t": {"type": "text"}, "k": {"type": "keyword"},
                       "s": {"type": "keyword"}, "n": {"type": "long"}}}})
    assert status == 200, body
    docs = [{"t": "it's wi-fi" if i % 2 else "a+b (c)", "n": i,
             "k": "abbccccdddddddd--"[i % 17] if i % 17 < 15 else None,
             "s": "xyyy"[i % 4]} for i in range(170)]
    status, body = _bulk(conn, name, "".join(
        json.dumps({"index": {"_id": str(i)}}) + "\n" + json.dumps(doc) + "\n"
        for i, doc in enumerate(docs)), refresh=True)
    assert status == 200 and not body["errors"], body
    status, body = _request(conn, "POST", "/_aliases", {"actions": [{"add": {
        "index": name, "alias": f"{name}_late",
        "filter": {"range": {"n": {"gte": 60}}}}}]})
    assert status == 200, body
    yield name, docs
    conn.close()  # The server closes a connection that was idle for long.
    _request(conn, "DELETE", f"/{name}")


def _k(value, **more):
    return {"term": {"k": {"value": value, **more}}}


@pytest.mark.parametrize("alias, least", [("", 0), ("_late", 60)])
@pytest.mark.parametrize("query, options, required", [
    ({"should": [_k("a"), _k("c")]}, "ac", None),
    ({"should": [_k("d"), _k("b"), _k("a"), _k("nosuch")]}, "dba", None),
    ({"should": [_k("a"), _k("b", boost=0.5)]}, "ab", None),
    ({"should": [_k("a"), {"term": {"s": "x"}}]}, "ax", None),
    ({"should": [_k("c"), {"term": {"s": "y"}}],
      "must": {"term": {"s": "x"}}}, "cy", "x"),
    ({"should": [_k("b")], "must": {"term": {"s": "y"}}}, "b", "y"),
    ({"should": [_k("a"), _k("d")], "filter": {"range": {"n": {"lt": 100}}},
      "minimum_should_match": 1}, "ad", 100),
    ({"should": [_k("a"), {"match_all": {}}]}, "a", 170),
    ({"should": [_k("a"), {"match_all": {}}],
      "must_not": {"exists": {"field": "s"}}}, "a", 0),
    ({"should": [_k("nosuch"), _k("a"), _k("nosuch")],
      "minimum_should_match": 2}, "a", 0),
    ({"should": [_k("a"), {"bool": {"should": []}}]}, "a", 170),
])
def test_rarity_of_keywords(
        conn, rarity_index, query, options, required, alias, least):
    name, docs = rarity_index

    def rarity(field, value):
        docs_in = sum(doc[field] == value for doc in docs)
        fields = sum(doc[field] is not None for doc in docs)
        return math.log(1 + (fields - docs_in + 0.5) / (docs_in + 0.5))

    expected = {}
    everything = any("match_all" in c or "bool" in c for c in query["should"])
    for i, doc in enumerate(docs):
        own = [value for value in options if value in (doc["k"], doc["s"])]
        if i < least or (isinstance(required, int) and i >= required):
            continue
        if isinstance(required, str) and doc["s"] != required:
            continue
        if not own and not everything and not isinstance(required, str):
            continue
        boost = {"b": 0.5} if "boost" in str(query) else {}
        expected[str(i)] = (
            sum(rarity("s" if v in "xy" else "k", v) * boost.get(v, 1)
                for v in own) + everything +
            (rarity("s", required) if isinstance(required, str) else 0))

    def search(**more):
        status, body = _search(conn, name + alias,
                               {"query": {"bool": query}, **more})
        assert status == 200, body
        assert body["hits"]["total"]["value"] == len(expected)
        return body["hits"], [(h["_id"], h["_score"])
                              for h in body["hits"]["hits"]]

    hits, whole = search(size=200)
    assert dict(whole) == pytest.approx(expected, rel=1e-6)
    scores = [score for _, score in whole]
    assert scores == sorted(scores, reverse=True)
    paged = []
    for at in range(0, len(whole) + 7, 7):
        page, rows = search(size=7, **{"from": at})
        assert page["max_score"] == hits["max_score"]
        paged += rows
    assert paged == whole
    _, by_field = search(size=200, sort=[{"n": "desc"}])
    assert [key for key, _ in by_field] == sorted(
        expected, key=int, reverse=True)


@pytest.mark.parametrize("text, count", [
    ("wi-fi", 85), ("it's", 85), ("a+b", 85), ("(c)", 85), ("fi c", 170),
    ("ts_phrase('wi fi')", 85), ("'c'", 85), ("1-2", 0), ("", 0)])
def test_match_text_is_no_expression(conn, rarity_index, text, count):
    name, _ = rarity_index
    query = {"query": {"match": {"t": text}}}
    status, body = _search(conn, name, query)
    assert (status, body["hits"]["total"]["value"]) == (200, count)
    status, body = _request(
        conn, "POST", f"/{name}/_count?min_score=0.5", query)
    assert (status, body["count"]) == (200, count)


@pytest.mark.parametrize("query", [
    {"match": {"t": {"query": "x", "boost": -1}}},
    {"term": {"n": {"value": 1, "boost": "x"}}},
    {"range": {"n": {"gt": 1, "boost": None}}},
    {"bool": {"must": {"match": {"t": "x"}}, "boost": -2}},
    {"match_all": {"x": 1}},
    {"constant_score": {}},
    {"constant_score": {"filter": [{"match_all": {}}]}},
    {"constant_score": {"filter": {"match_all": {}}, "x": 1}},
])
def test_boosts_refuse(conn, score_index, query):
    status, body = _search(conn, score_index, {"query": query})
    assert status == 400, body


def test_min_score_limits_aggregations(conn, score_index):
    status, body = _search(conn, score_index, {
        "size": 0, "min_score": 1.2, "aggs": {"a": {"terms": {"field": "k"}}},
        "query": {"bool": {"should": [{"terms": {"k": ["a"]}}, {"exists": {"field": "u"}}, {"match": {"t": "fox"}}]}}})
    assert status == 200, body
    assert body["hits"]["total"]["value"] == 2
    assert body["aggregations"]["a"]["buckets"] == [{"key": "a", "doc_count": 2}]


def test_min_score_refuses(conn, score_index):
    for min_score in ("x", None):
        status, body = _search(conn, score_index, {"min_score": min_score})
        assert status == 400, body
    status, body = _request(conn, "POST", f"/{score_index}/_count?min_score=x")
    assert status == 400, body
    status, body = _request(conn, "POST", f"/{score_index}/_count",
                            {"min_score": 1})
    assert status == 400, body


# what Elasticsearch 9.6.0 answers
LUCENE = [
    ({"query_string": {"query": "fox dog", "default_field": "t"}},
     {"1": 0.6407243, "2": 0.6407243, "3": 0.6407243, "5": 0.9186288}),
    ({"query_string": {"query": "t:quick AND NOT dog"}},
     {"1": 0.6407243}),
    ({"query_string": {"query": "quick OR lazy AND dog",
                       "default_field": "t"}},
     {"3": 1.7536404}),
    ({"query_string": {"query": "(quick lazy) && dog^2",
                       "default_field": "t"}},
     {"2": 2.1837704, "3": 2.3943648}),
    ({"query_string": {"query": "+brown -lazy", "default_field": "t"}},
     {"1": 0.6407243}),
    ({"query_string": {"query": "brown fox",
                       "default_field": "t",
                       "default_operator": "AND"}},
     {"1": 1.2814486}),
    ({"query_string": {"query": "NOT dog", "default_field": "t"}},
     {"1": 0.0, "4": 0.0, "5": 0.0}),
    ({"query_string": {"query": '"brown fox"^3 lazy',
                       "default_field": "t"}},
     {"1": 3.8443465, "3": 1.1129161}),
    ({"query_string": {"query": "qu?ck br*", "default_field": "t"}},
     {"1": 2.0, "2": 1.0, "3": 1.0}),
    ({"query_string": {"query": "QUI*", "default_field": "t"}},
     {"1": 1.0, "2": 1.0}),
    ({"query_string": {"query": "/f.x/ OR qiuck~1", "default_field": "t"}},
     {"1": 1.5125794, "2": 0.7218575, "5": 1.0}),
    ({"query_string": {"query": "t:(+dog quick)"}},
     {"2": 1.5430461, "3": 0.6407243}),
    ({"query_string": {"query": "n:[2 TO 4}"}},
     {"2": 1.0, "3": 1.0}),
    ({"query_string": {"query": "n:>=3 OR k:a"}},
     {"1": 0.6931471, "3": 1.6931472, "4": 1.0}),
    ({"query_string": {"query": "k:[b TO *]"}},
     {"2": 1.0, "4": 1.0}),
    ({"query_string": {"query": "b:true OR n:3"}},
     {"3": 1.0, "1": 0.69315}),
    ({"query_string": {"query": "_exists_:u"}},
     {"1": 1.0, "3": 1.0, "4": 1.0}),
    ({"query_string": {"query": "u:*"}},
     {"1": 1.0, "3": 1.0, "4": 1.0}),
    ({"query_string": {"query": "*:*"}},
     {"1": 1.0, "2": 1.0, "3": 1.0, "4": 1.0, "5": 1.0}),
    ({"query_string": {"query": "*:* -n:3"}},
     {"1": 1.0, "2": 1.0, "4": 1.0, "5": 1.0}),
    ({"query_string": {"query": "fox red", "fields": ["t", "u^2"]}},
     {"1": 1.0470967, "3": 2.4089298, "5": 0.9186288}),
    ({"query_string": {"query": "fox",
                       "fields": ["t", "u^2"],
                       "type": "most_fields"}},
     {"1": 0.6407243, "3": 1.6285465, "5": 0.9186288}),
    ({"query_string": {"query": "fox"}},
     {"1": 0.6407243, "3": 0.81427324, "5": 0.9186288}),
    ({"query_string": {"query": "3"}},
     {"3": 1.0}),
    ({"query_string": {"query": "n:x",
                       "default_field": "t",
                       "lenient": True}},
     {}),
    ({"query_string": {"query": "quick brown dog",
                       "default_field": "t",
                       "minimum_should_match": 2}},
     {"1": 1.2814486, "2": 1.5430461, "3": 1.2814486}),
    ({"query_string": {"query": "QUICK-br*",
                       "default_field": "t",
                       "analyze_wildcard": True}},
     {"1": 1.6407243, "2": 0.9023218, "3": 1.0}),
    ({"query_string": {"query": "zz:fox"}},
     {}),
    ({"query_string": {"query": "", "default_field": "t"}},
     {}),
    ({"query_string": {"query": "t:\\(fox\\)"}},
     {"1": 0.6407243, "5": 0.9186288}),
    ({"query_string": {"query": "t:{dog TO lazy]"}},
     {"1": 1.0, "3": 1.0, "5": 1.0}),
    ({"query_string": {"query": "fox dog",
                       "default_field": "t",
                       "boost": 2}},
     {"1": 1.2814486, "2": 1.2814486, "3": 1.2814486, "5": 1.8372576}),
    ({"query_string": {"query": "_id:(1 3)"}},
     {}),
]

SIMPLE = [
    ({"simple_query_string": {"query": "fox dog", "fields": ["t"]}},
     {"1": 0.6407243, "2": 0.6407243, "3": 0.6407243, "5": 0.9186288}),
    ({"simple_query_string": {"query": "quick + brown | lazy",
                              "fields": ["t"]}},
     {"1": 1.2814486, "3": 1.1129161}),
    ({"simple_query_string": {"query": "quick + -dog", "fields": ["t"]}},
     {"1": 1.6407243}),
    ({"simple_query_string": {"query": "-dog", "fields": ["t"]}},
     {"1": 1.0, "4": 1.0, "5": 1.0}),
    ({"simple_query_string": {"query": '"brown fox"', "fields": ["t"]}},
     {"1": 1.2814486}),
    ({"simple_query_string": {"query": "br* + (fox | lazy)",
                              "fields": ["t"]}},
     {"1": 1.6407243, "3": 2.112916}),
    ({"simple_query_string": {"query": "qiuck~1", "fields": ["t"]}},
     {"1": 0.5125795, "2": 0.7218575}),
    ({"simple_query_string": {"query": "fox red", "fields": ["t", "u^2"]}},
     {"1": 1.687821, "3": 2.4089298, "5": 0.9186288}),
    ({"simple_query_string": {"query": "fox"}},
     {"1": 0.6407243, "3": 0.81427324, "5": 0.9186288}),
    ({"simple_query_string": {"query": "*", "fields": ["t"]}},
     {"1": 1.0, "2": 1.0, "3": 1.0, "4": 1.0, "5": 1.0}),
    ({"simple_query_string": {"query": "fox +", "fields": ["t"]}},
     {"1": 0.6407243, "5": 0.9186288}),
    ({"simple_query_string": {"query": '(fox "', "fields": ["t"]}},
     {"1": 0.6407243, "5": 0.9186288}),
    ({"simple_query_string": {"query": "brown fox",
                              "fields": ["t"],
                              "default_operator": "and"}},
     {"1": 1.2814486}),
    ({"simple_query_string": {"query": "quick brown dog",
                              "fields": ["t"],
                              "minimum_should_match": 2}},
     {"1": 1.2814486, "2": 1.5430461, "3": 1.2814486}),
    ({"simple_query_string": {"query": "fox -dog",
                              "fields": ["t"],
                              "flags": "OR|WHITESPACE"}},
     {"1": 0.6407243, "2": 0.6407243, "3": 0.6407243, "5": 0.9186288}),
    ({"simple_query_string": {"query": "fo\\*", "fields": ["t"]}},
     {}),
    ({"simple_query_string": {"query": "...", "fields": ["t"]}},
     {}),
]


@pytest.mark.parametrize("query, expected", LUCENE + SIMPLE)
def test_query_strings(conn, score_index, query, expected):
    status, body = _search(conn, score_index, {"query": query})
    assert status == 200, body
    assert {h["_id"]: h["_score"] for h in body["hits"]["hits"]} == (
        pytest.approx(expected, rel=2e-5))
    status, body = _request(conn, "POST", f"/{score_index}/_count",
                            {"query": query})
    assert (status, body["count"]) == (200, len(expected))


@pytest.mark.parametrize("text", [
    "fox AND", "AND fox", "(fox", "fox)", "()", '"fox', "t:", ":fox", "fox^x",
    "fox^2^3", "fox~0.5", "/fox", "n:[1 TO", "n:[1 2]", "fox\\", "\\u00zz",
    "n:x", "n:3~", "n:fo*", "n:[a TO b]", "fox OR OR dog",
    # not supported
    "/a&b/", "_source:x",
    "(" * 300 + "fox" + ")" * 300,
])
def test_query_string_refuses(conn, score_index, text):
    status, body = _search(conn, score_index, {
        "query": {"query_string": {"query": text, "default_field": "t"}}})
    assert status == 400, body


@pytest.mark.parametrize("query", [
    {"query_string": {"default_field": "t"}},
    {"query_string": "fox"},
    {"query_string": {"query": "fox", "x": 1}},
    {"query_string": {"query": "fox", "type": "cross_fields"}},
    {"query_string": {"query": "fox", "default_operator": "xor"}},
    {"query_string": {"query": "fox", "fields": ["t"], "default_field": "u"}},
    {"query_string": {"query": "*ox", "allow_leading_wildcard": False}},
    {"simple_query_string": {"fields": ["t"]}},
    {"simple_query_string": {"query": "fox", "flags": "x"}},
    {"simple_query_string": {"query": "fox", "analyzer": "standard"}},
])
def test_query_string_parameters_refuse(conn, score_index, query):
    status, body = _search(conn, score_index, {"query": query})
    assert status == 400, body


def test_query_string_dates(conn, index):
    properties = {"d": {"type": "date"}, "t": {"type": "text"}}
    _request(conn, "DELETE", f"/{index}")
    status, body = _request(conn, "PUT", f"/{index}",
                            {"mappings": {"properties": properties}})
    assert status == 200, body
    _request(conn, "PUT", f"/{index}/_doc/1?refresh=true",
             {"d": "2026-03-04T05:06:07Z", "t": "nowhere"})
    for text, status, count in (
            ("d:2026-03-04", 200, 1), ("d:[2026-03 TO 2026-04}", 200, 1),
            ("d:<2026-03-04", 200, 0), ("nowhere", 200, 1),
            ("d:[* TO now-1d]", 200, 1), ("d:now-1x", 400, None), ("d:nowhere", 400, None),
            ('d:"2026-03-03||+1d/d"', 200, 1)):
        query = {"query_string": {"query": text}}
        if status == 400:
            query["query_string"]["lenient"] = False
        got, body = _request(conn, "POST", f"/{index}/_count", {"query": query})
        assert (got, body.get("count")) == (status, count), (text, body)


@pytest.mark.parametrize("url, expected", [
    ("q=t:fox", "15"),
    ("q=fox%20dog&df=t", "1235"),
    ("q=quick%20dog&df=t&default_operator=AND", "2"),
    ("q=n:x&df=t&lenient=true", ""),
    ("q=n:x", ""),
    ("q=QUICK-br*&df=t&analyze_wildcard=true", "123"),
    ("q=", ""),
])
def test_url_query(conn, score_index, url, expected):
    status, body = _request(conn, "GET", f"/{score_index}/_search?{url}")
    assert status == 200, body
    assert "".join(sorted(h["_id"] for h in body["hits"]["hits"])) == expected
    status, body = _request(conn, "GET", f"/{score_index}/_count?{url}")
    assert (status, body["count"]) == (200, len(expected))


@pytest.mark.parametrize("url", [
    "df=t", "default_operator=AND", "lenient=true", "analyze_wildcard=true",
    "q=fox%20AND", "q=n:x&df=t", "q=fox&default_operator=x", "q=fox&lenient=x",
    "q=fox&analyzer=standard",
])
def test_url_query_refuses(conn, score_index, url):
    for path in ("_search", "_count", "_delete_by_query", "_explain/1"):
        status, body = _request(conn, "POST", f"/{score_index}/{path}?{url}")
        assert status == 400, (path, body)


def test_url_query_and_body(conn, score_index):
    dog = {"query": {"match": {"t": "dog"}}}
    status, body = _request(
        conn, "POST", f"/{score_index}/_search?q=t:fox&size=1&scroll=10s", dog)
    assert status == 200, body
    assert [h["_id"] for h in body["hits"]["hits"]] == ["1"]
    status, body = _request(conn, "POST", "/_search/scroll", {
        "scroll": "10s", "scroll_id": body["_scroll_id"]})
    assert [h["_id"] for h in body["hits"]["hits"]] == ["5"]
    status, body = _request(conn, "POST", f"/{score_index}/_count?q=t:fox", dog)
    assert status == 400, body
    status, body = _request(conn, "GET", f"/{score_index}/_explain/1?q=t:fox")
    assert (status, body["matched"]) == (200, True)


def test_delete_by_url_query(conn, index):
    for key, year in (("1", 1), ("2", 2), ("3", 3)):
        _request(conn, "PUT", f"/{index}/_doc/{key}?refresh=true", {"year": year})
    status, body = _delete_by_query(conn, index, None, "?q=year:%3E1&refresh=true")
    assert (status, body["deleted"]) == (200, 2)
    assert _request(conn, "GET", f"/{index}/_count")[1]["count"] == 1


REGEXP_VALUES = ["a", "A", "b", "k", "K", "\u212a", "\u00e9", "\u00c9", "", "a\nb", "a b", "a-b", "a&b", "a|b", "\\", "0", "_", "aa", "ab]", "*a"]

# what Elasticsearch 9.6.0 answers
REGEXPS = [
    ("a.b", {}, ["a\nb", "a b", "a-b", "a&b", "a|b"]),
    ("a@", {}, ["a", "a\nb", "a b", "a-b", "a&b", "a|b", "aa", "ab]"]),
    ("a@", {"flags": "NONE"}, []),
    ("a&b", {"flags": "NONE"}, ["a&b"]),
    ("a\\&b", {}, ["a&b"]),
    ("k", {"case_insensitive": True}, ["k", "K", "\u212a"]),
    ("[a-z]", {"case_insensitive": True}, ["a", "b", "k"]),
    ("[\u00e9b]", {"case_insensitive": True}, ["b", "\u00e9", "\u00c9"]),
    ("\\w", {}, ["a", "A", "b", "k", "K", "0", "_"]),
    ("[^\\w]", {}, ["\u212a", "\u00e9", "\u00c9", "\\"]),
    ("\\D", {}, ["a", "A", "b", "k", "K", "\u212a", "\u00e9", "\u00c9", "\\", "_"]),
    ("a\\sb", {}, ["a\nb", "a b"]),
    ("\"a|b\"", {}, ["a|b"]),
    ("*a", {}, ["*a"]),
    ("a{2}|b", {}, ["b", "aa"]),
    ("a{1,}", {}, ["a", "aa"]),
    ("(a|b)*", {}, ["a", "b", "", "aa"]),
    ("()", {}, [""]),
    ("", {}, [""]),
    ("^a$", {}, []),
    ("(?i)a", {}, []),
    ("ab]", {}, ["ab]"]),
    ("[]b]b?", {}, ["b"]),
]


def test_regexp_values(conn, index):
    payload = "".join(
        json.dumps({"index": {"_id": str(key)}}) + "\n"
        + json.dumps({"author": value}) + "\n"
        for key, value in enumerate(REGEXP_VALUES))
    status, body = _bulk(conn, index, payload, refresh=True)
    assert status == 200 and not body["errors"], body
    for pattern, options, expected in REGEXPS:
        status, body = _search(conn, index, {"size": 100, "query": {
            "regexp": {"author": {"value": pattern, **options}}}})
        assert status == 200, (pattern, body)
        found = sorted(int(hit["_id"]) for hit in body["hits"]["hits"])
        assert [REGEXP_VALUES[key] for key in found] == expected, pattern


def test_fuzzy_expansions(conn, index):
    """The closest terms of the whole index count, whichever refresh wrote
    them, and equally close ones in their order."""
    words = [f"ab{chr(97 + i)}{chr(97 + j)}" for i in range(8) for j in range(8)]
    for part in range(4):
        payload = "".join(
            json.dumps({"index": {"_id": word}}) + "\n"
            + json.dumps({"title": word}) + "\n" for word in words[part::4])
        status, body = _bulk(conn, index, payload, refresh=True)
        assert status == 200 and not body["errors"], body
    near = sorted(words, key=lambda word: (
        (word[2] != "a") + (word[3] != "a"), word))
    for limit in (1, 5, 30, None):
        clause = {"value": "abaa", "fuzziness": 2}
        if limit is not None:
            clause["max_expansions"] = limit
        query = {"fuzzy": {"title": clause}}
        status, body = _search(conn, index, {"size": 100, "query": query})
        assert status == 200, body
        assert ({hit["_id"] for hit in body["hits"]["hits"]}
                == set(near[:limit or 50])), limit
        status, body = _request(conn, "POST", f"/{index}/_count",
                                {"query": query})
        assert body["count"] == (limit or 50)

    status, body = _request(conn, "POST", f"/{index}/_search?scroll=1m&size=20",
                            {"query": query})
    seen = []
    while body["hits"]["hits"]:
        seen += [hit["_id"] for hit in body["hits"]["hits"]]
        status, body = _request(conn, "POST", "/_search/scroll",
                                {"scroll_id": body["_scroll_id"]})
        assert status == 200, body
    assert sorted(seen) == sorted(near[:50])

    status, body = _request(
        conn, "POST", f"/{index}/_delete_by_query?refresh=true",
        {"query": query})
    assert (status, body["deleted"]) == (200, 50)


# --- _source filtering -------------------------------------------------------


SOURCE_TEXT = ('{"a":1.50,"o":{"b":12345678901234567890,"c":[{"d":1},{"e":2},3],'
               '"x":{}},"p.q":"\\u00e9","tags":["x",{"b":[]}]}')

SOURCE_FILTERS = [
    ("true", SOURCE_TEXT),
    ("[]", SOURCE_TEXT),
    ('"a"', '{"a":1.50}'),
    ('["a","p.q"]', '{"a":1.50,"p.q":"\\u00e9"}'),
    ('["o.b"]', '{"o":{"b":12345678901234567890}}'),
    ('["o.c.d"]', '{"o":{"c":[{"d":1}]}}'),
    ('["*.b"]', '{"o":{"b":12345678901234567890},"tags":[{"b":[]}]}'),
    ('["p"]', '{"p.q":"\\u00e9"}'),
    ('["nope"]', "{}"),
    ('{"includes":["o"],"excludes":["*.c"]}',
     '{"o":{"b":12345678901234567890,"x":{}}}'),
    ('{"excludes":["o.*","tags"]}', '{"a":1.50,"o":{},"p.q":"\\u00e9"}'),
    ('{"include":"a","exclude":"a"}', "{}"),
    ('"*c"', "{}"),
    ('"**.d"', '{"o":{"c":[{"d":1}]}}'),
    ('"p.*"', '{"p.q":"\\u00e9"}'),
    ('{"includes":"o","excludes":"o.c.d"}',
     '{"o":{"b":12345678901234567890,"c":[{"e":2},3],"x":{}}}'),
    ('{"excludes":["a","o.b","o.c","o.x","p","tags.b"]}', '{"tags":["x"]}'),
]


def _raw(conn, method, path, body=None):
    conn.request(method, path, body=body,
                 headers={"Content-Type": "application/json"})
    response = conn.getresponse()
    return response.status, response.read().decode()


@pytest.fixture()
def nested_source(conn, index):
    assert _request(conn, "PUT", f"/{index}/_mapping", {"dynamic": False})[0] == 200
    status, body = _raw(conn, "PUT", f"/{index}/_doc/1?refresh=true", SOURCE_TEXT)
    assert status == 201, body
    return index


@pytest.mark.parametrize("source, expected", SOURCE_FILTERS)
def test_source_filter(conn, nested_source, source, expected):
    status, raw = _raw(conn, "POST", f"/{nested_source}/_search",
                       '{"_source":%s}' % source)
    assert status == 200, raw
    assert f'"_source":{expected}}}' in raw
    status, raw = _raw(conn, "POST", f"/{nested_source}/_search?scroll=1m&size=1",
                       '{"_source":%s}' % source)
    assert status == 200, raw
    assert f'"_source":{expected}}}' in raw


def test_source_filter_in_scroll_pages(conn, corpus):
    status, body = _request(conn, "POST", f"/{corpus}/_search?scroll=1m&size=1",
                            {"_source": {"excludes": ["title", "p*"]}})
    for _ in range(2):
        assert set(body["hits"]["hits"][0]["_source"]) <= {"author", "year",
                                                           "rating"}
        status, body = _request(conn, "POST", "/_search/scroll",
                                {"scroll_id": body["_scroll_id"]})
        assert status == 200, body
    status, body = _request(conn, "POST", f"/{corpus}/_search?scroll=1m&size=1",
                            {"_source": False})
    status, body = _request(conn, "POST", "/_search/scroll",
                            {"scroll_id": body["_scroll_id"]})
    assert "_source" not in body["hits"]["hits"][0]


@pytest.mark.parametrize("params, expected", [
    ("", SOURCE_TEXT),
    ("_source=true", SOURCE_TEXT),
    ("_source=a,%20p.q", '{"a":1.50,"p.q":"\\u00e9"}'),
    ("_source_includes=o.b", '{"o":{"b":12345678901234567890}}'),
    ("_source=a&_source_includes=o.b", '{"o":{"b":12345678901234567890}}'),
    ("_source_excludes=o,tags,p*", '{"a":1.50}'),
    ("_source=a,o.b&_source_excludes=a", '{"o":{"b":12345678901234567890}}'),
    ("_source=false", None),
    ("_source=false&_source_includes=a", None),
])
def test_source_filter_in_url(conn, nested_source, params, expected):
    index = nested_source
    paths = [("GET", f"/{index}/_doc/1?{params}", None),
             ("POST", f"/{index}/_search?{params}", None),
             ("POST", f"/{index}/_mget?{params}", '{"ids":["1"]}')]
    if params:
        paths.append(("POST", f"/{index}/_search?{params}", '{"_source":"tags"}'))
    for method, path, body in paths:
        status, raw = _raw(conn, method, path, body)
        assert status == 200, raw
        if expected is None:
            assert "_source" not in raw
        else:
            assert f'"_source":{expected}}}' in raw, path
    status, raw = _raw(conn, "GET", f"/{index}/_source/1?{params}")
    if expected is None:
        assert status == 400
        assert "fetching source can not be disabled" in raw
    else:
        assert (status, raw) == (200, expected)


@pytest.mark.parametrize("source", [
    None, 1, [1], [None], [["a"]], {"fields": ["a"]}, {"includes": None},
    {"includes": 1}, {"excludes": {"a": 1}},
])
def test_source_filter_refuses(conn, corpus, source):
    status, body = _search(conn, corpus, {"_source": source})
    assert status == 400, body


# --- search_after ------------------------------------------------------------


def _walk(conn, index, body):
    hits, cursor = [], {}
    while True:
        status, page = _search(conn, index, {**body, **cursor})
        assert status == 200, page
        assert page["hits"]["total"]["value"] == 24
        if not page["hits"]["hits"]:
            return hits
        hits += page["hits"]["hits"]
        assert len(hits) <= 24
        cursor = {"search_after": hits[-1]["sort"]}


@pytest.fixture()
def pages(conn, typed):
    values = {"i": [3, -1], "l": [9007199254740993, 2], "f": [0.1, 2.5],
              "d": [0.1, 1e300], "b": [True, False], "k": ["", "x"],
              "t": ["2026-09-01T00:00:00.123456Z",
                    "2026-09-01T00:00:00.123789Z"]}
    docs = [{name: options[n % 3] for name, options in values.items()
             if n % 3 < 2} | ({} if n % 4 else {"k": f"k{n}"})
            for n in range(24)]
    payload = "".join(
        json.dumps({"index": {"_id": f"{n + 1:02}"}}) + "\n" + json.dumps(doc)
        + "\n" for n, doc in enumerate(docs))
    for key in ("1", "2"):
        _request(conn, "DELETE", f"/{typed}/_doc/{key}")
    status, body = _bulk(conn, typed, payload, refresh=True)
    assert status == 200 and not body["errors"], body
    return typed


@pytest.mark.parametrize("field", ["i", "l", "f", "d", "b", "k", "t"])
@pytest.mark.parametrize("order, last", product(("asc", "desc"), repeat=2))
def test_search_after_visits_everything(conn, pages, field, order, last):
    sort = [{field: order}, {"_id": last}]
    status, body = _search(conn, pages, {"sort": sort, "size": 100})
    assert status == 200, body
    for size in (1, 5):
        hits = _walk(conn, pages, {"sort": sort, "size": size})
        assert hits == body["hits"]["hits"]


def test_search_after_starts_behind_ties(conn, pages):
    hits = _walk(conn, pages, {"sort": [{"b": "desc"}], "size": 1})
    assert [hit["sort"] for hit in hits] == [[1], [0], [-(2 ** 63)]]


@pytest.mark.parametrize("field, value, expected", [
    ("i", 0, 3), ("i", "0", 3), ("i", 2147483647, None),
    ("b", False, 1), ("b", "false", 1), ("b", 0, 1),
    ("t", "2026-09-01T00:00:00.122Z", 1788220800123),
    ("t", "2026-09-01", 1788220800123),
    ("t", 1788220800122, 1788220800123),
    ("f", 0.1, 2.5), ("d", "0.1", 1e300), ("d", "Infinity", None),
    ("k", "a", "k0"), ("k", None, None),
])
def test_search_after_values(conn, pages, field, value, expected):
    status, body = _search(conn, pages, {
        "sort": [field], "search_after": [value], "size": 1})
    assert status == 200, body
    hits = body["hits"]["hits"]
    assert (hits[0]["sort"][0] if hits else None) == expected


def test_search_after_with_query_and_aggs(conn, corpus):
    status, body = _search(conn, corpus, {
        "query": {"match": {"title": "quick"}}, "sort": ["year"],
        "search_after": [1900],
        "aggs": {"n": {"value_count": {"field": "year"}}}})
    assert status == 200, body
    assert [hit["_id"] for hit in body["hits"]["hits"]] == ["3"]
    assert body["hits"]["total"]["value"] == 2
    assert body["aggregations"]["n"]["value"] == 2


@pytest.mark.parametrize("body", [
    {"search_after": [1]},
    {"sort": ["year"], "search_after": []},
    {"sort": ["year"], "search_after": 1},
    {"sort": ["year"], "search_after": [1, 2]},
    {"sort": ["year"], "search_after": [None]},
    {"sort": ["year"], "search_after": [[1]]},
    {"sort": ["year"], "search_after": [1.5]},
    {"sort": ["year"], "search_after": ["x"]},
    {"sort": ["published"], "search_after": ["x"]},
    {"sort": ["year"], "search_after": [1], "from": 1},
    {"sort": ["title"], "search_after": ["a"]},
    {"sort": ["unmapped"], "search_after": ["a"]},
    {"sort": ["_score"], "search_after": [1.0]},
])
def test_search_after_refuses(conn, corpus, body):
    status, response = _search(conn, corpus, body)
    assert status == 400, response


def test_search_after_refuses_scroll(conn, corpus):
    status, body = _search(conn, corpus, {"sort": ["year"], "search_after": [1]},
                           "?scroll=1m")
    assert status == 400, body
    assert "scroll context" in body["error"]["reason"]


# --- missing, unmapped_type and mode in a sort --------------------------------


LONG_MAX, LONG_MIN = 2 ** 63 - 1, -(2 ** 63)


@pytest.mark.parametrize("field, options, expected", [
    ("i", {"missing": "_last"}, 2147483647),
    ("i", {"missing": "_first"}, -2147483648),
    ("i", {"missing": "_first", "order": "desc"}, 2147483647),
    ("i", {"missing": None}, 2147483647),
    ("i", {"missing": 6}, 6), ("i", {"missing": "6"}, 6), ("i", {"missing": 6.7}, 6),
    ("l", {"missing": "_first"}, LONG_MIN), ("l", {"missing": -1}, -1),
    ("f", {"missing": "_first"}, "-Infinity"), ("d", {"missing": 0.25}, 0.25),
    ("b", {"missing": "_first"}, LONG_MIN), ("b", {"missing": 1}, 1),
    ("k", {"missing": "_first"}, None), ("k", {"missing": "it's"}, "it's"),
    ("t", {"missing": "_first"}, LONG_MIN),
    ("t", {"missing": 1578268800000}, 1578268800000),
    ("t", {"missing": 1578268800000, "format": "yyyy-MM-dd"}, "2020-01-06"),
])
def test_sort_missing(conn, pages, field, options, expected):
    sort = [{field: options}, "_id"]
    status, body = _search(conn, pages, {"sort": sort, "size": 100})
    assert status == 200, body
    hits = body["hits"]["hits"]
    without = [hit for hit in hits if field not in hit["_source"]]
    assert without and all(hit["sort"][0] == expected for hit in without)
    if options.get("missing") == "_first":
        assert hits[:len(without)] == without
    elif isinstance(expected, (int, float)) and "format" not in options:
        values = [hit["sort"][0] for hit in hits]
        assert values == sorted(values, reverse=options.get("order") == "desc")
    for size in (1, 5) if "format" not in options else ():
        assert _walk(conn, pages, {"sort": sort, "size": size}) == hits


@pytest.mark.parametrize("type, first, last", [
    ("long", LONG_MIN, LONG_MAX), ("integer", -2147483648, 2147483647),
    ("double", "-Infinity", "Infinity"), ("keyword", None, None),
    ("date", LONG_MIN, LONG_MAX), ("boolean", LONG_MIN, LONG_MAX), ("ip", None, None),
])
def test_sort_unmapped_type(conn, pages, type, first, last):
    for missing, expected in (("_first", first), ("_last", last)):
        sort = [{"nope": {"unmapped_type": type, "missing": missing}}, "_id"]
        status, body = _search(conn, pages, {"sort": sort, "size": 100})
        assert status == 200, body
        hits = body["hits"]["hits"]
        assert [hit["sort"] for hit in hits] == [[expected, f"{n:02}"] for n in range(1, 25)]
        assert _walk(conn, pages, {"sort": sort, "size": 7}) == hits


def test_sort_unmapped_type_across_indices(conn, fresh_indices):
    one, two = fresh_indices("sort_mapped"), fresh_indices("sort_unmapped")
    for name, properties in ((one, {"n": {"type": "long"}, "o": {"type": "long"}}), (two, {"o": {"type": "long"}})):
        assert _request(conn, "PUT", f"/{name}", {"mappings": {"properties": properties}})[0] == 200
    _write(conn, one, [{"n": 5, "o": 1}, {"o": 2}])
    _write(conn, two, [{"o": 3}])
    both = f"{one},{two}"

    def sorts(options):
        status, body = _search(conn, both, {"sort": [{"n": options}, "o"]})
        assert status == 200, body
        return [hit["sort"] for hit in body["hits"]["hits"]]

    assert sorts({"unmapped_type": "long"}) == [[5, 1], [LONG_MAX, 2], [LONG_MAX, 3]]
    assert sorts({"unmapped_type": "long", "missing": "_first"}) == [[LONG_MIN, 2], [LONG_MIN, 3], [5, 1]]
    assert sorts({"unmapped_type": "long", "missing": 4}) == [[4, 2], [4, 3], [5, 1]]
    status, body = _search(conn, both, {"sort": ["n"]})
    assert status == 400 and body["error"]["type"] == "query_shard_exception", body


@pytest.mark.parametrize("field, mode", [
    ("i", "min"), ("i", "max"), ("k", "MIN"), ("i", "avg"), ("d", "sum"), ("t", "median"),
])
def test_sort_mode_of_single_values(conn, pages, field, mode):
    plain = _search(conn, pages, {"sort": [field, "_id"], "size": 100})[1]["hits"]
    assert _search(conn, pages, {"sort": [{field: {"mode": mode}}, "_id"], "size": 100})[1]["hits"] == plain


@pytest.mark.parametrize("field, options, type", [
    ("i", {"missing": "x"}, "number_format_exception"),
    ("i", {"missing": "6.7"}, "number_format_exception"),
    ("i", {"missing": 2 ** 40}, "illegal_argument_exception"),
    ("l", {"missing": 1e30}, "illegal_argument_exception"),
    ("i", {"missing": [1]}, None),
    ("b", {"missing": 5}, "illegal_argument_exception"),
    ("t", {"missing": "2020-01-01"}, "number_format_exception"),
    ("k", {"mode": "avg"}, "query_shard_exception"),
    ("i", {"mode": "zzz"}, None),
    ("nope", {"missing": "_first"}, "query_shard_exception"),
    ("nope", {"unmapped_type": "zz"}, None),
    ("nope", {"unmapped_type": "text"}, None),
    ("i", {"numeric_type": "double"}, None),
    ("_score", {"missing": "_first"}, "x_content_parse_exception"),
])
def test_sort_options_refuse(conn, pages, field, options, type):
    status, body = _search(conn, pages, {"sort": [{field: options}]})
    assert status == 400, body
    assert type is None or body["error"]["type"] == type, body


# --- collapse ----------------------------------------------------------------


@pytest.fixture()
def grouped(conn, fresh_indices):
    index = fresh_indices("collapse")
    assert _request(conn, "PUT", f"/{index}", {"mappings": {"properties": {
        "t": {"type": "text"}, "k": {"type": "keyword", "ignore_above": 5}, "n": {"type": "long"},
        "o": {"type": "integer"}, "f": {"type": "float"}, "d": {"type": "date"},
        "a": {"type": "alias", "path": "k"},
    }}})[0] == 200
    _write(conn, index, [
        {"t": "fox", "k": "a", "n": 1, "o": 5, "f": 0.1},
        {"t": "fox fox", "k": "a", "n": 1, "o": 3, "f": 0.1},
        {"t": "fox dog cat bird", "k": "b", "n": 2, "o": 4, "f": 2.5},
        {"t": "dog", "k": "b", "n": 2, "o": 9},
        {"t": "fox dog", "o": 1},
        {"t": "fox", "k": "toolong", "n": 1, "o": 2},
    ])
    return index


def _collapse(conn, index, field, body=None):
    status, answer = _search(conn, index, {"collapse": {"field": field}, **(body or {})})
    assert status == 200, answer
    return answer["hits"]


def test_collapse(conn, grouped):
    hits = _collapse(conn, grouped, "k", {"sort": ["o"]})
    assert hits["total"] == {"value": 6, "relation": "eq"}
    assert [(hit["_id"], hit.get("fields"), hit["sort"]) for hit in hits["hits"]] == [
        ("4", None, [1]), ("1", {"k": ["a"]}, [3]), ("2", {"k": ["b"]}, [4])]
    hits = _collapse(conn, grouped, "k", {"sort": [{"o": "desc"}], "size": 1, "from": 1})
    assert [hit["_id"] for hit in hits["hits"]] == ["0"] and hits["total"]["value"] == 6
    assert [hit["_id"] for hit in _collapse(conn, grouped, "k")["hits"]] == ["0", "2", "4"]
    assert [hit["_id"] for hit in _collapse(conn, grouped, "k", {"sort": ["_doc"]})["hits"]] == ["0", "2", "4"]


def test_collapse_ranks_by_score(conn, grouped):
    query = {"match": {"t": "fox"}}
    plain = _search(conn, grouped, {"query": query})[1]["hits"]
    group = {"0": "a", "1": "a", "2": "b", "4": None, "5": None}
    best, seen = [], set()
    for hit in plain["hits"]:
        if group[hit["_id"]] not in seen:
            seen.add(group[hit["_id"]])
            best.append((hit["_id"], hit["_score"]))
    for extra in ({}, {"explain": True}):
        hits = _collapse(conn, grouped, "k", {"query": query, **extra})
        assert [(hit["_id"], hit["_score"]) for hit in hits["hits"]] == best
        assert hits["max_score"] == plain["max_score"] and hits["total"] == plain["total"]
        assert all("_explanation" in hit for hit in hits["hits"]) == bool(extra)
    pages = [_collapse(conn, grouped, "k", {"query": query, "size": 1, "from": i})["hits"] for i in range(4)]
    assert [hit["_id"] for page in pages for hit in page] == [id for id, _ in best]


@pytest.mark.parametrize("field, expected", [
    ("n", [("0", [1]), ("2", [2]), ("4", None)]), ("f", [("0", [0.10000000149011612]), ("2", [2.5]), ("3", None)]),
    ("a", [("0", ["a"]), ("2", ["b"]), ("4", None)])])
def test_collapse_fields(conn, grouped, field, expected):
    hits = _collapse(conn, grouped, field, {"sort": ["_doc", "o"]})["hits"]
    assert [(hit["_id"], hit.get("fields", {}).get(field)) for hit in hits] == expected


def test_collapse_with_the_rest(conn, grouped):
    hits = _collapse(conn, grouped, "k", {"sort": ["o"], "fields": ["n"], "size": 2})["hits"]
    assert [hit.get("fields") for hit in hits] == [None, {"k": ["a"], "n": [1]}]
    status, body = _search(conn, grouped, {
        "collapse": {"field": "k"}, "size": 0, "aggs": {"n": {"value_count": {"field": "o"}}}})
    assert status == 200 and body["hits"]["total"]["value"] == 6 and body["aggregations"]["n"]["value"] == 6
    walked, cursor = [], {}
    while hits := _collapse(conn, grouped, "k", {"sort": ["k"], "size": 1, **cursor})["hits"]:
        walked += [hit["sort"][0] for hit in hits]
        cursor = {"search_after": hits[-1]["sort"]}
        assert len(walked) < 5
    assert walked == ["a", "b", None]


def test_collapse_across_indices(conn, grouped, fresh_indices):
    other, unmapped = fresh_indices("collapse_other"), fresh_indices("collapse_unmapped")
    assert _request(conn, "PUT", f"/{other}", {"mappings": {"properties": {
        "t": {"type": "text"}, "k": {"type": "keyword"}, "n": {"type": "integer"}, "o": {"type": "integer"}}}})[0] == 200
    assert _request(conn, "PUT", f"/{unmapped}", {"mappings": {"properties": {"o": {"type": "integer"}}}})[0] == 200
    _write(conn, other, [{"t": "fox", "k": "a", "n": 1, "o": 0}, {"t": "fox", "k": "c", "n": 3, "o": 6}])
    both = f"{grouped},{other}"

    def found(field, body):
        hits = _collapse(conn, both, field, body)
        assert hits["total"]["value"] == 8
        return [(hit["_index"] == other, hit["_id"]) for hit in hits["hits"]]

    assert found("k", {"sort": ["o"]}) == [(True, "0"), (False, "4"), (False, "2"), (True, "1")]
    assert found("n", {"sort": ["o"]}) == [(True, "0"), (False, "4"), (False, "2"), (True, "1")]
    assert found("k", {}) == [(False, "0"), (False, "2"), (False, "4"), (True, "1")]
    assert found("k", {"sort": ["o"], "size": 2, "from": 1}) == [(False, "4"), (False, "2")]
    pages = [_collapse(conn, both, "k", {"query": {"match": {"t": "fox"}}, "size": 1, "from": i})["hits"]
             for i in range(5)]
    assert sorted(hit.get("fields", {}).get("k", [""])[0] for page in pages for hit in page) == ["", "a", "b", "c"]
    status, body = _search(conn, f"{grouped},{unmapped}", {"collapse": {"field": "k"}})
    assert status == 400 and "no mapping found for `k`" in body["error"]["reason"], body


@pytest.mark.parametrize("body, reason", [
    ({"collapse": {}}, "no collapse field specified"),
    ({"collapse": "k"}, None),
    ({"collapse": {"field": "k", "bogus": 1}}, "unknown field [bogus]"),
    ({"collapse": {"field": "k", "inner_hits": {"name": "x"}}}, "[inner_hits] is not supported"),
    ({"collapse": {"field": "nope"}}, "no mapping found for `nope`"),
    ({"collapse": {"field": "d"}}, "[d] of the type [date]"),
    ({"collapse": {"field": "t"}}, "[t] of the type [text]"),
    ({"collapse": {"field": "k"}, "sort": ["o"], "search_after": [1]}, "[search_after]"),
    ({"collapse": {"field": "k"}, "sort": ["k", "o"], "search_after": ["a", 1]}, "[search_after]"),
])
def test_collapse_refuses(conn, grouped, body, reason):
    status, answer = _search(conn, grouped, body)
    assert status == 400, answer
    assert reason is None or reason in answer["error"]["reason"], answer


def test_collapse_refuses_scroll(conn, grouped):
    status, body = _search(conn, grouped, {"collapse": {"field": "k"}}, "?scroll=1m")
    assert status == 400 and "scroll context" in body["error"]["reason"], body


# --- highlight ---------------------------------------------------------------


@pytest.fixture()
def marked(conn, fresh_indices):
    index = fresh_indices("highlight")
    assert _request(conn, "PUT", f"/{index}", {"settings": {"analysis": {"analyzer": {
        "folding": {"tokenizer": "standard", "filter": ["lowercase", "asciifolding"]}}}}, "mappings": {"properties": {
        "t": {"type": "text", "fields": {"raw": {"type": "keyword"}, "short": {"type": "keyword", "ignore_above": 20}}},
        "u": {"type": "text"}, "k": {"type": "keyword"}, "n": {"type": "long"},
        "e": {"type": "text", "analyzer": "folding"}, "a": {"type": "alias", "path": "t"},
    }}})[0] == 200
    _write(conn, index, [
        {"t": "The quick brown fox jumps over the lazy dog. A second sentence without it. Then the fox sleeps.",
         "u": "a fox elsewhere", "k": "fox", "n": 1, "e": "Un Caf\u00e9 noir"},
        {"t": "\u00c9t\u00e9 \U0001f600 <b>Fox</b> & \"dog\" caf\u00e9.", "k": "dog", "n": 2},
        {"t": "nothing to see here, move along", "u": "fox", "k": "food"},
    ])
    return index


def _marks(conn, index, query, highlight, **body):
    status, answer = _search(conn, index, {"query": query, "highlight": highlight, "sort": ["_doc"], "size": 100, **body})
    assert status == 200, answer
    return {hit["_id"]: hit["highlight"] for hit in answer["hits"]["hits"] if "highlight" in hit}


FIND_FOX = {"match": {"t": "fox"}}


@pytest.mark.parametrize("query, expected", [
    (FIND_FOX, "The quick brown *fox* jumps over the lazy dog. A second sentence without it. Then the *fox* sleeps."),
    ({"match": {"t": {"query": "FOX dog", "operator": "and"}}},
     "The quick brown *fox* jumps over the lazy *dog*. A second sentence without it. Then the *fox* sleeps."),
    ({"match_phrase": {"t": "quick brown"}},
     "The *quick brown* fox jumps over the lazy dog. A second sentence without it. Then the fox sleeps."),
    ({"prefix": {"t": "se"}},
     "The quick brown fox jumps over the lazy dog. A *second* *sentence* without it. Then the fox sleeps."),
    ({"wildcard": {"t": "l?zy"}},
     "The quick brown fox jumps over the *lazy* dog. A second sentence without it. Then the fox sleeps."),
    ({"regexp": {"t": "sleep."}},
     "The quick brown fox jumps over the lazy dog. A second sentence without it. Then the fox *sleeps*."),
    ({"fuzzy": {"t": "lasy"}},
     "The quick brown fox jumps over the *lazy* dog. A second sentence without it. Then the fox sleeps."),
    ({"terms": {"t": ["dog", "over"]}},
     "The quick brown fox jumps *over* the lazy *dog*. A second sentence without it. Then the fox sleeps."),
    ({"range": {"t": {"gte": "quick", "lt": "second"}}},
     "The *quick* brown fox jumps over the lazy dog. A second sentence without it. Then the fox sleeps."),
    ({"query_string": {"query": "t:lazy AND NOT t:nothing"}},
     "The quick brown fox jumps over the *lazy* dog. A second sentence without it. Then the fox sleeps."),
    ({"bool": {"must": [{"term": {"k": "fox"}}], "filter": [{"term": {"t": "second"}}], "must_not": [{"match": {"t": "see"}}]}},
     "The quick brown fox jumps over the lazy dog. A *second* sentence without it. Then the fox sleeps."),
])
def test_highlight_marks_what_matched(conn, marked, query, expected):
    options = {"pre_tags": ["*"], "post_tags": ["*"], "number_of_fragments": 0, "fields": {"t": {}}}
    assert _marks(conn, marked, query, options)["0"] == {"t": [expected]}


@pytest.mark.parametrize("options, expected", [
    ({}, ["The quick brown <em>fox</em> jumps over the lazy dog. A second sentence without it. Then the <em>fox</em> sleeps."]),
    ({"fragment_size": 20}, ["The quick brown <em>fox</em> jumps", "Then the <em>fox</em> sleeps."]),
    ({"fragment_size": 20, "number_of_fragments": 1}, ["Then the <em>fox</em> sleeps."]),
    ({"fragment_size": 0}, ["The quick brown <em>fox</em> jumps over the lazy dog.", "Then the <em>fox</em> sleeps."]),
    ({"fragment_size": "20", "order": "score"}, ["Then the <em>fox</em> sleeps.", "The quick brown <em>fox</em> jumps"]),
])
def test_highlight_fragments(conn, marked, options, expected):
    assert _marks(conn, marked, FIND_FOX, {**options, "fields": {"t": {}}})["0"] == {"t": expected}
    assert _marks(conn, marked, FIND_FOX, {"fields": [{"t": options}]})["0"] == {"t": expected}


def test_highlight_tags_and_encoder(conn, marked):
    text = "\u00c9t\u00e9 \U0001f600 <b>%s</b> & \"dog\" caf\u00e9."
    assert _marks(conn, marked, FIND_FOX, {"fields": {"t": {}}})["1"] == {"t": [text % "<em>Fox</em>"]}
    escaped = "\u00c9t\u00e9 \U0001f600 &lt;b&gt;%s&lt;&#x2F;b&gt; &amp; &quot;dog&quot; caf\u00e9."
    for options, tags in (
        ({"encoder": "html"}, "<em>Fox</em>"),
        ({"encoder": "html", "tags_schema": "styled"}, '<em class="hlt1">Fox</em>'),
        ({"encoder": "html", "pre_tags": "';--\"", "post_tags": ["$1", "x"]}, "';--\"Fox$1"),
    ):
        assert _marks(conn, marked, FIND_FOX, {**options, "fields": {"t": {}}})["1"] == {"t": [escaped % tags]}
    accent = {"match": {"t": "\u00e9t\u00e9 caf\u00e9"}}
    assert _marks(conn, marked, accent, {"fields": {"t": {}}})["1"] == {
        "t": ["<em>\u00c9t\u00e9</em> \U0001f600 <b>Fox</b> & \"dog\" <em>caf\u00e9</em>."]}
    assert _marks(conn, marked, accent, {"fields": {"t": {"fragment_size": 1, "number_of_fragments": 1}}})["1"] == {
        "t": ["<em>\u00c9t\u00e9</em>"]}


@pytest.mark.parametrize("query, expected", [
    ({"term": {"k": "fox"}}, {"0"}), ({"terms": {"k": ["fox", "dog"]}}, {"0", "1"}), ({"prefix": {"k": "fo"}}, {"0", "2"}),
    ({"wildcard": {"k": "*o*"}}, {"0", "1", "2"}), ({"regexp": {"k": "fo+."}}, {"0", "2"}), ({"fuzzy": {"k": "fix"}}, {"0"}),
    ({"range": {"k": {"gte": "e", "lt": "fop"}}}, {"2"}), ({"match": {"k": "fox"}}, {"0"}), ({"exists": {"field": "k"}}, set()),
])
def test_highlight_keyword(conn, marked, query, expected):
    values = {"0": "fox", "1": "dog", "2": "food"}
    assert _marks(conn, marked, query, {"fields": {"k": {}}}) == {
        id: {"k": [f"<em>{values[id]}</em>"]} for id in expected}


def test_highlight_fields(conn, marked):
    both = {"bool": {"should": [FIND_FOX, {"match": {"u": "fox"}}, {"term": {"n": 1}}, {"term": {"k": "fox"}}]}}
    found = _marks(conn, marked, both, {"fields": {"*": {"fragment_size": 10}}})
    assert set(found["0"]) == {"a", "t", "u", "k"} and found["2"] == {"u": ["<em>fox</em>"]}
    assert set(_marks(conn, marked, both, {"fields": {"u*": {}, "nope": {}, "n": {}}})["0"]) == {"u"}
    assert set(_marks(conn, marked, FIND_FOX, {"fields": {"a": {}, "u": {}}})["0"]) == {"a"}
    other = _marks(conn, marked, FIND_FOX, {"require_field_match": False, "fields": {"u": {}, "k": {}}})
    assert other == {"0": {"u": ["a <em>fox</em> elsewhere"]}}
    assert _marks(conn, marked, {"match": {"e": "cafe NOIR"}}, {"fields": {"e": {}}}) == {
        "0": {"e": ["Un <em>Caf\u00e9</em> <em>noir</em>"]}}
    raw = {"term": {"t.raw": "nothing to see here, move along"}}
    assert _marks(conn, marked, raw, {"fields": {"t.*": {}}}) == {
        "2": {"t.raw": ["<em>nothing to see here, move along</em>"]}}
    assert _marks(conn, marked, {"match_all": {}}, {"fields": {"t.short": {"no_match_size": 5}}}) == {}


def test_highlight_query_and_no_match(conn, marked):
    everything = {"match_all": {}}
    assert _marks(conn, marked, everything, {"fields": {"t": {}}}) == {}
    found = _marks(conn, marked, everything, {"highlight_query": {"match": {"t": "along"}}, "fields": {"t": {"no_match_size": 12}}})
    assert found == {"0": {"t": ["The quick brown"]}, "1": {"t": [found["1"]["t"][0]]},
                     "2": {"t": ["nothing to see here, move <em>along</em>"]}}
    own = {"fields": {"t": {"highlight_query": {"match": {"t": "along"}}}, "u": {}}}
    assert _marks(conn, marked, {"match": {"u": "fox"}}, own) == {
        "0": {"u": ["a <em>fox</em> elsewhere"]},
        "2": {"t": ["nothing to see here, move <em>along</em>"], "u": ["<em>fox</em>"]}}
    excluded = {"bool": {"must": everything, "must_not": {"match": {"t": "along"}}}}
    assert _marks(conn, marked, excluded, {"fields": {"t": {}}}) == {}


def test_highlight_with_the_rest(conn, marked, fresh_indices):
    found = _marks(conn, marked, FIND_FOX, {"fields": {"t": {"fragment_size": 10}}}, _source=False, fields=["n"], size=1)
    assert found == {"0": {"t": ["quick brown <em>fox</em>", "Then the <em>fox</em>"]}}
    found = _marks(conn, marked, FIND_FOX, {"fields": {"t": {"fragment_size": 10}}}, collapse={"field": "k"})
    assert set(found) == {"0", "1"}
    other = fresh_indices("highlight_other")
    assert _request(conn, "PUT", f"/{other}", {"mappings": {"properties": {"u": {"type": "text"}}}})[0] == 200
    _write(conn, other, [{"u": "red fox"}])
    status, body = _search(conn, f"{marked},{other}", {"query": {"match": {"u": "fox"}}, "highlight": {"fields": {"u": {}}}})
    assert status == 200, body
    assert sorted(hit["highlight"]["u"][0] for hit in body["hits"]["hits"]) == [
        "<em>fox</em>", "a <em>fox</em> elsewhere", "red <em>fox</em>"]
    assert _search(conn, f"{marked}_none*", {"query": FIND_FOX, "highlight": {"fields": {"t": {}}}})[0] == 200


def test_highlight_long_text(conn, fresh_indices):
    index = fresh_indices("highlight_long")
    assert _request(conn, "PUT", f"/{index}", {"mappings": {"properties": {"t": {"type": "text"}}}})[0] == 200
    _write(conn, index, [{"t": "fox " * 250000}])
    found = _marks(conn, index, FIND_FOX, {"fields": {"t": {"number_of_fragments": 2, "fragment_size": 7}}})
    assert found == {"0": {"t": ["<em>fox</em> <em>fox</em>"] * 2}}
    _write(conn, index, [{"t": "fox " * 250000 + "f"}], 200)
    status, body = _search(conn, index, {"query": FIND_FOX, "highlight": {"fields": {"t": {}}}})
    assert status == 400 and "1000000" in body["error"]["reason"], body


@pytest.mark.parametrize("highlight, reason", [
    ({"fields": {"t": {}}, "bogus": 1}, "[highlight] unknown field [bogus]"),
    ({"fields": {"t": {"bogus": 1}}}, "unknown field [bogus]"),
    ({"fields": ["t"]}, "[fields] can be a single object"),
    ({"fields": "t"}, "fields"),
    ("t", None),
    ({"fields": {"t": {}}, "number_of_fragments": -1}, "must not be negative"),
    ({"fields": {"t": {}}, "fragment_size": "x"}, "For input string"),
    ({"fields": {"t": {}}, "pre_tags": ["x"]}, "post_tags are not set"),
    ({"fields": {"t": {}}, "pre_tags": [], "post_tags": []}, "must not be empty"),
    ({"fields": {"t": {}}, "tags_schema": "zz"}, "Unknown tag schema"),
    ({"fields": {"t": {"type": "zz"}}}, "unknown highlighter type"),
    ({"fields": {"t": {"type": "plain"}}}, "is not supported yet"),
    ({"fields": {"t": {}}, "boundary_scanner": "word"}, "is not supported yet"),
    ({"fields": {"t": {}}, "boundary_scanner": "zz"}, "Invalid boundary scanner"),
    ({"fields": {"t": {"matched_fields": ["u"]}}}, "is not supported yet"),
    ({"fields": {"n": {"no_match_size": 3}}}, "is not supported yet"),
    ({"fields": {"e": {}}, "require_field_match": False}, "is not supported yet"),
    ({"fields": {"t": {}}, "highlight_query": {"nope": {}}}, "nope"),
])
def test_highlight_refuses(conn, marked, highlight, reason):
    status, body = _search(conn, marked, {"query": FIND_FOX, "highlight": highlight})
    assert status == 400, body
    assert reason is None or reason in body["error"]["reason"], body
    if "yet" not in (reason or "yet"):
        assert _search(conn, "drv_es_nothing*", {"query": FIND_FOX, "highlight": highlight})[0] == 400


@pytest.fixture()
def sloppy(conn, fresh_indices):
    index = fresh_indices("highlight_clauses")
    assert _request(conn, "PUT", f"/{index}", {"mappings": {"properties": {
        "t": {"type": "text"}, "k": {"type": "keyword"}, "n": {"type": "long"},
        "v": {"type": "dense_vector", "dims": 2, "similarity": "l2_norm"}}}})[0] == 200
    texts = ["the quick brown fox jumps over the quick lazy dog", "brown quick foxes and a quick red brown fox",
             "quick brown bread, quick browns", "nothing here"]
    _write(conn, index, [{"t": text, "k": "ab"[i % 2], "n": i, "v": [i, 1]} for i, text in enumerate(texts)])
    return index


NEAR_FOXES = {"field": "v", "query_vector": [0, 1], "k": 3, "num_candidates": 10, "filter": {"match": {"t": "fox"}}}
LAZY_DOG = "the quick brown fox jumps over the quick *lazy* dog"


@pytest.mark.parametrize("query, expected", [
    ({"match_phrase": {"t": "quick fox"}}, {}),
    ({"match_phrase": {"t": {"query": "quick fox", "slop": 1}}},
     {"0": "the *quick brown fox* jumps over the quick lazy dog"}),
    ({"match_phrase": {"t": {"query": "quick fox", "slop": 2}}},
     {"0": "the *quick brown fox* jumps over the quick lazy dog", "1": "brown quick foxes and a *quick red brown fox*"}),
    ({"match_phrase": {"t": {"query": "brown quick", "slop": 2}}},
     {"0": "the *quick brown* fox jumps over the quick lazy dog", "1": "*brown quick* foxes and a quick red brown fox",
      "2": "*quick brown bread, quick* browns"}),
    ({"match_phrase": {"t": {"query": "quick brown jumps", "slop": 2}}},
     {"0": "the *quick brown fox jumps* over the quick lazy dog"}),
    ({"match_phrase_prefix": {"t": "quick bro"}},
     {"0": "the *quick brown* fox jumps over the quick lazy dog", "2": "*quick brown* bread, *quick browns*"}),
    ({"match_phrase_prefix": {"t": "bro"}},
     {"0": "the quick *brown* fox jumps over the quick lazy dog", "1": "*brown* quick foxes and a quick red *brown* fox",
      "2": "quick *brown* bread, quick *browns*"}),
    ({"multi_match": {"query": "quick bro", "type": "phrase_prefix", "fields": ["t"]}},
     {"0": "the *quick brown* fox jumps over the quick lazy dog", "2": "*quick brown* bread, *quick browns*"}),
    ({"match_bool_prefix": {"t": "lazy fo"}},
     {"0": "the quick brown *fox* jumps over the quick *lazy* dog", "1": "brown quick *foxes* and a quick red brown *fox*"}),
    ({"dis_max": {"queries": [{"match": {"t": "lazy"}}, {"match_phrase": {"t": "brown bread"}}]}},
     {"0": LAZY_DOG, "2": "quick *brown bread*, quick browns"}),
    ({"function_score": {"query": {"match": {"t": "lazy bread"}}, "functions": [{"filter": {"match": {"t": "quick"}}, "weight": 2}]}},
     {"0": LAZY_DOG, "2": "quick brown *bread*, quick browns"}),
    ({"bool": {"should": [{"knn": NEAR_FOXES}, {"match": {"t": "lazy"}}]}}, {"0": LAZY_DOG}),
    ({"bool": {"must": [{"knn": NEAR_FOXES}, {"match": {"t": "lazy"}}]}}, {"0": LAZY_DOG}),
])
def test_highlight_clauses(conn, sloppy, query, expected):
    options = {"pre_tags": ["*"], "post_tags": ["*"], "number_of_fragments": 0, "fields": {"t": {}}}
    assert _marks(conn, sloppy, query, options) == {id: {"t": [text]} for id, text in expected.items()}


def test_highlight_keyword_clauses(conn, sloppy):
    for query in ({"match_bool_prefix": {"k": "a"}}, {"dis_max": {"queries": [{"term": {"k": "a"}}, {"match": {"t": "nope"}}]}},
                  {"function_score": {"query": {"term": {"k": "a"}}, "weight": 2}}):
        assert _marks(conn, sloppy, query, {"fields": {"k": {}}}) == {"0": {"k": ["<em>a</em>"]}, "2": {"k": ["<em>a</em>"]}}


def test_highlight_knn_search(conn, sloppy):
    def marks(body):
        status, answer = _search(conn, sloppy, {"highlight": {"fields": {"t": {}}}, **body})
        assert status == 200, answer
        return {hit["_id"]: hit.get("highlight") for hit in answer["hits"]["hits"]}

    lazy = {"t": [LAZY_DOG.replace("*lazy*", "<em>lazy</em>")]}
    assert marks({"knn": NEAR_FOXES}) == {"0": None, "1": None}
    assert marks({"knn": NEAR_FOXES, "query": {"match": {"t": "lazy"}}}) == {"0": lazy, "1": None}
    query = {"fields": {"t": {}}, "highlight_query": {"match": {"t": "lazy"}}}
    assert marks({"knn": NEAR_FOXES, "highlight": query}) == {"0": lazy, "1": None}


def test_collapse_clauses(conn, sloppy):
    def groups(body):
        status, answer = _search(conn, sloppy, {"collapse": {"field": "k"}, **body})
        assert status == 200, answer
        hits = answer["hits"]
        return hits["total"]["value"], [(hit["_id"], hit["_score"], hit["fields"]["k"]) for hit in hits["hits"]]

    by_n = {"field_value_factor": {"field": "n", "modifier": "ln1p"}}
    factor = {"function_score": {"query": {"match_all": {}}, "functions": [by_n], "boost_mode": "replace"}}
    assert groups({"query": factor}) == (4, [("3", pytest.approx(math.log(4)), ["b"]), ("2", pytest.approx(math.log(3)), ["a"])])
    weighed = {"function_score": {"query": {"match": {"t": "quick"}}, "functions": [{"filter": {"term": {"n": 2}}, "weight": 100}]}}
    total, hits = groups({"query": weighed})
    assert total == 3 and [(id, k) for id, _, k in hits] == [("2", ["a"]), ("1", ["b"])]
    near = {name: value for name, value in NEAR_FOXES.items() if name != "filter"}
    expected = (3, [("0", pytest.approx(1), ["a"]), ("1", pytest.approx(0.5), ["b"])])
    assert groups({"query": {"knn": near}}) == expected
    assert groups({"query": {"bool": {"filter": [{"range": {"n": {"gte": 1}}}], "must": [{"knn": near}]}}}) == (
        2, [("1", pytest.approx(0.5), ["b"]), ("2", pytest.approx(0.2), ["a"])])
    total, hits = groups({"knn": near, "query": {"term": {"n": 3}}})
    assert total == 4 and {id for id, _, _ in hits} == {"0", "3"}
    assert groups({"query": factor, "sort": ["n"]}) == (4, [("0", None, ["a"]), ("1", None, ["b"])])


def test_highlight_refuses_scroll(conn, marked):
    assert _search(conn, marked, {"query": FIND_FOX, "highlight": {"fields": {"t": {}}}}, "?scroll=1m")[0] == 400


# --- several features in one request -----------------------------------------


@pytest.mark.parametrize("query, matches", [
    ({"match_phrase": {"t": {"query": "quick fox", "slop": 2}}}, {"a": 1, "b": 1}),
    ({"function_score": {"query": {"match": {"t": "quick"}}, "field_value_factor": {"field": "n"}}}, {"a": 2, "b": 1}),
    ({"dis_max": {"queries": [{"knn": NEAR_FOXES}, {"match": {"t": "bread"}}]}}, {"a": 2, "b": 1}),
])
def test_everything_in_one_request(conn, sloppy, query, matches):
    total = sum(matches.values())
    aggs = {"k": {"terms": {"field": "k", "order": {"_key": "asc"}}, "aggs": {
        "quick": {"filter": {"match_phrase_prefix": {"t": "quick bro"}}}, "n": {"max": {"field": "n"}}}}}
    rest = {
        "collapse": {"field": "k"}, "sort": [{"n": {"missing": "_first", "order": "desc"}}],
        "highlight": {"fields": {"t": {}}, "highlight_query": {"match": {"t": "quick"}}}}
    bodies = [{"query": query, "aggs": aggs, **more} for more in ({}, rest, {**rest, "size": 0}, {**rest, "size": 1, "from": 1})]
    status, body = _msearch(conn, "/_msearch", *(line for body in bodies for line in ({"index": sloppy}, body)))
    assert status == 200, body
    plain, whole, nothing, page = body["responses"]
    for body, response in zip(bodies, (plain, whole, nothing, page)):
        assert response["hits"]["total"]["value"] == total, response
        assert response["aggregations"] == plain["aggregations"]
        assert _search(conn, sloppy, body)[1]["hits"] == response["hits"]
    assert {bucket["key"]: bucket["doc_count"] for bucket in plain["aggregations"]["k"]["buckets"]} == matches
    assert [len(response["hits"]["hits"]) for response in (plain, whole, nothing, page)] == [total, 2, 0, 1]
    assert page["hits"]["hits"] == whole["hits"]["hits"][1:]
    assert all("<em>" in hit["highlight"]["t"][0] for hit in whole["hits"]["hits"])


@pytest.mark.parametrize("query, ids", [
    ({"match_phrase": {"t": {"query": "quick fox", "slop": 2}}}, "01"),
    ({"match_phrase_prefix": {"t": "quick bro"}}, "02"),
    ({"dis_max": {"queries": [{"match": {"t": "bread"}}, {"term": {"n": 0}}]}}, "02"),
    ({"function_score": {"query": {"match": {"t": "lazy"}}, "weight": 2}}, "0"),
    ({"knn": NEAR_FOXES}, "01"),
])
def test_by_query_clauses(conn, sloppy, fresh_indices, query, ids):
    copy = fresh_indices("by_query_copy")
    status, body = _update_by_query(conn, sloppy, {"query": query})
    assert (status, body["updated"]) == (200, len(ids)), body
    status, body = _reindex(conn, {"index": sloppy, "query": query}, copy)
    assert (status, body["created"]) == (200, len(ids)), body
    assert "".join(sorted(_documents(conn, copy))) == ids
    status, body = _request(conn, "POST", f"/{sloppy}/_delete_by_query?refresh=true", {"query": query})
    assert (status, body["deleted"]) == (200, len(ids)), body
    assert not set(_documents(conn, sloppy)) & set(ids)


# --- _msearch and _mget across indices ---------------------------------------


def _msearch(conn, path, *lines):
    conn.request("POST", path, body="".join(
        (line if isinstance(line, str) else json.dumps(line)) + "\n"
        for line in lines), headers={"Content-Type": "application/x-ndjson"})
    response = conn.getresponse()
    return response.status, json.loads(response.read())


def test_msearch(conn, corpus):
    status, body = _msearch(
        conn, "/_msearch",
        {"index": corpus, "preference": "x", "search_type": "query_then_fetch"},
        {"query": {"match": {"title": "quick"}}, "_source": False},
        {"index": "drv_es_missing"}, {},
        {"index": [corpus]}, {"query": {"nested": {"path": "x"}}},
        {}, {},
        {"index": corpus}, {"size": 1, "sort": ["year"]})
    assert status == 200, body
    match, missing, bad, nowhere, page = body["responses"]
    assert match["status"] == 200
    assert sorted(hit["_id"] for hit in match["hits"]["hits"]) == ["1", "3"]
    assert missing["status"] == 404
    assert missing["error"]["type"] == "index_not_found_exception"
    assert bad["status"] == 400
    assert nowhere["status"] == 200 and nowhere["hits"]["total"]["value"] >= 3
    assert page["hits"]["hits"][0]["_id"] == "1"

    status, body = _msearch(conn, f"/{corpus}/_msearch?rest_total_hits_as_int=true",
                            "", {"size": 0}, {}, {})
    assert status == 200, body
    assert [r["hits"]["total"] for r in body["responses"]] == [3, 3]


def test_msearch_client(client, corpus):
    body = client.msearch(searches=[
        {"index": corpus}, {"query": {"term": {"author": "verne"}}}])
    assert body["responses"][0]["hits"]["hits"][0]["_id"] == "3"


@pytest.mark.parametrize("payload", [
    "", "{}", "{}\n", "{}\n{}", "{bad\n{}\n", "[]\n{}\n",
    '{"bogus":1}\n{}\n', '{"index":1}\n{}\n', '{"routing":"1"}\n{}\n',
    '{"search_type":"dfs_query_then_fetch"}\n{}\n',
    '{"ignore_unavailable":1}\n{}\n', '{"expand_wildcards":"bad"}\n{}\n',
])
def test_msearch_refuses(conn, corpus, payload):
    status, raw = _raw(conn, "POST", f"/{corpus}/_msearch", payload)
    assert status == 400, raw


def test_msearch_refuses_unknown_parameters(conn, corpus):
    status, body = _msearch(conn, f"/{corpus}/_msearch?bogus=1", {}, {})
    assert status == 400, body


def test_mget_across_indices(conn, corpus):
    other = "drv_es_mget_other"
    _request(conn, "DELETE", f"/{other}")
    status, body = _request(conn, "PUT", f"/{other}", MAPPINGS)
    assert status == 200, body
    try:
        _request(conn, "PUT", f"/{other}/_doc/7?refresh=true",
                 {"title": "other", "year": 7})
        docs = [{"_index": other, "_id": 7, "_source": ["year"]},
                {"_index": corpus, "_id": "3", "_source": False},
                {"_index": "drv_es_missing", "_id": "1"},
                {"_index": corpus, "_id": "nope"},
                {"_index": corpus, "_id": "1", "_source": {"includes": "y*"}},
                {"_index": corpus, "_id": "1"}]
        status, body = _request(conn, "POST", "/_mget?_source=author",
                                {"docs": docs})
        assert status == 200, body
        got = body["docs"]
        assert [doc["_index"] for doc in got] == [doc["_index"] for doc in docs]
        assert got[0]["_source"] == {"year": 7}
        assert got[1]["found"] and "_source" not in got[1]
        assert got[2]["error"]["type"] == "index_not_found_exception"
        assert "found" not in got[2]
        assert got[3]["found"] is False
        assert got[4]["_source"] == {"year": 1900}
        assert got[5]["_source"] == {"author": "aesop"}

        status, body = _request(conn, "POST", f"/{corpus}/_mget",
                                {"ids": ["1"], "docs": [
                                    {"_index": other, "_id": "7"}]})
        assert [(d["_index"], d["_id"]) for d in body["docs"]] == [
            (other, "7"), (corpus, "1")]
    finally:
        _request(conn, "DELETE", f"/{other}")


def _mapped(conn, *names):
    body = _request(conn, "GET", f"/{','.join(names)}/_mapping")[1]
    return [sorted(body[name]["mappings"].get("properties", {})) for name in names]


def test_first_write_and_aliases(conn, fresh_indices):
    plain, real, alias = (fresh_indices(x) for x in ("first", "first_real", "first_al"))

    def bulk(url, *actions):
        lines = [json.dumps(x) for action in actions for x in (action, {"new": 1})]
        conn.request("POST", url, body="\n".join(lines) + "\n")
        response = conn.getresponse()
        body = json.loads(response.read())
        assert response.status == 200, body
        return [next(iter(item.values())) for item in body["items"]]

    for method, path, body in (("PUT", "_doc/1", {"new": 1}), ("POST", "_doc", {"new": 1}),
                               ("PUT", "_create/1", {"new": 1}),
                               ("POST", "_update/1", {"doc": {"new": 1}, "doc_as_upsert": True})):
        status, answer = _request(
            conn, method, f"/{plain}/{path}?require_alias=true", body)
        assert (status, answer["error"]["type"]) == (404, "index_not_found_exception")
        assert "is not an alias" in answer["error"]["reason"]
    refused = {"index": {"_index": plain, "_id": "1", "require_alias": True}}
    assert [x["status"] for x in bulk("/_bulk", refused, refused)] == [404, 404]
    assert [x["status"] for x in bulk(f"/{plain}/_bulk?require_alias=true",
                                      {"index": {}}, {"create": {}})] == [404, 404]
    assert _request(conn, "HEAD", f"/{plain}")[0] == 404
    # Like Elasticsearch, a request that needs an alias of that name creates
    # nothing under it.
    items = bulk("/_bulk", refused, {"index": {"_index": plain, "_id": "2"}})
    assert [x["status"] for x in items] == [404, 404]
    assert [x["status"] for x in bulk("/_bulk", {
        "index": {"_index": plain, "_id": "2", "require_alias": False}})] == [201]
    assert _request(conn, "GET", f"/{plain}/_count")[1]["count"] == 1

    assert _request(conn, "PUT", f"/{real}", {"aliases": {alias: {}}})[0] == 200
    status, answer = _request(conn, "PUT", f"/{alias}/_doc/1?require_alias=true", {"a": 1})
    assert (status, answer["_index"]) == (201, real), answer
    items = bulk("/_bulk", {"index": {"_index": alias, "_id": "2"}},
                 {"index": {"_index": real, "_id": "3"}},
                 {"index": {"_index": alias, "_id": "4", "require_alias": True}},
                 {"index": {"_index": real, "_id": "5", "require_alias": True}})
    assert [(x["_index"], x["status"]) for x in items] == [(real, 201)] * 3 + [(real, 404)]
    assert _mapped(conn, real) == [["a", "new"]]
    status, answer = _request(conn, "PUT", f"/{alias}")
    assert (status, answer["error"]["type"]) == (400, "invalid_index_name_exception")


def test_alias_mappings(conn, pair):
    a, b = pair
    fields = lambda *names: {"properties": {name: {"type": "long"} for name in names}}
    before = _mapped(conn, a, b)
    assert _aliases(conn, {"add": {"indices": [a, b], "alias": "drv_al"}})[0] == 200
    assert _request(conn, "PUT", "/drv_al/_mapping", fields("x"))[0] == 200
    assert _mapped(conn, a, b) == [sorted(x + ["x"]) for x in before]

    # `n` is a long in neither index; `y` must not stay behind in one of them.
    status, body = _request(conn, "PUT", "/drv_al/_mapping", {"properties": {
        "views": {"type": "long"}, "y": {"type": "long"}}})
    assert (status, body["error"]["type"]) == (400, "illegal_argument_exception")
    assert _mapped(conn, a, b) == [sorted(x + ["x"]) for x in before]

    path = "/drv_al/_mapping?write_index_only=true"
    status, body = _request(conn, "PUT", path, fields("w"))
    assert status == 400 and "no write index is defined" in body["error"]["reason"]
    assert _request(conn, "PUT", f"/{b}/_alias/drv_al", {"is_write_index": True})[0] == 200
    assert _request(conn, "PUT", path, fields("w"))[0] == 200
    assert _request(conn, "PUT", "/drv_al/_doc/n", {"dynamic": 1})[0] == 201
    assert _mapped(conn, a, b) == [sorted(before[0] + ["x"]),
                                   sorted(before[1] + ["x", "w", "dynamic"])]
    assert _request(conn, "PUT", f"/{a},{b}/_mapping", fields("list"))[0] == 200
    assert _request(conn, "PUT", "/drv_es_pair_*/_mapping", fields("glob"))[0] == 200
    assert all({"list", "glob"} <= set(x) for x in _mapped(conn, a, b))
    for path, status in ((f"/{a},drv_nope/_mapping", 404), ("/drv_nope*/_mapping", 404),
                         ("/drv_nope/_mapping?ignore_unavailable=true", 404),
                         ("/drv_es_pair_*/_mapping?write_index_only=true", 400)):
        assert _request(conn, "PUT", path, fields("z"))[0] == status, path
    assert not any("z" in x for x in _mapped(conn, a, b))


def test_subfields_over_several_indices(conn, fresh_indices):
    names = [fresh_indices(x) for x in ("sub_dynamic", "sub_short", "sub_keyword", "sub_text")]
    dynamic, short, keyword, text = names
    raw = lambda **more: {"type": "text", "fields": {"keyword": {"type": "keyword", **more}}}
    for name, mapping in ((short, raw(ignore_above=4)), (text, {"type": "text"}),
                          (keyword, {"type": "keyword", "ignore_above": 4})):
        assert _request(conn, "PUT", f"/{name}", {"mappings": {
            "properties": {"title": mapping}}})[0] == 200
    for name in names:
        for value in ("fox", "elephant"):
            assert _request(conn, "PUT", f"/{name}/_doc/{value}", {"title": value})[0] == 201

    def search(indices, **body):
        return _request(conn, "POST", f"/{','.join(indices)}/_search", body)

    status, body = search((dynamic, short), sort=["title.keyword"], aggs={
        "t": {"terms": {"field": "title.keyword"}},
        "c": {"value_count": {"field": "title.keyword"}}})
    assert status == 200, body
    assert _index_hits(body) == [(dynamic, "elephant"), (dynamic, "fox"),
                                 (short, "fox"), (short, "elephant")]
    assert [hit["sort"] for hit in body["hits"]["hits"]] == [
        ["elephant"], ["fox"], ["fox"], [None]]
    assert body["aggregations"]["t"]["buckets"] == [
        {"key": "fox", "doc_count": 2}, {"key": "elephant", "doc_count": 1}]
    assert body["aggregations"]["c"]["value"] == 3
    status, body = search((dynamic, short), query={"term": {"title.keyword": "elephant"}})
    assert (status, _index_hits(body)) == (200, [(dynamic, "elephant")])
    status, body = search((dynamic, text), size=0, aggs={
        "t": {"terms": {"field": "title.keyword"}}})
    assert status == 200 and len(body["aggregations"]["t"]["buckets"]) == 2, body
    for indices, field in (((dynamic, text), "title.keyword"), ((dynamic, short), "title"),
                           ((dynamic, keyword), "title"), ((keyword, dynamic), "title")):
        assert search(indices, sort=[field])[0] == 400, (indices, field)
    for indices in ((dynamic, short), (dynamic, keyword), (keyword, dynamic)):
        status, body = search(indices, aggs={"t": {"terms": {"field": "title"}}})
        assert status == 400 and "Fielddata is disabled" in body["error"]["reason"]


def test_missing_values_order_over_several_indices(conn, fresh_indices):
    names = {kind: fresh_indices(f"missing_{kind}") for kind in ("integer", "long", "float")}
    rows = {"integer": [5], "long": [3000000000, -3000000000], "float": [1e25, 1.5]}
    for kind, name in names.items():
        assert _request(conn, "PUT", f"/{name}", {"mappings": {"properties": {
            "v": {"type": kind}}}})[0] == 200
        for i, value in enumerate([None, *rows[kind]]):
            assert _request(conn, "PUT", f"/{name}/_doc/{kind[0]}{i}",
                            {} if value is None else {"v": value})[0] == 201

    def order(kinds, direction):
        status, body = _request(
            conn, "POST", f"/{','.join(names[k] for k in kinds)}/_search",
            {"sort": [{"v": direction}]})
        assert status == 200, body
        return " ".join(hit["_id"] for hit in body["hits"]["hits"])

    assert order(("integer", "long"), "asc") == "l2 i1 i0 l1 l0"
    assert order(("integer", "long"), "desc") == "l1 i1 i0 l2 l0"
    assert order(("integer", "float"), "asc") == "f2 i1 i0 f1 f0"
    assert order(("integer", "float"), "desc") == "f1 i1 f2 i0 f0"
    assert order(("long", "float"), "asc") == "l2 f2 l1 l0 f1 f0"
    assert order(("integer",), "asc") == "i1 i0"


@pytest.mark.parametrize("bulk", [False, True])
def test_alias_switch_loses_no_new_field(fresh_indices, bulk):
    names = [fresh_indices("switch_a"), fresh_indices("switch_b")]
    alias = fresh_indices("switch_al")
    control = _connect()
    written, failures = [], []
    stop = threading.Event()

    def switch(source, target):
        actions = [{"add": {"index": target, "alias": alias}}]
        if source:
            actions.append({"remove": {"index": source, "alias": alias}})
        return _aliases(control, *actions)

    def write(worker):
        conn = _connect()
        i = 0
        while not stop.is_set() or i == 0:
            key, doc = f"{worker}_{i}", {f"f{i}": worker, "text": f"word{i}"}
            i += 1
            if bulk:
                conn.request("POST", "/_bulk", body="".join(
                    json.dumps(x) + "\n" for x in ({"index": {"_index": alias, "_id": key}}, doc)))
                response = conn.getresponse()
                body = json.loads(response.read())
                ok = response.status == 200 and not body["errors"]
                index = ok and body["items"][0]["index"]["_index"]
            else:
                status, body = _request(conn, "PUT", f"/{alias}/_doc/{key}", doc)
                ok, index = status == 201, body.get("_index")
            if ok:
                written.append((index, key, doc))
            else:
                failures.append(body)
        conn.close()

    try:
        for name in names:
            assert _request(control, "PUT", f"/{name}")[0] == 200
        assert switch(None, names[0])[0] == 200
        threads = [threading.Thread(target=write, args=(i,)) for i in range(4)]
        for thread in threads:
            thread.start()
        for i in range(20):
            status, body = switch(names[i % 2], names[(i + 1) % 2])
            assert status == 200, body
            time.sleep(0.05)
        stop.set()
        for thread in threads:
            thread.join()
        assert not failures, failures[:3]
        assert {index for index, _, _ in written} == set(names)
        for name in names:
            keys = {key: doc for index, key, doc in written if index == name}
            assert _request(control, "GET", f"/{name}/_count")[1]["count"] == len(keys)
            docs = _request(control, "POST", f"/{name}/_mget", {"ids": list(keys)})[1]["docs"]
            assert {doc["_id"]: doc["_source"] for doc in docs} == keys
            wanted = {field for doc in keys.values() for field in doc}
            assert wanted <= set(_mapped(control, name)[0])
    finally:
        stop.set()
        control.close()


def test_alias_added_during_first_writes(fresh_indices):
    """The name is a missing index at first and becomes an alias meanwhile."""
    real, name = fresh_indices("late_real"), fresh_indices("late_al")
    control = _connect()
    assert _request(control, "PUT", f"/{real}")[0] == 200
    for attempt in range(15):
        barrier = threading.Barrier(5)
        answers = []

        def write(worker):
            conn = _connect()
            barrier.wait()
            answers.append((worker, _request(
                conn, "PUT", f"/{name}/_doc/{attempt}_{worker}", {f"f{attempt}": worker})))
            conn.close()

        threads = [threading.Thread(target=write, args=(i,)) for i in range(4)]
        for thread in threads:
            thread.start()
        barrier.wait()
        status, body = _request(control, "PUT", f"/{real}/_alias/{name}")
        for thread in threads:
            thread.join()
        assert [answer[0] for _, answer in answers] == [201] * 4, answers
        if status == 200:
            assert {answer["_index"] for _, (_, answer) in answers} == {real}
            assert _request(control, "DELETE", f"/{real}/_alias/{name}")[0] == 200
        else:
            assert body["error"]["type"] == "invalid_alias_name_exception", body
            assert {answer["_index"] for _, (_, answer) in answers} == {name}
            assert _request(control, "GET", f"/{name}/_count")[1]["count"] == 4
            assert _request(control, "DELETE", f"/{name}")[0] == 200
    control.close()


@pytest.mark.parametrize("end", ["COMMIT", "ROLLBACK"])
def test_first_write_during_an_open_alias(fresh_indices, end):
    """The alias is made in a transaction that stays open while the write comes in: the first commit takes the name."""
    real, name = fresh_indices("open_real"), fresh_indices("open_al")
    control = _connect()
    assert _request(control, "PUT", f"/{real}")[0] == 200
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        pg.execute("BEGIN")
        pg.execute("SELECT * FROM sdb_es_update_aliases(%s::text)" % (
            "'" + json.dumps({"actions": [{"add": {"index": real, "alias": name}}]}) + "'"))
        status, body = _request(control, "PUT", f"/{name}/_doc/1", {"a": 1})
        assert (status, body["_index"]) == (201, name), body
        if end == "COMMIT":
            with pytest.raises(psycopg.Error, match=name):
                pg.execute(end)
        else:
            pg.execute(end)
    assert _request(control, "GET", f"/{real}/_alias")[1] == {real: {"aliases": {}}}
    assert _request(control, "GET", f"/{name}/_doc/1")[1]["_source"] == {"a": 1}
    control.close()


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
    ("_search?terminate_after=1", "[terminate_after] is not supported yet"),
    ("_search?source=%7B%7D", "[source] is not supported yet"),
    ("_search?size=x", "Failed to parse int parameter [size] with value [x]"),
    ("_search?explain=maybe", "Failed to parse value [maybe]"),
    ("_search?timeout=bad", "failed to parse [bad]"),
    ("_search?sort=views:up", "unknown sort order [up]"),
    ("_search?scroll=1m&sort=views", "scroll supports only"),
    ("_search?format=yaml", "[format] [yaml] is not supported yet"),
    ("_count?bogus=1", "contains unrecognized parameter: [bogus]"),
    ("_count?ignore_unavailable", "Could not convert [ignore_unavailable] to boolean"),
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
    for name in (pattern, f"{STRICT},{STRICT}_b"):
        status, body = _request(conn, "GET", f"/{name}/_search")
        assert status == 200 and body["_shards"]["total"] == 2, body
        assert _request(conn, "GET", f"/{name}/_count")[1]["count"] == 3


def test_score_sort(conn, strict):
    query = {"match": {"title": "dog"}}
    status, body = _search(conn, strict, {"query": query, "sort": ["_score"]})
    assert status == 200 and _hits(body) == ["2", "3"]
    scores = {hit["_id"]: hit["_score"] for hit in body["hits"]["hits"]}
    assert all("sort" not in hit for hit in body["hits"]["hits"])
    for sort, order in (([{"_score": "asc"}], ["3", "2"]),
                        (["_score", "views"], ["2", "3"]),
                        (["views", "_score"], ["2", "3"]),
                        ([{"views": "desc"}, "_score"], ["3", "2"])):
        status, body = _search(conn, strict, {"query": query, "sort": sort})
        assert status == 200 and _hits(body) == order, body
        assert body["hits"]["max_score"] is None
        for hit in body["hits"]["hits"]:
            assert hit["_score"] == scores[hit["_id"]]
            assert [scores[hit["_id"]] if "_score" in key else hit["_source"]["views"]
                    for key in sort] == hit["sort"]
    status, body = _search(conn, strict, {
        "query": {"exists": {"field": "tag"}}, "sort": ["_score", "views"]})
    assert status == 200
    assert [hit["sort"][0] for hit in body["hits"]["hits"]] == [1.0] * len(_hits(body))
    _refused(_search(conn, strict, {
        "query": query, "sort": ["_score", "views"], "search_after": [1, 5]}),
        "[search_after] with a sort by [_score]")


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
    ({"type": "text", "search_analyzer": "english"}, "[search_analyzer]"),
    ({"type": "text", "index_options": "docs"}, "[index_options]"),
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


@pytest.fixture()
def made_both_ways(conn, analyzed):
    """An index made with SQL and one made with the API, which behave alike."""
    table = analyzed + "_sql"
    _request(conn, "DELETE", f"/{table}")
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        pg.execute(f"CREATE TABLE es.{table} (_id TEXT PRIMARY KEY, _source TEXT)")
    assert _request(conn, "PUT", f"/{analyzed}")[0] == 200
    fields = {"d": {"type": "date"}, "s": SLASH, "e": {"type": "date", "format": "dd/MM/yyyy"}}
    for name in (table, analyzed):
        assert _request(conn, "PUT", f"/{name}/_mapping", {"dynamic": True, "properties": fields})[0] == 200
    yield table, analyzed
    _request(conn, "DELETE", f"/{table}")


MIDNIGHT = "2026-03-26T00:00:00"
SPACED = "2026-03-26T10:11:12"


@pytest.mark.parametrize("field, value, expected", [
    ("d", "2026-03-26 10:11:12", 400),
    ("d", "2026/03/26 10:11:12", 400),
    ("d", "", 400),
    ("d", 2026, "2026-01-01T00:00:00"),
    ("d", "2026", "2026-01-01T00:00:00"),
    ("d", str(NOON), SPACED),
    ("d", 1.5, "1970-01-01T00:00:00.001"),
    ("d", NOON, SPACED),
    ("d", "2026-03-26T12:11:12+02:00", SPACED),
    ("d", "x", 400),
    ("s", "2026-03-26", 400),
    ("s", "2026/03/26", MIDNIGHT),
    ("s", "", 400),
    ("e", "26/03/2026", MIDNIGHT),
    ("e", "2026-03-26", 400),
    ("late", "2026-03-26", MIDNIGHT),
])
def test_dates_are_read_as_in_elasticsearch(conn, made_both_ways, field, value, expected):
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        for name in made_both_ways:
            status, body = _request(conn, "PUT", f"/{name}/_doc/1?refresh=true", {field: value})
            assert status == (400 if expected == 400 else 201), body
            if status == 201:
                stored = pg.execute(f'SELECT "{field}" FROM es.{name}').fetchone()[0]
                assert (stored and stored.isoformat().removesuffix("000")) == expected


@pytest.mark.parametrize("query, expected", [
    ({"range": {"d": {"gte": "2026-03-26 10:11:12"}}}, 400),
    ({"range": {"d": {"lte": "2026-03-26"}}}, 1),
    ({"range": {"d": {"gt": "2026-03-26"}}}, 0),
    ({"range": {"s": {"lte": "2026-03-26"}}}, 400),
    ({"term": {"d": "2026-03-26 10:11:12"}}, 400),
    ({"term": {"d": "2026-03-26"}}, 1),
    ({"term": {"d": "2026-03-26T10:11:12"}}, 1),
    ({"range": {"d": {"gte": ""}}}, 400),
    ({"range": {"d": {"lte": "26/03/2026", "format": "dd/MM/yyyy"}}}, 1),
    ({"range": {"d": {"gte": NOON, "lte": NOON}}}, 1),
    ({"range": {"e": {"lte": "26/03/2026"}}}, 1),
])
def test_dates_compare_as_in_elasticsearch(conn, made_both_ways, query, expected):
    for name in made_both_ways:
        document = {"d": "2026-03-26T10:11:12Z", "s": "2026/03/26 10:11:12", "e": "26/03/2026"}
        assert _request(conn, "PUT", f"/{name}/_doc/1?refresh=true", document)[0] == 201
        status, body = _request(conn, "POST", f"/{name}/_count", {"query": query})
        assert (body["count"] if status == 200 else status) == expected, body


INDEXED = {
    "keyword": ("a", "b"), "text": ("a", "b"), "long": (5, 7), "integer": (5, 7), "double": (1.5, 2.5),
    "float": (1.5, 2.5), "boolean": (True, False), "date": ("2024-01-01", "2025-01-01"),
}


def _field_types(name):
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        return json.loads(pg.execute("SELECT * FROM sdb_es_field_types(%s)", (name,)).fetchone()[0])["properties"]


@pytest.mark.parametrize("kind", INDEXED)
def test_index_parameter(conn, fresh_indices, kind):
    name = fresh_indices("indexed")
    fields = {"on": {"type": kind}, "off": {"type": kind, "index": False}, "said": {"type": kind, "index": "true"}}
    assert _request(conn, "PUT", f"/{name}", {"mappings": {"properties": fields}})[0] == 200
    later = {"later_on": {"type": kind}, "later_off": {"type": kind, "index": "false"}}
    assert _request(conn, "PUT", f"/{name}/_mapping", {"properties": later})[0] == 200
    shown = _request(conn, "GET", f"/{name}/_mapping")[1][name]["mappings"]["properties"]
    assert shown == {**dict.fromkeys(("on", "said", "later_on"), {"type": kind}),
                     **dict.fromkeys(("off", "later_off"), {"type": kind, "index": False})}
    inside = _field_types(name)
    assert {field for field in inside if inside[field].get("indexed")} == {"on", "said", "later_on"}
    assert inside["on"].get("dictionary") == ("words_lowercase" if kind == "text" else None)
    for field, value in (("on", False), ("off", True), ("on", None)):
        change = {"type": kind} | ({} if value is None else {"index": value})
        status, body = _request(conn, "PUT", f"/{name}/_mapping", {"properties": {field: change}})
        if value is None:
            assert status == 200, body
        else:
            _refused((status, body), f"Cannot update parameter [index] from [{str(not value).lower()}] to "
                                     f"[{str(value).lower()}]")
    first, second = INDEXED[kind]
    for i, value in enumerate((first, first, second, None)):
        document = dict.fromkeys((*fields, *later), value)
        assert _request(conn, "PUT", f"/{name}/_doc/{i}?refresh=true", document)[0] == 201
    for field in (*fields, *later):
        if kind != "text" or "off" not in field:
            assert _found(conn, name, {"term": {field: first}}) == "01", field
            if kind != "boolean":
                assert _found(conn, name, {"range": {field: {"gte": second}}}) == "2", field


def test_index_parameter_takes_a_boolean(conn, fresh_indices):
    name = fresh_indices("indexed")
    for value in ("no", 1, "TRUE"):
        _refused(_request(conn, "PUT", f"/{name}", {"mappings": {"properties": {"f": {"type": "long", "index": value}}}}),
                 f"Failed to parse value [{value}] as only [true] or [false] are allowed.", kind="mapper_parsing_exception")


FOX = ("the quick brown fox", "fox", "fox fox jumps over the lazy dog again and again", "cat")
SIMILARITIES = {
    "bm": {"type": "BM25", "k1": 1.5, "b": 0.2}, "lmd": {"type": "LMDirichlet"}, "lmd100": {"type": "LMDirichlet", "mu": 100},
    "jm": {"type": "LMJelinekMercer"}, "dfi": {"type": "DFI", "independence_measure": "standardized"},
    "sat": {"type": "DFI", "independence_measure": "saturated"}, "chi": {"type": "DFI", "independence_measure": "chisquared"},
    "tfidf": {"type": "tfidf", "with_norms": True}, "length": {"type": "raw_dl"}, "indri": {"type": "indri_dirichlet"},
}


# The scores are Elasticsearch's, except for the last three.
@pytest.mark.parametrize("similarity, scorer, text, keyword", [
    ("bm", "bm25(1.5,0.2)", (0.35667497, 0.39195046, 0.45148724), 0.6931472),
    ("lmd", "lm_dirichlet(2000)", (0, 0.0011986815, 0), 0.00033311127),
    ("lmd100", "lm_dirichlet(100)", (0, 0.023484446, 0), 0.006578971),
    ("jm", "lm_jm(0.1)", (2.1575594, 3.4531572, 1.9629077), 2.7725887),
    ("dfi", "dfi('standardized')", (0, 1.2026263, 0), 0.6006482),
    ("sat", "dfi('saturated')", (0, 1.7655348, 0), 0.7369656),
    ("chi", "dfi('chi_squared')", (0, 1.4298129, 0), 0.34103692),
    ("boolean", "constant(1)", (1, 1, 1), 1),
    ("tfidf", "tfidf(true)", None, None),
    ("length", "raw_dl()", (4, 1, 10), 1),
    ("indri", "indri_dirichlet(2000)", None, None),
])
def test_similarity(conn, fresh_indices, similarity, scorer, text, keyword):
    name = fresh_indices("similarity")
    fields = {"t": {"type": "text", "similarity": similarity}, "k": {"type": "keyword", "similarity": similarity},
              "plain": {"type": "text"}}
    assert _request(conn, "PUT", f"/{name}", {"settings": {"similarity": SIMILARITIES},
                                              "mappings": {"properties": fields}})[0] == 200
    assert _request(conn, "GET", f"/{name}/_mapping")[1][name]["mappings"]["properties"] == fields
    inside = _field_types(name)
    assert [inside[field].get("scorer") for field in ("t", "k", "plain")] == [scorer, scorer, None]
    for i, value in enumerate(FOX):
        assert _request(conn, "PUT", f"/{name}/_doc/{i}?refresh=true", {"t": value, "k": "aabc"[i]})[0] == 201
    quoted, factor = scorer.replace("'", "''"), 2.5 if similarity == "bm" else 1
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        for clause, expected in ((f"t @@ 'fox'::score('{quoted}')", text),
                                 (f"(k = 'a')::score('{quoted}')", keyword and (keyword, keyword))):
            scores = pg.execute(f'SELECT bm25(i.tableoid) FROM es."{name}$text" i WHERE {clause} ORDER BY _id').fetchall()
            assert len(scores) == (3 if "fox" in clause else 2)
            if expected:
                assert [score * factor for score, in scores] == pytest.approx(expected, rel=1e-5)
    _refused(_request(conn, "PUT", f"/{name}/_mapping", {"properties": {"t": {"type": "text"}}}),
             f"Cannot update parameter [similarity] from [{similarity}] to [null]")


def test_default_similarity(conn, fresh_indices):
    name = fresh_indices("similarity")
    fields = {"t": {"type": "text"}, "k": {"type": "keyword"}, "b": {"type": "boolean"}, "n": {"type": "long"},
              "own": {"type": "text", "similarity": "BM25"}}
    settings = {"index": {"similarity": {"default": {"type": "boolean"}}}}
    assert _request(conn, "PUT", f"/{name}", {"settings": settings, "mappings": {"properties": fields}})[0] == 200
    inside = _field_types(name)
    assert {field: inside[field].get("scorer") for field in fields} == {
        **dict.fromkeys(("t", "k", "b"), "constant(1)"), "n": None, "own": None}


@pytest.mark.parametrize("similarity, reason", [
    ({"type": "BM25", "k1": -1}, "illegal k1 value: -1.0, must be a non-negative finite value"),
    ({"type": "BM25", "b": 2}, "illegal b value: 2.0, must be between 0 and 1"),
    ({"type": "BM25", "k": 2}, "Unknown settings for similarity of type [BM25]: [k]"),
    ({"type": "BM25", "k1": "x"}, "Failed to parse float setting [k1] with value [x]"),
    ({"type": "LMDirichlet", "mu": -5}, "illegal mu value: -5.0, must be a non-negative finite value"),
    ({"type": "LMJelinekMercer", "lambda": 0}, "lambda must be in the range (0 .. 1]"),
    ({"type": "DFI", "independence_measure": "x"},
     "Unsupported IndependenceMeasure [x], expected one of [standardized, saturated, chisquared]"),
    ({"type": "DFI"}, "Unsupported IndependenceMeasure [null]"),
    ({"type": "DFR", "basic_model": "g"}, "similarity [s] of type [DFR] is not supported yet"),
    ({"type": "IB"}, "similarity [s] of type [IB] is not supported yet"),
    ({"type": "scripted", "script": {"source": "1"}}, "similarity [s] of type [scripted] is not supported yet"),
    ({"type": "classic"}, "Unknown Similarity type [classic] for [s]"),
    ({"type": "nope"}, "Unknown Similarity type [nope] for [s]"),
    ({"k1": 1}, "Similarity [s] must have an associated type"),
    ({"type": "tfidf", "x": 1}, "Unknown settings for similarity of type [tfidf]: [x]"),
    ({"type": "tfidf", "with_norms": "x"}, "invalid value 'x' for 'with_norms' of scorer 'tfidf'"),
    ({"type": "indri_dirichlet", "mu": -1}, "mu must be a non-negative finite value"),
])
def test_similarity_refused(conn, similarity, reason):
    _refused(_request(conn, "PUT", f"/{STRICT}_m", {"settings": {"similarity": {"s": similarity}}}), reason)


@pytest.mark.parametrize("field, reason", [
    ({"type": "text", "similarity": "nope"}, "Unknown Similarity type [nope] for field [f]"),
    ({"type": "text", "index_options": "x"},
     "Unknown value [x] for field [index_options] - accepted values are [positions, docs, freqs, offsets]"),
    ({"type": "keyword", "index_options": "positions"},
     "Unknown value [positions] for field [index_options] - accepted values are [docs, freqs]"),
    ({"type": "text", "norms": None}, "[norms] on mapper [f] of type [text] must not have a [null] value"),
    ({"type": "keyword", "normalizer": "nope"}, "normalizer [nope] not found for field [f]"),
])
def test_index_options_refused(conn, field, reason):
    _refused(_request(conn, "PUT", f"/{STRICT}_m", {"mappings": {"properties": {"f": field}}}), reason,
             kind="mapper_parsing_exception")


@pytest.mark.parametrize("options, dictionary, scores", [
    ({"norms": False}, "words_lowercase_nonorms", (0.51454747, 0.51454747, 0.62153256)),
    ({"index_options": "freqs"}, "words_lowercase_freqs", (0.35667494, 0.51454747, 0.34491643)),
    ({"index_options": "offsets"}, "words_lowercase_offsets", (0.35667494, 0.51454747, 0.34491643)),
    ({"index_options": "docs", "norms": False}, "words_lowercase_docs_nonorms", (0.50392604,) * 3),
])
def test_text_index_options(conn, fresh_indices, options, dictionary, scores):
    name = fresh_indices("options")
    field = {"type": "text", **options}
    assert _request(conn, "PUT", f"/{name}", {"mappings": {"properties": {"t": field}}})[0] == 200
    assert _request(conn, "PUT", f"/{name}/_mapping", {"properties": {"t": field, "later": field}})[0] == 200
    assert _request(conn, "GET", f"/{name}/_mapping")[1][name]["mappings"]["properties"] == {"t": field, "later": field}
    assert _field_types(name)["t"]["dictionary"] == dictionary
    for i, value in enumerate(FOX):
        assert _request(conn, "PUT", f"/{name}/_doc/{i}?refresh=true", {"t": value, "later": value})[0] == 201
    for searched in ("t", "later"):
        hits = _request(conn, "POST", f"/{name}/_search", {"query": {"match": {searched: "fox"}}})[1]["hits"]["hits"]
        assert [hit["_score"] for hit in sorted(hits, key=lambda hit: hit["_id"])] == pytest.approx(scores, rel=1e-5)
    _refused(_request(conn, "PUT", f"/{name}/_mapping", {"properties": {"t": {"type": "text"}}}),
             f"Cannot update parameter [{next(iter(options))}]")


NORMALIZERS = {"analysis": {"normalizer": {"fold": {"type": "custom", "filter": ["lowercase", "asciifolding"]},
                                           "none": {"type": "custom"}, "trims": {"filter": ["trim"]}}}}


def test_normalizers(conn, fresh_indices):
    name = fresh_indices("normalized")
    fields = {"low": {"type": "keyword", "normalizer": "lowercase"}, "fold": {"type": "keyword", "normalizer": "fold"},
              "short": {"type": "keyword", "normalizer": "fold", "ignore_above": 3}, "none": {"type": "keyword", "normalizer": "none"},
              "t": {"type": "text", "fields": {"raw": {"type": "keyword", "normalizer": "fold"}}}}
    assert _request(conn, "PUT", f"/{name}", {"settings": NORMALIZERS, "mappings": {"properties": fields}})[0] == 200
    assert _request(conn, "GET", f"/{name}/_mapping")[1][name]["mappings"]["properties"] == fields
    inside = _field_types(name)
    assert all(inside[field]["indexed"] for field in fields)
    assert {field: inside[field].get("normalization") for field in fields} == {
        "low": "lowercase", "fold": "lowercase_asciifolding", "short": "lowercase_asciifolding", "none": None, "t": None}
    assert inside["t"]["fields"]["raw"] == {**fields["t"]["fields"]["raw"], "indexed": True,
                                            "normalization": "lowercase_asciifolding"}
    for i, value in enumerate(("Caf\u00e9", "\u00c4")):
        assert _request(conn, "PUT", f"/{name}/_doc/{i}?refresh=true", dict.fromkeys(fields, value))[0] == 201
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        for value, term, ids in (("sdb_es_lower(low)", "caf\u00e9", "0"), ("sdb_es_ascii_fold(sdb_es_lower(fold))", "cafe", "0"),
                                 ("sdb_es_ascii_fold(sdb_es_lower(sdb_es_keyword(short, 3)))", "a", "1"),
                                 ("sdb_es_ascii_fold(sdb_es_lower(sdb_es_keyword(short, 3)))", "cafe", ""),
                                 ("sdb_es_ascii_fold(sdb_es_lower(sdb_es_keyword(t, 2147483647)))", "cafe", "0")):
            found = pg.execute(f"""SELECT _id, bm25(i.tableoid) FROM es."{name}$text" i WHERE ({value} = '{term}')::score('bm25()')""")
            assert "".join(row[0] for row in found.fetchall()) == ids
    _refused(_request(conn, "PUT", f"/{name}/_mapping", {"properties": {"low": {"type": "keyword"}}}),
             "Cannot update parameter [normalizer] from [lowercase] to [null]")
    _refused(_request(conn, "PUT", f"/{name}/_mapping", {"properties": {"x": {"type": "keyword", "normalizer": "trims"}}}),
             "[normalizer] on field [x] is not supported yet", kind="mapper_parsing_exception")


def test_normalizer_with_ignore_above(conn, fresh_indices):
    name = fresh_indices("normalized_limit")
    folded = {"type": "keyword", "normalizer": "lowercase"}
    limited = {**folded, "ignore_above": 5}
    fields = {"new": limited, "late": folded, "off": {**limited, "index": False}}
    assert _request(conn, "PUT", f"/{name}", {"mappings": {"properties": fields}})[0] == 200
    _write(conn, name, [dict.fromkeys(fields, value) for value in ("fox", "FoX", "too long", "dog")])

    def check(names):
        for field in names:
            for query in ({"term": {field: "FOX"}}, {"terms": {field: ["foX", "TOO LONG"]}}, {"match": {field: "fox"}}):
                status, answer = _search(conn, name, {"query": query})
                assert (status, sorted(_hits(answer))) == (200, ["0", "1"]), query

    check(["new", "off"])
    assert _request(conn, "PUT", f"/{name}/_mapping", {"properties": {"late": limited}})[0] == 200
    check(fields)


def test_read_that_fails(conn, fresh_indices):
    view = fresh_indices("failing_view")
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        pg.execute(f"""CREATE VIEW es."{view}" AS SELECT '1' AS _id, error('no source today')::VARCHAR AS _source""")
        try:
            status, answer = _request(conn, "GET", f"/{view}/_doc/1")
            assert status != 404 and "no source today" in answer["error"]["reason"], answer
        finally:
            pg.execute(f'DROP VIEW es."{view}"')


@pytest.mark.parametrize("normalizer, reason", [
    ({"type": "custom", "tokenizer": "standard"}, "Custom normalizer [n] cannot configure a tokenizer"),
    ({"type": "x"}, "Unknown normalizer type [x] for [n]"),
])
def test_normalizer_definitions_refused(conn, normalizer, reason):
    _refused(_request(conn, "PUT", f"/{STRICT}_m", {"settings": {"analysis": {"normalizer": {"n": normalizer}}}}), reason)


@pytest.mark.parametrize("given, shown, search, quote", [
    ({"analyzer": "folding", "search_analyzer": "standard"}, None, "words_lowercase", None),
    ({"search_analyzer": "whitespace"}, {"analyzer": "default", "search_analyzer": "whitespace"}, "whitespace", None),
    ({"analyzer": "whitespace", "search_analyzer": "whitespace"}, {"analyzer": "whitespace"}, None, None),
    ({"analyzer": "whitespace", "search_analyzer": "standard", "search_quote_analyzer": "simple"}, None,
     "words_lowercase", "letters_lowercase"),
    ({"analyzer": "whitespace", "search_quote_analyzer": "simple"},
     {"analyzer": "whitespace", "search_analyzer": "whitespace", "search_quote_analyzer": "simple"},
     "whitespace", "letters_lowercase"),
])
def test_search_analyzers(conn, analyzed, given, shown, search, quote):
    def mapped():
        return _request(conn, "GET", f"/{analyzed}/_mapping")[1][analyzed]["mappings"]["properties"]["t"]

    analyzer = {"analyzer": given["analyzer"]} if "analyzer" in given else {}
    for fields in ({"t": {"type": "text", **analyzer}}, {"t": {"type": "text", **given}}):
        _request(conn, "DELETE", f"/{analyzed}")
        assert _request(conn, "PUT", f"/{analyzed}", {"settings": FOLDING, "mappings": {"properties": fields}})[0] == 200
        assert _request(conn, "PUT", f"/{analyzed}/_mapping", {"properties": {"t": {"type": "text", **given}}})[0] == 200
        assert mapped() == {"type": "text", **(shown or given)}
        inside = _field_types(analyzed)["t"]
        assert (inside.get("search_dictionary"), inside.get("quote_dictionary")) == (search, quote)
        with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
            made = {row[0] for row in pg.execute("SELECT dictname FROM pg_ts_dict").fetchall()}
        assert {search, quote} - {None} <= made
    assert _request(conn, "PUT", f"/{analyzed}/_mapping", {"properties": {"t": {"type": "text", **analyzer}}})[0] == 200
    assert mapped() == {"type": "text", **analyzer}


def test_default_search_analyzer(conn, analyzed):
    settings = {"analysis": {"analyzer": {"default_search": {"tokenizer": "keyword"}}}}
    fields = {"t": {"type": "text"}, "own": {"type": "text", "analyzer": "standard"}}
    assert _request(conn, "PUT", f"/{analyzed}", {"settings": settings, "mappings": {"properties": fields}})[0] == 200
    assert _request(conn, "GET", f"/{analyzed}/_mapping")[1][analyzed]["mappings"]["properties"] == {
        **fields, "t": {"type": "text", "analyzer": "default"}}
    inside = _field_types(analyzed)
    assert [inside[field].get("search_dictionary") for field in ("t", "own")] == ["keyword", None]


def test_doc_values_are_shown_and_kept(conn, fresh_indices):
    name = fresh_indices("doc_values")
    fields = {"k": {"type": "keyword", "doc_values": False}, "n": {"type": "long", "doc_values": True},
              "t": {"type": "text", "doc_values": True}, "u": {"type": "text", "doc_values": False}}
    assert _request(conn, "PUT", f"/{name}", {"mappings": {"properties": fields}})[0] == 200
    assert _request(conn, "GET", f"/{name}/_mapping")[1][name]["mappings"]["properties"] == {
        "k": {"type": "keyword", "doc_values": False}, "n": {"type": "long"}, "t": {"type": "text", "doc_values": True},
        "u": {"type": "text"}}
    _refused(_request(conn, "PUT", f"/{name}/_mapping", {"properties": {"k": {"type": "keyword"}}}),
             "Cannot update parameter [doc_values]")
    assert _request(conn, "PUT", f"/{name}/_mapping", {"properties": {"t": {"type": "text"}}})[0] == 200
    assert _request(conn, "GET", f"/{name}/_mapping")[1][name]["mappings"]["properties"]["t"] == {"type": "text"}


def test_keyword_subfields_are_indexed(conn, fresh_indices):
    name = fresh_indices("subfields")
    raw = {"type": "keyword", "ignore_above": 3}
    fields = {"t": {"type": "text", "fields": {"raw": raw, "all": {"type": "keyword"},
                                               "off": {"type": "keyword", "index": False}}},
              "k": {"type": "keyword", "ignore_above": 3}, "o": {"type": "keyword", "ignore_above": 3, "index": False}}
    assert _request(conn, "PUT", f"/{name}", {"mappings": {"properties": fields}})[0] == 200
    assert _request(conn, "PUT", f"/{name}/_doc/1?refresh=true",
                    {"t": "abc", "k": "abc", "o": "abc", "late": "abc"})[0] == 201
    assert _request(conn, "PUT", f"/{name}/_doc/2?refresh=true",
                    {"t": "abcd", "k": "abcd", "o": "abcd", "late": "abcd"})[0] == 201
    fields["late"] = {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}}
    assert _request(conn, "GET", f"/{name}/_mapping")[1][name]["mappings"]["properties"] == fields

    def indexed():
        inside = _field_types(name)
        return {path for field, own in inside.items()
                for path, it in ((field, own), *((f"{field}.{sub}", it) for sub, it in own.get("fields", {}).items()))
                if it.get("indexed")}

    assert indexed() == {"t", "t.raw", "t.all", "k", "late", "late.keyword"}
    for field in ("t.raw", "t.all", "t.off", "k", "o", "late.keyword"):
        short = field in ("t.raw", "k", "o")
        assert _found(conn, name, {"term": {field: "abc"}}) == "1", field
        assert _found(conn, name, {"term": {field: "abcd"}}) == ("" if short else "2"), field
    _refused(_request(conn, "PUT", f"/{name}/_mapping", {"properties": {"t": {
        "type": "text", "fields": {"raw": raw | {"index": False}}}}}),
             "Mapper for [t.raw] conflicts with existing mapper: Cannot update parameter [index] from [true] to [false]")
    changed = {"t": {"type": "text", "fields": {"raw": {"type": "keyword", "ignore_above": 4}, "new": {"type": "keyword"}}},
               "k": {"type": "keyword", "ignore_above": 4}}
    assert _request(conn, "PUT", f"/{name}/_mapping", {"properties": changed})[0] == 200
    assert indexed() == {"t", "t.all", "t.new", "late", "late.keyword"}
    for field in ("t.raw", "t.new", "k"):
        assert _found(conn, name, {"term": {field: "abcd"}}) == "2", field


OPTION_FIELDS = {
    "t": {"type": "text", "fields": {"ws": {"type": "text", "analyzer": "ws"}, "jm": {"type": "text", "similarity": "jm"}}},
    "bo": {"type": "text", "similarity": "boolean"},
    **{name: {"type": "text", "similarity": name} for name in ("lm", "jm", "df", "bm")},
    "nn": {"type": "text", "norms": False}, "fq": {"type": "text", "index_options": "freqs"},
    "dn": {"type": "text", "index_options": "docs", "norms": False},
    "k": {"type": "keyword", "similarity": "boolean"}, "n": {"type": "keyword", "normalizer": "lf"},
    "s": {"type": "text", "search_analyzer": "ws"}, "q": {"type": "text", "search_quote_analyzer": "ws"},
}
OPTION_SETTINGS = {
    "similarity": {"lm": {"type": "LMDirichlet", "mu": 20}, "jm": {"type": "LMJelinekMercer", "lambda": 0.4},
                   "df": {"type": "DFI", "independence_measure": "chisquared"}, "bm": {"type": "BM25", "k1": 2, "b": 0.3}},
    "analysis": {"normalizer": {"lf": {"type": "custom", "filter": ["lowercase", "asciifolding"]}},
                 "analyzer": {"ws": {"type": "custom", "tokenizer": "whitespace"}}},
}


@pytest.fixture(scope="module")
def option_index():
    import http.client
    conn = http.client.HTTPConnection(HOST, PORT, timeout=30)
    _authorize(conn)
    name = "drv_es_options"
    _request(conn, "DELETE", f"/{name}")
    status, body = _request(conn, "PUT", f"/{name}", {
        "settings": OPTION_SETTINGS, "mappings": {"properties": OPTION_FIELDS}})
    assert status == 200, body
    lines = "".join(json.dumps(line) + "\n" for key, value in enumerate(
        ("fox", "fox fox dog", "Lazy dog and a fox", "Caf\u00e9 Noir", "a dog"), 1) for line in (
            {"index": {"_id": str(key)}}, dict.fromkeys(OPTION_FIELDS, value)))
    assert not _bulk(conn, name, lines, refresh=True)[1]["errors"]
    yield name
    conn.close()  # The server closes a connection that was idle for long.
    _request(conn, "DELETE", f"/{name}")


# As Elasticsearch scores them.
@pytest.mark.parametrize("query, expected", [
    ({"match": {"lm": "fox dog"}},
     {"1": 0.0822381, "2": 0.12860434, "3": 0.0, "5": 0.06595797}),
    ({"match": {"jm": "fox dog"}},
     {"1": 1.6486586, "2": 2.346602, "3": 1.3276054, "5": 1.2878543}),
    ({"match": {"df": "fox dog"}},
     {"1": 1.1091217, "2": 0.8857559, "3": 0.0, "5": 0.40209845}),
    ({"match": {"bm": "fox dog"}},
     {"1": 0.61464524, "2": 1.3131651, "3": 0.9099941, "5": 0.56507707}),
    ({"match": {"bo": "fox dog"}},
     {"1": 1.0, "2": 2.0, "3": 2.0, "5": 1.0}),
    ({"match": {"nn": "fox dog"}},
     {"1": 0.7203411, "2": 1.6165794, "3": 1.4406822, "5": 0.7203411}),
    ({"match": {"fq": "fox dog"}},
     {"1": 0.7203411, "2": 1.2174648, "3": 0.78250253, "5": 0.59518534}),
    ({"match": {"dn": "fox dog"}},
     {"1": 0.7079357, "2": 1.4158714, "3": 1.4158714, "5": 0.7079357}),
    ({"match_phrase": {"bm": "fox dog"}},
     {"2": 1.045814}),
    ({"match_phrase": {"bo": {"query": "fox dog", "boost": 3}}},
     {"2": 3.0}),
    ({"match_phrase": {"fq": "fox"}},
     {"1": 0.7203411, "2": 0.7103825, "3": 0.39125127}),
    ({"term": {"k": {"value": "fox", "boost": 2.5}}},
     {"1": 2.5}),
    ({"bool": {"should": [{"match": {"t": "fox"}}, {"match": {"jm": "dog"}}, {"term": {"k": "a dog"}}]}},
     {"1": 0.7203411, "2": 1.7219834, "3": 1.109091, "5": 2.2878542}),
    ({"term": {"n": "CAFÉ noir"}},
     {"4": 1.3862942}),
    ({"prefix": {"n": "CAF"}},
     {"4": 1.0}),
    ({"range": {"n": {"gte": "FOX", "lt": "G"}}},
     {"1": 1.0, "2": 1.0}),
    ({"match": {"s": "Lazy dog"}},
     {"2": 0.5070823, "3": 0.39125127, "5": 0.59518534}),
    ({"match": {"s": "Lazy"}},
     {}),
    ({"match": {"s": "fox fox"}},
     {"1": 1.4406822, "2": 1.420765, "3": 0.78250253}),
    ({"match_phrase": {"q": "Lazy dog"}},
     {}),
    ({"match_phrase": {"q": "fox dog"}},
     {"2": 1.0141646}),
    ({"match_phrase": {"q": "lazy dog"}},
     {"3": 1.3975463}),
    ({"match_phrase": {"q": "dog,"}},
     {}),
    ({"match": {"t.ws": "Lazy dog"}},
     {"2": 0.5070823, "3": 1.3975463, "5": 0.59518534}),
    ({"match": {"t.ws": "lazy"}},
     {}),
    ({"match_phrase": {"t.ws": "and a"}},
     {"3": 1.6417873}),
    ({"match": {"t.jm": "fox dog"}},
     {"1": 1.6486586, "2": 2.346602, "3": 1.3276054, "5": 1.2878543}),
])
def test_queries_follow_the_options_of_a_field(conn, option_index, query, expected):
    status, body = _search(conn, option_index, {"query": query, "explain": True})
    assert status == 200, body
    hits = body["hits"]["hits"]
    assert {h["_id"]: h["_score"] for h in hits} == pytest.approx(expected, rel=2e-5, abs=1e-6)
    for hit in hits:
        assert hit["_explanation"]["value"] == pytest.approx(hit["_score"])


def test_excluded_documents_add_no_score(conn, fresh_indices):
    name = fresh_indices("excluded")
    assert _request(conn, "PUT", f"/{name}", {"mappings": {"properties": {
        "k": {"type": "keyword"}, "n": {"type": "long"}}}})[0] == 200
    lines = "".join(json.dumps(line) + "\n" for key, doc in enumerate(({"k": "a"}, {"k": "a", "n": 1}, {"k": "a", "n": 2}))
                    for line in ({"index": {"_id": str(key)}}, doc))
    assert not _bulk(conn, name, lines, refresh=True)[1]["errors"]
    status, body = _search(conn, name, {"query": {"bool": {
        "must": [{"term": {"k": "a"}}],
        "must_not": [{"bool": {"should": [{"terms": {"n": [1]}}, {"ids": {"values": ["7"]}}]}}]}}})
    assert status == 200, body
    assert [(h["_id"], h["_score"]) for h in body["hits"]["hits"]] == [
        ("0", pytest.approx(0.13353139)), ("2", pytest.approx(0.13353139))]


def test_phrases_need_positions(conn, option_index):
    status, body = _search(conn, option_index, {"query": {"match_phrase": {"fq": "fox dog"}}})
    assert status == 400
    assert body["error"]["reason"] == (
        "failed to create query: field:[fq] was indexed without position data; cannot run PhraseQuery")


def test_normalized_values_sort_and_aggregate(conn, option_index):
    status, body = _search(conn, option_index, {"sort": ["n"], "aggs": {"a": {"terms": {"field": "n", "size": 1}}}})
    assert status == 200, body
    assert [h["sort"] for h in body["hits"]["hits"]] == [
        ["a dog"], ["cafe noir"], ["fox"], ["fox fox dog"], ["lazy dog and a fox"]]
    assert body["aggregations"]["a"]["buckets"] == [{"key": "a dog", "doc_count": 1}]


def test_scorers_of_sql_as_similarities(conn, fresh_indices):
    name = fresh_indices("scorers")
    calls = {"tfidf": ({"with_norms": True}, "tfidf(true)"), "indri_dirichlet": ({"mu": 30}, "indri_dirichlet(30)"),
             "idf": ({}, "idf()"), "raw_tf": ({}, "raw_tf()"), "raw_dl": ({}, "raw_dl()"), "raw_boost": ({}, "raw_boost()")}
    assert _request(conn, "PUT", f"/{name}", {
        "settings": {"similarity": {kind: {"type": kind, **given} for kind, (given, _) in calls.items()}},
        "mappings": {"properties": {kind: {"type": "text", "similarity": kind} for kind in calls}}})[0] == 200
    lines = "".join(json.dumps(line) + "\n" for key, value in enumerate(("fox", "fox fox dog", "a dog", "a"))
                    for line in ({"index": {"_id": str(key)}}, dict.fromkeys(calls, value)))
    assert not _bulk(conn, name, lines, refresh=True)[1]["errors"]
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        for kind, (_, call) in calls.items():
            expected = dict(pg.execute(
                f"""SELECT _id, bm25(t.tableoid) FROM es."{name}$text" t
                    WHERE ({kind} @@ 'fox dog')::boost(2)::score('{call}')""").fetchall())
            body = _search(conn, name, {"query": {"match": {kind: {"query": "fox dog", "boost": 2}}}})[1]
            assert {h["_id"]: h["_score"] for h in body["hits"]["hits"]} == pytest.approx(expected), kind
            assert len(expected) == 3


UNINDEXED = "Cannot search on field [{}] since it is not indexed nor has doc values."


def test_fields_without_an_index(conn, fresh_indices):
    name = fresh_indices("unindexed")
    assert _request(conn, "PUT", f"/{name}", {"mappings": {"properties": {
        "k": {"type": "keyword", "ignore_above": 9, "fields": {"raw": {"type": "keyword"}}},
        "a": {"type": "keyword"}, "c": {"type": "keyword", "index": False}, "s": {"type": "text"},
        "x": {"type": "long", "index": False, "doc_values": False}, "t": {"type": "text", "index": False}}}})[0] == 200
    lines = "".join(json.dumps(line) + "\n" for i, v in enumerate(("abcd", "abce", "abzz"), 1) for line in (
        {"index": {"_id": str(i)}}, {"k": v, "a": v, "c": v, "s": v, "x": i, "t": f"{v} x"}))
    assert not _bulk(conn, name, lines, refresh=True)[1]["errors"]

    def scores(query):
        status, body = _search(conn, name, {"query": query})
        assert status == 200, body
        return {h["_id"]: h["_score"] for h in body["hits"]["hits"]}

    closest = pytest.approx({"1": 0.9808291, "2": 0.7356219}, rel=2e-5)
    assert scores({"fuzzy": {"a": "abcd"}}) == closest
    assert scores({"query_string": {"query": "a:abcd~1"}}) == closest
    assert scores({"match": {"a": {"query": "abcd", "fuzziness": 2, "boost": 2}}}) == pytest.approx(
        {"1": 1.9616582, "2": 1.4712439, "3": 0.9808291}, rel=2e-5)
    assert scores({"term": {"c": "abcd"}}) == {"1": 1.0}
    assert scores({"exists": {"field": "c"}}) == {"1": 1.0, "2": 1.0, "3": 1.0}
    for query in ({"exists": {"field": "x"}}, {"exists": {"field": "t"}}, {"terms": {"x": []}},
                  *({"query_string": {"query": text}} for text in ("t:abcd", "x:1", "t:abc*", "_exists_:t"))):
        assert scores(query) == {}, query
    for query in ("abcd", "t:abcd OR s:abcd"):
        assert scores({"query_string": {"query": query}}).keys() == {"1"}, query
    for field, query in (
            ("x", {"term": {"x": 1}}), ("x", {"terms": {"x": [1]}}), ("x", {"range": {"x": {"gte": 1}}}),
            ("t", {"match": {"t": "abcd"}}), ("t", {"prefix": {"t": "a"}}), ("t", {"regexp": {"t": "a.*"}}),
            ("t", {"multi_match": {"query": "abcd", "fields": ["s", "t"]}}),
            ("t", {"query_string": {"query": "abcd", "fields": ["t", "a"]}}),
            ("t", {"query_string": {"query": "abcd", "default_field": "t"}}),
            ("t", {"simple_query_string": {"query": "abcd", "fields": ["a", "t"]}})):
        status, body = _search(conn, name, {"query": query})
        assert status == 400, query
        assert UNINDEXED.format(field) in body["error"]["reason"], query
    for field in ("c", "k", "k.raw"):
        status, body = _search(conn, name, {"query": {"fuzzy": {field: "abcd"}}})
        assert status == 400 and "is not supported yet" in body["error"]["reason"], body


def test_tables_made_with_sql_show_their_index(conn, fresh_indices):
    name = fresh_indices("sql_made")
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        pg.execute(f"CREATE TABLE es.{name} (_id TEXT PRIMARY KEY, t TEXT, k TEXT, u TEXT, n BIGINT, _source TEXT)")
        pg.execute(f"CREATE TEXT SEARCH DICTIONARY es.{name}_words AS split_text(case := 'lower') WITH (frequency, position)")
        pg.execute(f"CREATE INDEX {name}_idx ON es.{name} USING inverted (t {name}_words, k)")
        assert _request(conn, "GET", f"/{name}/_mapping")[1][name]["mappings"] == {"dynamic": "false", "properties": {
            "t": {"type": "text"}, "k": {"type": "keyword"}, "u": {"type": "keyword", "index": False},
            "n": {"type": "long", "index": False}}}
        assert _field_types(name)["t"] == {"type": "text", "indexed": True, "dictionary": f"{name}_words"}
        pg.execute(f"DROP TABLE es.{name}")
        pg.execute(f"DROP TEXT SEARCH DICTIONARY es.{name}_words")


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
    ({"analyzer": "folding", "search_analyzer": "stop"}, "[search_analyzer] on field [f] is not supported yet"),
    ({"analyzer": None}, "[analyzer] on mapper [f] of type [text] must not have a [null] value"),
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
     {"s": {"type": "text", "norms": False}, "x_y": {**TEXT, "norms": False}}),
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
    ({"hidden": "x"}, "Failed to parse value [x] as only [true] or [false] are allowed."),
    ({"mapping.total_fields.limit": "x"}, "Failed to parse value [x] for setting [index.mapping.total_fields.limit]"),
    ({"sort.order": "asc"}, "setting [index.sort.order] requires [index.sort.field] to be configured"),
    ({"sort": {"field": "a", "order": ["asc", "x"]}}, "Illegal sort order:x"),
    ({"max_result_window": 0}, "Failed to parse value [0] for setting [index.max_result_window] must be >= 1"),
    ({"max_result_window": 2147483648}, "must be <= 2147483647"),
    ({"max_result_window": "x"}, "Failed to parse value [x] for setting [index.max_result_window]"),
    ({"mapping.ignore_malformed": "yes"}, "Failed to parse value [yes] as only [true] or [false] are allowed."),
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


@pytest.mark.parametrize("kind", ["min", "max", "avg", "sum"])
def test_keyword_field_refuses_metrics(conn, strict, kind):
    _refused(_search(conn, strict, {"aggs": {"a": {kind: {"field": "tag"}}}}),
             f"Field [tag] of type [keyword] is not supported for aggregation [{kind}]")


def test_text_field_refuses_url_sort(conn, strict):
    _refused(_request(conn, "GET", f"/{strict}/_search?sort=title:desc"),
             "Fielddata is disabled on [title]")


@pytest.mark.parametrize("body, reason", [
    (None, "body or source parameter is required"),
    ({}, "no documents to get"),
    ({"ids": []}, "no documents to get"),
    ({"ids": ["1"]}, "1: index is missing for doc 0;"),
    ({"docs": [{}]}, "1: index is missing for doc 0; 2: id is missing for doc 0;"),
    ({"docs": [{"_index": "a", "_id": None}]}, "id is missing for doc 0"),
    ({"docs": [{"_index": "a", "_id": "1", "routing": "x"}]}, "[routing]"),
    ({"docs": [{"_index": "a", "_id": "1", "stored_fields": 1}]},
     "[stored_fields]"),
    ({"ids": [[1]]}, "[ids]"),
    ({"bogus": 1}, "[bogus]"),
])
def test_mget_refuses(conn, body, reason):
    status, response = _request(conn, "POST", "/_mget", body)
    assert status == 400, response
    assert reason in response["error"]["reason"]


# --- _delete_by_query --------------------------------------------------------


def _delete_by_query(conn, index, body=None, qs=""):
    return _request(conn, "POST", f"/{index}/_delete_by_query{qs}", body)


@pytest.mark.parametrize("query, left", [
    ({"match": {"title": "quick"}}, "2"),
    ({"term": {"author": "aesop"}}, "3"),
    ({"bool": {"must": {"match": {"title": "quick"}},
               "filter": {"range": {"year": {"lt": 1950}}}}}, "23"),
    ({"bool": {"must_not": {"exists": {"field": "rating"}}}}, "1"),
    ({"match_all": {}}, ""),
    ({"term": {"author": "nobody"}}, "123"),
])
def test_delete_by_query(conn, corpus, query, left):
    deleted = 3 - len(left)
    status, body = _delete_by_query(conn, corpus, {"query": query},
                                    "?refresh=true&conflicts=proceed")
    assert status == 200, body
    assert body.pop("took") >= 0
    assert body == {
        "timed_out": False, "total": deleted, "deleted": deleted,
        "batches": 1 if deleted else 0, "version_conflicts": 0, "noops": 0,
        "retries": {"bulk": 0, "search": 0}, "throttled_millis": 0,
        "requests_per_second": -1.0, "throttled_until_millis": 0,
        "failures": []}
    assert _found(conn, corpus, {"match_all": {}}) == left
    assert _found(conn, corpus, {"prefix": {"title": ""}}) == left


def test_delete_by_query_max_docs(conn, corpus):
    query = {"query": {"match_all": {}}}
    status, body = _delete_by_query(conn, corpus, query, "?max_docs=1")
    assert (status, body["deleted"]) == (200, 1), body
    status, body = _delete_by_query(
        conn, corpus, {"query": {"prefix": {"title": ""}}, "max_docs": 1,
                       "conflicts": "abort"}, "?max_docs=1&scroll_size=1")
    assert (status, body["deleted"], body["batches"]) == (200, 1, 1), body
    assert _request(conn, "GET", f"/{corpus}/_count")[1]["count"] == 1


def test_delete_by_query_client(client, corpus):
    body = client.delete_by_query(index=corpus, refresh=True,
                                  query={"term": {"author": "aesop"}})
    assert body["deleted"] == 2


def test_delete_by_query_beside_writes(index):
    import http.client

    def connect():
        return _authorize(http.client.HTTPConnection(HOST, PORT, timeout=600))

    def write(worker):
        own = connect()
        for n in range(40):
            status, body = _request(own, "PUT", f"/{index}/_doc/{n % 8}",
                                    {"year": worker})
            assert status in (200, 201), body

    def delete(_):
        own = connect()
        for _ in range(10):
            status, body = _delete_by_query(own, index,
                                            {"query": {"match_all": {}}})
            assert status == 200, body
            assert body["version_conflicts"] == 0

    with ThreadPoolExecutor(4) as pool:
        runs = [pool.submit(write, n) for n in range(2)]
        runs += [pool.submit(delete, n) for n in range(2)]
        for run in runs:
            run.result()


@pytest.mark.parametrize("body, qs, reason", [
    (None, "", "query is missing"),
    ({}, "", "query is missing"),
    ({"query": {"match_all": {}}, "max_docs": 3}, "?max_docs=2",
     "two different values [2] and [3]"),
    ({"query": {"match_all": {}}, "max_docs": 0}, "", "[max_docs] should be"),
    ({"query": {"match_all": {}}}, "?max_docs=-1", "cannot be negative"),
    ({"query": {"match_all": {}}}, "?max_docs=x", "Failed to parse int"),
    ({"query": {"match_all": {}}}, "?scroll_size=0", "[scroll_size]"),
    ({"query": {"match_all": {}}}, "?conflicts=bad", "but was [bad]"),
    ({"query": {"match_all": {}}, "conflicts": "bad"}, "", "but was [bad]"),
    ({"query": {"match_all": {}}}, "?refresh=wait_for", "[wait_for]"),
    ({"query": {"match_all": {}}}, "?routing=a", "[routing]"),
    ({"query": {"match_all": {}}}, "?wait_for_completion=false",
     "[wait_for_completion]"),
    ({"query": {"match_all": {}}, "slice": {"id": 0, "max": 2}}, "", "[slice]"),
    ({"query": {"match_all": {}}, "size": 1}, "", "[size]"),
    ({"query": {"nested": {"path": "x"}}}, "", "[nested]"),
])
def test_delete_by_query_refuses(conn, corpus, body, qs, reason):
    status, response = _delete_by_query(conn, corpus, body, qs)
    assert status == 400, response
    assert reason in response["error"]["reason"]
    assert _request(conn, "GET", f"/{corpus}/_count")[1]["count"] == 3


def test_delete_by_query_missing_index(conn):
    status, body = _delete_by_query(conn, "drv_es_missing",
                                    {"query": {"match_all": {}}})
    assert status == 404
    assert body["error"]["type"] == "index_not_found_exception"


# --- _update_by_query --------------------------------------------------------


def _update_by_query(conn, index, body=None, qs="?refresh=true"):
    return _request(conn, "POST", f"/{index}/_update_by_query{qs}", body)


@pytest.fixture()
def rewritten(conn, fresh_indices):
    """Four documents with fields that the mapping gets afterwards."""
    name = fresh_indices("rewritten")
    assert _request(conn, "PUT", f"/{name}", {"mappings": {"dynamic": False, "properties": {
        "title": {"type": "keyword"}, "v": {"type": "dense_vector", "dims": 2}}}})[0] == 200
    _write(conn, name, [{"title": f"Quick {n}", "year": 2000 + n, "v": [1, n], "o": {"k": "ü"}} for n in range(4)])
    assert _request(conn, "PUT", f"/{name}/_mapping", {"properties": {
        "title": {"type": "keyword", "fields": {"words": {"type": "text"}}},
        "year": {"type": "long"}}})[0] == 200
    return name


def test_update_by_query_picks_up_the_mapping(conn, rewritten):
    before = [_request(conn, "GET", f"/{rewritten}/_doc/{n}")[1]["_source"] for n in range(4)]
    words, years = {"match": {"title.words": "quick"}}, {"range": {"year": {"gte": 2000}}}
    assert _count(conn, rewritten, years) == 0
    status, body = _update_by_query(conn, rewritten, {"query": {"terms": {"title": ["Quick 1", "Quick 2"]}}})
    assert status == 200, body
    assert body.pop("took") >= 0
    assert body == {
        "timed_out": False, "total": 2, "updated": 2, "deleted": 0, "batches": 1,
        "version_conflicts": 0, "noops": 0, "retries": {"bulk": 0, "search": 0},
        "throttled_millis": 0, "requests_per_second": -1.0,
        "throttled_until_millis": 0, "failures": []}
    assert _found(conn, rewritten, years) == "12"
    status, body = _update_by_query(conn, rewritten)
    assert (status, body["updated"]) == (200, 4), body
    assert _count(conn, rewritten, words) == _count(conn, rewritten, years) == 4
    assert [_request(conn, "GET", f"/{rewritten}/_doc/{n}")[1]["_source"] for n in range(4)] == before
    status, body = _search(conn, rewritten, {"knn": {"field": "v", "query_vector": [1, 3], "k": 1, "num_candidates": 4}})
    assert [hit["_id"] for hit in body["hits"]["hits"]] == ["3"], body


def test_update_by_query_maps_new_fields(conn, rewritten):
    assert _request(conn, "PUT", f"/{rewritten}/_mapping", {"dynamic": True})[0] == 200
    status, body = _update_by_query(conn, rewritten, {"query": {"term": {"title": "Quick 1"}}})
    assert (status, body["updated"]) == (200, 1), body
    properties = _request(conn, "GET", f"/{rewritten}/_mapping")[1][rewritten]["mappings"]["properties"]
    assert "o" in properties, properties


def test_update_by_query_limits(conn, rewritten):
    status, body = _update_by_query(conn, rewritten, {"max_docs": 3}, "?refresh=true&scroll_size=2&conflicts=proceed")
    assert (status, body["total"], body["updated"], body["batches"]) == (200, 3, 3, 2), body
    assert _count(conn, rewritten, {"exists": {"field": "year"}}) == 3
    status, body = _update_by_query(conn, rewritten, None, "?q=title:nothing")
    assert (status, body["total"], body["updated"], body["batches"]) == (200, 0, 0, 0), body


def test_update_by_query_reports_the_document(conn, fresh_indices):
    name = fresh_indices("unfit")
    assert _request(conn, "PUT", f"/{name}", {"mappings": {"dynamic": False}})[0] == 200
    _write(conn, name, [{"n": 1}, {"n": "one"}, {"n": 3}])
    assert _request(conn, "PUT", f"/{name}/_mapping", {"properties": {"n": {"type": "long"}}})[0] == 200
    status, body = _update_by_query(conn, name)
    assert (status, body["total"], body["updated"]) == (400, 3, 0), body
    failure, = body["failures"]
    assert (failure["index"], failure["id"], failure["status"]) == (name, "1", 400)
    assert failure["cause"]["type"] == "document_parsing_exception", failure
    assert _count(conn, name, {"exists": {"field": "n"}}) == 0


def test_update_by_query_through_an_alias(conn, rewritten):
    assert _aliases(conn, {"add": {"index": rewritten, "alias": "drv_ubq", "filter": {"term": {"title": "Quick 3"}}}})[0] == 200
    status, body = _update_by_query(conn, "drv_ubq")
    assert (status, body["updated"]) == (200, 1), body
    assert _found(conn, rewritten, {"exists": {"field": "year"}}) == "3"


def test_by_query_date_math_through_an_alias(conn, fresh_indices):
    name, copy = fresh_indices("dated"), fresh_indices("dated_copy")
    assert _request(conn, "PUT", f"/{name}", {"mappings": {"properties": {"d": {"type": "date"}}}})[0] == 200
    _write(conn, name, [{"d": "2001-01-01"}, {"d": "2003-05-01"}, {"d": "2100-01-01"}])
    past = {"range": {"d": {"lt": "now/d"}}}
    assert _aliases(conn, {"add": {"index": name, "alias": "drv_past", "filter": past}})[0] == 200
    status, body = _update_by_query(conn, "drv_past")
    assert (status, body["updated"]) == (200, 2), body
    status, body = _reindex(conn, {"index": "drv_past", "query": {"range": {"d": {"gte": "2004-01-01||-1y/y"}}}}, copy)
    assert (status, body["created"]) == (200, 1), body
    assert set(_documents(conn, copy)) == {"1"}


@pytest.mark.parametrize("body, qs, reason", [
    ({"script": {"source": "ctx._source.n = 1"}}, "", "[script]"),
    ({"max_docs": 0}, "", "[max_docs] should be"),
    ({"slice": {"id": 0, "max": 2}}, "", "[slice]"),
    (None, "?pipeline=p", "[pipeline]"),
    (None, "?slices=2", "[slices]"),
    (None, "?wait_for_completion=false", "[wait_for_completion]"),
])
def test_update_by_query_refuses(conn, corpus, body, qs, reason):
    status, answer = _update_by_query(conn, corpus, body, qs)
    assert status == 400, answer
    assert reason in answer["error"]["reason"]


@contextlib.contextmanager
def _role(name, *grants):
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        pg.execute(f"DROP ROLE IF EXISTS {name}")
        pg.execute(f"CREATE ROLE {name} LOGIN PASSWORD 'drv_es_pw'")
        pg.execute(f"GRANT USAGE ON SCHEMA es TO {name}")
        own = http.client.HTTPConnection(HOST, PORT, timeout=600)
        credentials = base64.b64encode(f"{name}:drv_es_pw".encode()).decode()

        def request(method, path, body=None):
            own.request(method, path, body=json.dumps(body) if body else None,
                        headers={"Authorization": f"Basic {credentials}", "Content-Type": "application/json"})
            response = own.getresponse()
            return response.status, json.loads(response.read())

        try:
            for grant in grants:
                pg.execute(f"GRANT {grant} TO {name}")
            yield pg, request
        finally:
            own.close()
            pg.execute(f"DROP OWNED BY {name}")
            pg.execute(f"DROP ROLE {name}")


def test_update_by_query_privileges(rewritten):
    with _role("drv_es_ubq", f'SELECT ON es."{rewritten}"') as (pg, request):
        status, body = request("POST", f"/{rewritten}/_update_by_query")
        assert status == 403, body
        pg.execute(f'GRANT UPDATE ON es."{rewritten}" TO drv_es_ubq')
        status, body = request("POST", f"/{rewritten}/_update_by_query")
        assert (status, body["updated"]) == (200, 4), body


# --- _reindex ----------------------------------------------------------------


def _reindex(conn, source, dest, qs="?refresh=true", **body):
    source = source if isinstance(source, dict) else {"index": source}
    dest = dest if isinstance(dest, dict) else {"index": dest}
    return _request(conn, "POST", f"/_reindex{qs}", {"source": source, "dest": dest, **body})


def _documents(conn, index):
    status, body = _search(conn, index, {"size": 100})
    assert status == 200, body
    return {hit["_id"]: hit["_source"] for hit in body["hits"]["hits"]}


@pytest.fixture()
def copied(conn, fresh_indices):
    """Two sources, where `_id` 2 is in both, and the name of a missing index."""
    a, b, dest = (fresh_indices(name) for name in ("copy_a", "copy_b", "copy_dest"))
    _write(conn, a, [{"title": f"a {n}", "n": n, "o": {"x": n, "y": 1}} for n in range(3)])
    for n in (2, 3):
        assert _request(conn, "PUT", f"/{b}/_doc/{n}?refresh=true", {"title": f"b {n}", "extra": True})[0] == 201
    return a, b, dest


def test_reindex(conn, copied):
    a, _, dest = copied
    status, body = _reindex(conn, a, dest)
    assert status == 200, body
    assert body.pop("took") >= 0
    assert body == {
        "timed_out": False, "total": 3, "updated": 0, "created": 3, "deleted": 0,
        "batches": 1, "version_conflicts": 0, "noops": 0,
        "retries": {"bulk": 0, "search": 0}, "throttled_millis": 0,
        "requests_per_second": -1.0, "throttled_until_millis": 0, "failures": []}
    assert _documents(conn, dest) == _documents(conn, a)
    assert _found(conn, dest, {"match": {"title": "a"}}) == "012"
    assert _found(conn, dest, {"range": {"n": {"gte": 1}}}) == "12"
    status, body = _reindex(conn, {"index": a, "size": 1}, dest)
    assert (status, body["created"], body["updated"], body["batches"]) == (200, 0, 3, 3), body


def test_reindex_several_indices(conn, copied):
    a, b, dest = copied
    status, body = _reindex(conn, [a, b], dest)
    assert (status, body["total"], body["created"], body["updated"]) == (200, 5, 4, 1), body
    assert _documents(conn, dest)["2"] == {"title": "b 2", "extra": True}
    assert _found(conn, dest, {"term": {"extra": True}}) == "23"


def test_reindex_a_part(conn, copied):
    a, _, dest = copied
    source = {"index": a, "query": {"range": {"n": {"gte": 1}}}, "_source": ["title", "o.x"]}
    status, body = _reindex(conn, source, dest, max_docs=1)
    assert (status, body["total"], body["created"]) == (200, 1, 1), body
    status, body = _reindex(conn, source, dest)
    assert (status, body["total"], body["created"], body["updated"]) == (200, 2, 1, 1), body
    assert _documents(conn, dest) == {str(n): {"title": f"a {n}", "o": {"x": n}} for n in (1, 2)}
    assert "n" not in _request(conn, "GET", f"/{dest}/_mapping")[1][dest]["mappings"]["properties"]
    status, body = _reindex(conn, {"index": a, "_source": {"excludes": ["title", "o"]}}, dest)
    assert status == 200, body
    assert _documents(conn, dest) == {str(n): {"n": n} for n in range(3)}


def test_reindex_changes_types(conn, copied):
    a, _, dest = copied
    assert _request(conn, "PUT", f"/{dest}", {"mappings": {"dynamic": False, "properties": {
        "title": {"type": "keyword", "fields": {"words": {"type": "text"}}}, "n": {"type": "keyword"},
        "late": {"type": "date"}}}})[0] == 200
    status, body = _reindex(conn, a, dest)
    assert (status, body["created"]) == (200, 3), body
    assert _found(conn, dest, {"term": {"n": "1"}}) == "1"
    assert _found(conn, dest, {"match": {"title.words": "a"}}) == "012"
    assert _documents(conn, dest) == _documents(conn, a)


def test_reindex_vectors(conn, fresh_indices):
    source, dest = fresh_indices("vec_a"), fresh_indices("vec_b")
    mapping = {"mappings": {"properties": {"v": {"type": "dense_vector", "dims": 2}}}}
    for name in (source, dest):
        assert _request(conn, "PUT", f"/{name}", mapping)[0] == 200
    _write(conn, source, [{"v": [1, n], "n": n} for n in range(3)])
    status, body = _reindex(conn, source, dest)
    assert (status, body["created"]) == (200, 3), body
    status, body = _search(conn, dest, {"knn": {"field": "v", "query_vector": [1, 2], "k": 1, "num_candidates": 3},
                                        "_source": {"exclude_vectors": False}})
    assert [hit["_source"] for hit in body["hits"]["hits"]] == [{"v": [1, 2], "n": 2}], body


def test_reindex_conflicts(conn, copied):
    a, b, dest = copied
    create = {"index": dest, "op_type": "create"}
    assert _reindex(conn, {"index": a, "query": {"term": {"n": 2}}}, create)[1]["created"] == 1
    status, body = _reindex(conn, a, create)
    assert (status, body["total"], body["created"], body["version_conflicts"]) == (409, 3, 0, 1), body
    failure, = body["failures"]
    assert (failure["index"], failure["id"], failure["status"]) == (dest, "2", 409)
    assert failure["cause"]["type"] == "version_conflict_engine_exception"
    assert list(_documents(conn, dest)) == ["2"]
    status, body = _reindex(conn, [a, b], create, conflicts="proceed")
    assert (status, body["total"], body["created"], body["version_conflicts"]) == (200, 5, 3, 2), body
    assert _documents(conn, dest)["2"]["title"] == "a 2"


def test_reindex_nothing(conn, copied):
    a, _, dest = copied
    for source in ("drv_es_nothing*", {"index": a, "query": {"term": {"n": 77}}}):
        status, body = _reindex(conn, source, dest)
        assert (status, body["total"], body["created"], body["batches"]) == (200, 0, 0, 0), body
        assert _request(conn, "GET", f"/{dest}")[0] == 404
    status, body = _reindex(conn, "drv_es_missing", dest)
    assert (status, body["error"]["type"]) == (404, "index_not_found_exception"), body


def test_reindex_documents_without_fields(conn, fresh_indices):
    source, dest = fresh_indices("bare_a"), fresh_indices("bare_b")
    _write(conn, source, [{}, {"n": None}])
    status, body = _reindex(conn, source, dest)
    assert (status, body["created"]) == (200, 2), body
    assert _documents(conn, dest) == {"0": {}, "1": {"n": None}}


def test_reindex_reports_the_document(conn, copied):
    a, _, dest = copied
    assert _request(conn, "PUT", f"/{dest}", {"mappings": {"properties": {"title": {"type": "long"}}}})[0] == 200
    status, body = _reindex(conn, a, dest)
    assert (status, body["total"], body["created"]) == (400, 3, 0), body
    failure, = body["failures"]
    assert (failure["index"], failure["cause"]["type"]) == (dest, "document_parsing_exception"), failure
    assert _request(conn, "PUT", f"/{dest}/_mapping", {"dynamic": "strict"})[0] == 200
    status, body = _reindex(conn, {"index": a, "_source": ["n"]}, dest)
    assert status == 400, body
    assert body["failures"][0]["cause"]["type"] == "strict_dynamic_mapping_exception", body
    assert _documents(conn, dest) == {}


def test_reindex_aliases(conn, copied):
    a, b, dest = copied
    _write(conn, dest, [])
    assert _request(conn, "PUT", f"/{dest}")[0] == 200
    assert _aliases(conn, {"add": {"index": a, "alias": "drv_re_part", "filter": {"term": {"n": 1}}}},
                    {"add": {"index": dest, "alias": "drv_re_dest"}},
                    {"add": {"indices": [a, b], "alias": "drv_re_both"}})[0] == 200
    status, body = _reindex(conn, "drv_re_part", "drv_re_dest", "?refresh=true&require_alias=true")
    assert (status, body["created"]) == (200, 1), body
    assert list(_documents(conn, dest)) == ["1"]
    status, body = _reindex(conn, a, dest, "?require_alias=true")
    assert status == 404 and "[require_alias]" in body["error"]["reason"], body
    status, body = _reindex(conn, dest, "drv_re_both")
    assert status == 400 and "no write index" in body["error"]["reason"], body
    # Into its own source.
    for source, target in ((a, a), ("drv_es_dynamic_copy_*", a), ("drv_re_part", a), (dest, "drv_re_dest"),
                           ([b, "drv_re_both"], a)):
        status, body = _reindex(conn, source, target)
        assert status == 400, (source, target, body)
        assert "reindex cannot write into an index its reading from" in body["error"]["reason"], body
    assert len(_documents(conn, a)) == 3


@pytest.mark.parametrize("change, qs, reason", [
    ({"source": {}}, "", "1: use _all if you really want"),
    ({"source": {"index": []}}, "", "1: use _all if you really want"),
    ({"dest": {}}, "", "1: index must be specified;"),
    ({"source": {}, "dest": {}}, "", "2: index must be specified;"),
    ({"script": {"source": "ctx.op = 'noop'"}}, "", "[script]"),
    ({"foo": 1}, "", "[reindex] unknown field [foo]"),
    ({"size": 1}, "", "[reindex] unknown field [size]"),
    ({"conflicts": "bad"}, "", "but was [bad]"),
    ({"max_docs": 0}, "", "[max_docs] should be"),
    ({"max_docs": 3}, "?max_docs=2", "two different values [2] and [3]"),
    ({"source": {"index": "x", "remote": {"host": "http://x:9200"}}}, "", "[remote]"),
    ({"source": {"index": "x", "slice": {"id": 0, "max": 2}}}, "", "[slice]"),
    ({"source": {"index": "x", "sort": ["n"]}}, "", "[sort]"),
    ({"source": {"index": "x", "foo": 1}}, "", "in [foo]"),
    ({"source": {"index": "x", "size": 0}}, "", "[size] cannot be [0]"),
    ({"source": {"index": "x", "_source": False}}, "", "_source:false is not supported"),
    ({"dest": {"index": "x", "pipeline": "p"}}, "", "[pipeline]"),
    ({"dest": {"index": "x", "op_type": "bad"}}, "", "found: [bad]"),
    ({"dest": {"index": "x", "version_type": "external"}}, "", "[version_type]"),
    ({"dest": {"index": "x", "routing": "=x"}}, "", "[routing]"),
    ({"dest": {"index": "x", "routing": "x"}}, "", "routing must be unset"),
    ({"dest": {"index": "x", "foo": 1}}, "", "[dest] unknown field [foo]"),
    ({}, "?slices=2", "[slices]"),
    ({}, "?wait_for_completion=false", "[wait_for_completion]"),
    ({}, "?conflicts=proceed", "[conflicts]"),
    ({}, "?refresh=wait_for", "[wait_for]"),
])
def test_reindex_refuses(conn, copied, change, qs, reason):
    a, _, dest = copied
    status, body = _request(conn, "POST", f"/_reindex{qs}", {"source": {"index": a}, "dest": {"index": dest}, **change})
    assert status == 400, body
    assert reason in body["error"]["reason"]
    assert _request(conn, "GET", f"/{dest}")[0] == 404


def test_reindex_without_a_body(conn):
    status, body = _request(conn, "POST", "/_reindex")
    assert (status, body["error"]["reason"]) == (400, "request body is required")


def test_reindex_quotes_names(conn, copied):
    a, _, dest = copied
    for name in ("""x"y""", "x'y", "x') --"):
        status, body = _reindex(conn, name, dest)
        assert status == 404, body
        status, body = _reindex(conn, a, name)
        assert status in (200, 400), body
        if status == 200:
            assert _request(conn, "DELETE", "/" + quote(name, safe=""))[0] == 200
    name = """o'"x"""
    _write(conn, a, [{name: "v'\"x"}], status=200)
    status, body = _reindex(conn, {"index": a, "_source": [name], "query": {"match": {name: "v'"}}}, dest)
    assert status == 200, body


def test_reindex_privileges(conn, copied):
    a, _, dest = copied
    body = {"source": {"index": a}, "dest": {"index": dest}}
    assert _request(conn, "PUT", f"/{dest}", {"mappings": {"properties": {"title": {"type": "long"}}}})[0] == 200
    with _role("drv_es_reindex") as (pg, request):
        assert request("POST", "/_reindex", body)[0] in (403, 404)
        pg.execute(f'GRANT SELECT ON es."{a}" TO drv_es_reindex')
        # Nothing of the destination's mapping shows.
        status, answer = request("POST", "/_reindex", body)
        assert status == 403 and "failures" not in answer, answer
        pg.execute(f'REVOKE SELECT ON es."{a}" FROM drv_es_reindex')
        pg.execute(f'GRANT INSERT, UPDATE, SELECT ON es."{dest}" TO drv_es_reindex')
        status, answer = request("POST", "/_reindex", body)
        assert status in (403, 404) and "failures" not in answer, answer
        pg.execute(f'GRANT SELECT ON es."{a}" TO drv_es_reindex')
        only = {**body, "source": {"index": a, "query": {"term": {"n": 77}}}}
        status, answer = request("POST", "/_reindex", only)
        assert (status, answer["total"]) == (200, 0), answer
        status, answer = request("POST", "/_reindex", {**body, "dest": {"index": "drv_es_denied"}})
        assert status == 403, answer
        # An index that the role can't see isn't taken for a missing one.
        pg.execute(f'REVOKE ALL ON es."{dest}" FROM drv_es_reindex')
        pg.execute("GRANT CREATE ON SCHEMA es TO drv_es_reindex")
        status, answer = request("POST", "/_reindex", body)
        assert (status, answer["error"]["type"]) == (400, "resource_already_exists_exception"), answer


def test_reindex_beside_writes(conn, copied):
    a, _, dest = copied
    assert _request(conn, "PUT", f"/{dest}")[0] == 200

    def connect():
        return _authorize(http.client.HTTPConnection(HOST, PORT, timeout=600))

    def write(worker):
        own = connect()
        for n in range(30):
            status, body = _request(own, "PUT", f"/{dest}/_doc/{n % 3}", {f"w{worker}": n})
            assert status in (200, 201), body

    def copy(_):
        own = connect()
        for _ in range(8):
            status, body = _reindex(own, a, dest, "")
            assert (status, body["total"]) == (200, 3), body

    with ThreadPoolExecutor(4) as pool:
        for run in [pool.submit(write, n) for n in range(2)] + [pool.submit(copy, n) for n in range(2)]:
            run.result()


@pytest.mark.parametrize("path, body", [
    ("/{0}/_update_by_query", {}),
    ("/_reindex", {"source": {"index": "{0}"}, "dest": {"index": "{1}"}}),
    ("/{0}/_delete_by_query", {"query": {"match_all": {}}}),
])
def test_by_query_defaults(conn, copied, path, body):
    a, _, dest = copied
    path = path.format(a)
    body = json.loads(json.dumps(body).replace("{0}", a).replace("{1}", dest))
    for qs, reason in (("slices=2", "[slices]"), ("slices=0", "[slices]"), ("requests_per_second=500", "[requests_per_second]"),
                       ("requests_per_second=x", "[requests_per_second]"), ("wait_for_completion=false", "[wait_for_completion]")):
        status, answer = _request(conn, "POST", f"{path}?{qs}", body)
        assert status == 400 and reason in answer["error"]["reason"], (qs, answer)
    for qs in ("slices=1", "slices=auto&requests_per_second=-1&wait_for_completion=true"):
        status, answer = _request(conn, "POST", f"{path}?{qs}", body)
        assert status == 200, (qs, answer)


def test_by_query_gives_up_beside_a_steady_writer(fresh_indices):
    names = [fresh_indices(name) for name in ("steady_a", "steady_b", "steady_c", "steady_d")]
    source, updated, copied, deleted = names
    count = 100_000

    def connect():
        return _authorize(http.client.HTTPConnection(HOST, PORT, timeout=600))

    def request(method, path, body=None):
        return _request(connect(), method, path, body)

    for name in names:
        assert request("PUT", f"/{name}", {"mappings": {"properties": {
            "k": {"type": "keyword"}, "t": {"type": "text"}, "n": {"type": "long"}}}})[0] == 200
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        text = "repeat('fox ' || i || ' ', 20)"
        for name in names:
            pg.execute(f"""INSERT INTO es."{name}" (_id, k, t, n, _source) SELECT i::text, 'k' || i, {text}, i,
                '{{"k":"k' || i || '","t":"' || {text} || '","n":' || i || '}}' FROM range({count}) r(i)""")
    stop = threading.Event()

    def write(name):
        own, n = connect(), 0
        while not stop.is_set():
            n += 1
            status, body = _request(own, "PUT", f"/{name}/_doc/1", {"k": "k1", "t": "fox", "n": n})
            assert status in (200, 201), body

    with ThreadPoolExecutor(8) as pool:
        writers = [pool.submit(write, name) for name in (updated, copied, deleted)]
        try:
            start = time.monotonic()
            large = [pool.submit(request, "POST", path, body) for path, body in (
                (f"/{updated}/_update_by_query?conflicts=proceed", None),
                ("/_reindex", {"source": {"index": source}, "dest": {"index": copied}}),
                (f"/{deleted}/_delete_by_query", {"query": {"match": {"t": "fox"}}}))]
            status, body = request("POST", f"/{updated}/_update_by_query", {"query": {"term": {"k": "k1"}}})
            assert (status, body["updated"]) == (200, 1), body
            answers = [run.result() for run in large]
            assert time.monotonic() - start < 60
        finally:
            stop.set()
        for writer in writers:
            writer.result()
    for status, body in answers[:2]:
        assert (status, body["error"]["type"]) == (409, "version_conflict_engine_exception"), body
    # A delete can be faster than the writer.
    assert answers[2][0] in (200, 409), answers[2]
    left = count if answers[2][0] == 409 else 1
    for name, documents in ((updated, count), (copied, count), (deleted, left)):
        assert request("POST", f"/{name}/_refresh")[0] == 200
        found = request("GET", f"/{name}/_count")[1]["count"]
        assert found == documents or (name == deleted and found == 0), name


def test_document_functions_are_not_for_sql():
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        for call in ("sdb_es_document('1', '{}')", "sdb_es_new_fields('{}')", "sdb_es_filter_source('{}')"):
            with pytest.raises(psycopg.errors.FeatureNotSupported):
                pg.execute(f"SELECT {call}")


# --- clauses, pages and deletes over subfields, aliases and several indices ---


@pytest.fixture()
def combined(conn, fresh_indices):
    """Two indices behind an alias; `t.k` ignores values longer than 5, or 3."""
    names = tuple(fresh_indices(x) for x in ("comb_a", "comb_b"))
    values = ["fox", "Quick", "elephant", "", None]
    for name, limit in zip(names, (5, 3)):
        assert _request(conn, "PUT", f"/{name}", {
            "aliases": {"drv_comb": {}, f"{name}_al": {}},
            "mappings": {"dynamic": False, "properties": {
                "t": {"type": "text", "fields": {
                    "k": {"type": "keyword", "ignore_above": limit}}},
                "d": {"type": "date"}, "f": {"type": "float"},
                "n": {"type": "integer"}, "b": {"type": "boolean"}}}})[0] == 200
        for i, value in enumerate(values):
            doc = {} if value is None else {
                "t": value, "n": i, "f": i / 10, "b": i % 2 == 0,
                "d": f"2026-09-01T00:00:00.{i // 2:03}Z", "o": {"x": i, "y": 0}}
            path = f"/{name}/_doc/{name[-1]}{i}?refresh=true"
            status, body = _request(conn, "PUT", path, doc)
            assert status == 201, body
    return names


@pytest.mark.parametrize("query, expected", [
    ({"terms": {"t.k": ["fox", "Quick", "elephant"]}}, "a0 a1 b0"),
    ({"terms": {"t.k": ["elephant"]}}, ""),
    ({"term": {"t.k": "Quick"}}, "a1"),
    ({"match": {"t.k": {"query": "Quick"}}}, "a1"),
    ({"exists": {"field": "t.k"}}, "a0 a1 a3 b0 b3"),
    ({"exists": {"field": "t"}}, "a0 a1 a2 a3 b0 b1 b2 b3"),
    ({"prefix": {"t.k": "Q"}}, "a1"),
    ({"prefix": {"t.k": {"value": "q", "case_insensitive": True}}}, "a1"),
    ({"prefix": {"t.k": "ele"}}, ""),
    ({"wildcard": {"t.k": "*u?c*"}}, "a1"),
    ({"wildcard": {"t.k": "*"}}, "a0 a1 a3 b0 b3"),
    ({"range": {"t.k": {"gte": "a"}}}, "a0 b0"),
    ({"multi_match": {"query": "Quick", "fields": ["t.k"]}}, "a1"),
    ({"ids": {"values": ["a1", "b2"]}}, "a1 b2"),
    ({"bool": {"must_not": {"terms": {"t.k": ["Quick", "elephant"]}}}},
     "a0 a2 a3 a4 b0 b1 b2 b3 b4"),
    ({"bool": {"must_not": {"term": {"t.k": "fox"}}}},
     "a1 a2 a3 a4 b1 b2 b3 b4"),
    ({"bool": {"must_not": {"prefix": {"t.k": "Q"}}}},
     "a0 a2 a3 a4 b0 b1 b2 b3 b4"),
    ({"bool": {"must_not": {"wildcard": {"t.k": "*x"}}}},
     "a1 a2 a3 a4 b1 b2 b3 b4"),
    ({"bool": {"must_not": {"exists": {"field": "t.k"}}}}, "a2 a4 b1 b2 b4"),
    ({"bool": {"must_not": {"range": {"t.k": {"gte": ""}}}}}, "a2 a4 b1 b2 b4"),
    ({"bool": {"must_not": {"term": {"t.nope": "x"}}, "must": {
        "match": {"t": "quick fox"}}}}, "a0 a1 b0 b1"),
])
def test_clauses_on_subfields(conn, combined, query, expected):
    status, body = _search(conn, "drv_comb", {"query": query, "size": 20})
    assert status == 200, body
    hits = body["hits"]["hits"]
    assert " ".join(sorted(hit["_id"] for hit in hits)) == expected
    assert body["hits"]["total"]["value"] == len(hits)
    for name in combined:
        wanted = [x for x in expected.split() if x[0] == name[-1]]
        status, body = _search(conn, name, {"query": query, "size": 20})
        assert sorted(hit["_id"] for hit in body["hits"]["hits"]) == wanted
        assert _request(conn, "POST", f"/{name}_al/_count",
                        {"query": query})[1]["count"] == len(wanted)


def test_scores_over_several_indices(conn, combined):
    query = {"query": {"match": {"t": "fox"}}}
    alone = [_search(conn, name, query)[1]["hits"]["max_score"] for name in combined]
    status, body = _search(conn, "drv_comb", query)
    assert status == 200, body
    assert sorted(hit["_score"] for hit in body["hits"]["hits"]) == sorted(alone)


@pytest.mark.parametrize("sort", [
    [{"n": "asc"}], [{"n": "desc"}], [{"t.k": "asc"}], [{"t.k": "desc"}],
    [{"d": "asc"}], [{"b": "desc"}], [{"f": "desc"}]])
def test_search_after_over_several_indices(conn, combined, sort):
    a, b = combined
    everything = {"sort": [*sort, {"_id": "desc"}], "size": 20}
    for index in ("drv_comb", f"{b},{a}", f"{a}_al"):
        wanted = _search(conn, index, everything)[1]["hits"]["hits"]
        got = []
        while True:
            after = {"search_after": got[-1]["sort"]} if got else {}
            status, body = _search(conn, index, everything | {"size": 3} | after)
            assert status == 200, body
            assert body["hits"]["total"]["value"] == len(wanted)
            if not body["hits"]["hits"]:
                break
            got += body["hits"]["hits"]
            assert len(got) <= len(wanted)
        assert got == wanted


def test_date_sort_leaves_ties_to_the_next_field(conn, combined):
    status, body = _search(conn, "drv_comb", {
        "sort": ["d", {"n": "desc"}, "_id"], "size": 4, "query": {"exists": {"field": "d"}}})
    assert [hit["_id"] for hit in body["hits"]["hits"]] == ["a1", "b1", "a0", "b0"]


def test_search_after_refuses_different_types(conn, pair):
    status, body = _search(conn, ",".join(pair), {"sort": ["views"], "search_after": [5]})
    assert status == 400, body
    assert "type differs between the indices" in body["error"]["reason"]


def test_source_filter_over_several_indices(conn, combined):
    status, body = _search(conn, "drv_comb", {
        "query": {"ids": {"values": ["a1", "b2"]}}, "_source": ["o.x", "n"]})
    assert status == 200, body
    assert {hit["_id"]: hit["_source"] for hit in body["hits"]["hits"]} == {
        "a1": {"n": 1, "o": {"x": 1}}, "b2": {"n": 2, "o": {"x": 2}}}
    alias = f"{combined[0]}_al"
    status, body = _request(conn, "GET", f"/{alias}/_doc/a1?_source_excludes=o,t,d")
    assert (status, body["_index"]) == (200, combined[0])
    assert body["_source"] == {"n": 1, "f": 0.1, "b": False}
    assert _request(conn, "GET", f"/{alias}/_source/a1?_source=n") == (200, {"n": 1})


def test_msearch_over_several_indices(conn, combined):
    a, b = combined
    status, body = _msearch(
        conn, "/_msearch",
        {"index": "drv_comb"}, {"query": {"exists": {"field": "t.k"}}, "size": 0},
        {"index": [b, a]}, {"sort": [{"n": "desc"}], "size": 1, "_source": "n"},
        {"index": f"{a},drv_nope", "ignore_unavailable": True}, {"size": 0},
        {"index": f"{a},drv_nope"}, {},
        {"index": "drv_es_nope*"}, {},
        {"index": "drv_es_nope*", "allow_no_indices": "false"}, {},
        {"index": "*comb_a", "expand_wildcards": ["none"]}, {})
    assert status == 200, body
    counted, page, some, missing, none, strict, plain = body["responses"]
    assert counted["hits"]["total"]["value"] == 5
    assert counted["_shards"]["total"] == 2
    assert page["hits"]["hits"][0]["sort"] == [3]
    assert page["hits"]["hits"][0]["_source"] == {"n": 3}
    assert some["hits"]["total"]["value"] == 5
    assert [x["status"] for x in (missing, none, strict, plain)] == [404, 200, 404, 404]
    assert none["hits"]["total"]["value"] == 0
    status, body = _msearch(conn, "/_msearch?ignore_unavailable=true",
                            {"index": "drv_nope"}, {})
    assert (status, body["responses"][0]["status"]) == (200, 200), body


def test_plain_total_without_an_index(conn):
    status, body = _request(
        conn, "GET", "/drv_es_nope*/_search?rest_total_hits_as_int=true")
    assert (status, body["hits"]["total"], body["_shards"]["total"]) == (200, 0, 0)


@pytest.mark.parametrize("limit, total", [
    (None, (3, "eq")), (True, (3, "eq")), (2, (2, "gte")), (3, (3, "eq")),
    (4, (3, "eq")), (0, (0, "gte")), ("true", (3, "eq")), ("2", (2, "gte")),
    (2.7, (2, "gte")), (False, None), (-1, None), ("false", None)])
def test_track_total_hits(conn, corpus, limit, total):
    want = total and {"value": total[0], "relation": total[1]}
    body = {} if limit is None else {"track_total_hits": limit}
    for extra in ({}, {"size": 0}, {"size": 1}, {"size": 2, "from": 1}, {"from": 9},
                  {"query": {"match": {"title": "quick lazy"}}, "size": 1},
                  {"sort": ["year", "_id"], "size": 1, "search_after": [1900, "1"]}):
        status, answer = _search(conn, corpus, body | extra)
        assert status == 200, answer
        assert answer["hits"].get("total") == want
    if limit in (True, False, None, 2, -1):
        qs = "" if limit is None else f"?track_total_hits={json.dumps(limit)}"
        status, answer = _search(conn, corpus, {"track_total_hits": 1} if qs else {}, qs)
        assert (status, answer["hits"].get("total")) == (200, want)
    status, answer = _search(conn, corpus, body, "?rest_total_hits_as_int=true")
    if limit in (None, True, "true"):
        assert (status, answer["hits"]["total"]) == (200, 3)
    elif total is None:
        assert (status, answer["hits"]["total"]) == (200, -1)
    else:
        assert status == 400
        assert "tracking of total hits is not accurate" in answer["error"]["reason"]


@pytest.mark.parametrize("limit, kind, reason", [
    (-2, "illegal_argument_exception", "must be positive or equals to -1, got -2"),
    ("abc", "number_format_exception", 'For input string: "abc"'),
    (None, "parsing_exception", "Unknown key for a VALUE_NULL in [track_total_hits]"),
    ([1], "parsing_exception", "Unknown key for a START_ARRAY in [track_total_hits]"),
    (1 << 40, "illegal_argument_exception", "track_total_hits")])
def test_track_total_hits_refuses(conn, corpus, limit, kind, reason):
    status, body = _search(conn, corpus, {"track_total_hits": limit})
    assert (status, body["error"]["type"]) == (400, kind)
    assert reason in body["error"]["reason"]


def test_track_total_hits_in_the_url_and_scroll(conn, corpus):
    for value in ("", "abc", "1.5", "-2"):
        status, body = _search(conn, corpus, {}, f"?track_total_hits={value}")
        assert status == 400 and "[track_total_hits]" in body["error"]["reason"]
    for value in ({"track_total_hits": False}, {"track_total_hits": 2}, {"size": 0}):
        status, body = _search(conn, corpus, value, "?scroll=1m")
        assert status == 400 and "scroll context" in body["error"]["reason"]
    status, body = _search(conn, corpus, {"track_total_hits": True}, "?scroll=1m")
    assert (status, body["hits"]["total"]["value"]) == (200, 3)
    status, body = _search(conn, "drv_es_nope*", {"track_total_hits": False})
    assert status == 200 and "total" not in body["hits"]
    status, body = _search(conn, "drv_es_nope*", {"bogus": 1})
    assert status == 400


def test_doc_sort(conn, corpus):
    everything = _search(conn, corpus, {"sort": ["_doc"], "size": 2, "from": 1})[1]["hits"]
    assert [hit["sort"] for hit in everything["hits"]] == [[1], [2]]
    assert _found(conn, corpus, {"match_all": {}}) == "".join(
        sorted(hit["_id"] for hit in _search(conn, corpus, {"sort": "_doc"})[1]["hits"]["hits"]))
    _refused(_search(conn, corpus, {"sort": ["_doc"], "search_after": [1]}), "sort by [_shard_doc], or use a scroll")
    everything = _search(conn, corpus, {"sort": ["_shard_doc"]})[1]["hits"]
    assert everything["max_score"] is None
    keys = [hit["sort"] for hit in everything["hits"]]
    assert keys == sorted(keys) and len(keys) == 3
    assert all(hit["_score"] is None for hit in everything["hits"])
    ids = [hit["_id"] for hit in everything["hits"]]
    for query in ({"match_all": {}}, {"match": {"title": "the"}}):
        for order in ("asc", "desc"):
            got = []
            while True:
                after = {"search_after": got[-1]["sort"]} if got else {}
                status, body = _search(conn, corpus, {
                    "query": query, "sort": [{"_shard_doc": order}], "size": 1} | after)
                assert status == 200, body
                if not body["hits"]["hits"]:
                    break
                got += body["hits"]["hits"]
            assert [hit["_id"] for hit in got] == (ids if order == "asc" else ids[::-1])
    status, body = _search(conn, corpus, {"sort": [{"year": "desc"}, "_doc"]})
    assert [hit["sort"][0] for hit in body["hits"]["hits"]] == [1950, 1950, 1900]
    status, body = _search(conn, corpus, {"sort": ["_shard_doc"], "search_after": ["x"]})
    assert status == 400
    pages = [_search(conn, corpus, {"sort": ["_doc"], "size": 2}, "?scroll=1m")[1]]
    while pages[-1]["hits"]["hits"]:
        pages.append(_request(conn, "POST", "/_search/scroll", {
            "scroll_id": pages[-1]["_scroll_id"]})[1])
    assert [hit["sort"] for page in pages for hit in page["hits"]["hits"]] == [
        [0], [1], [2]]


def test_doc_sort_over_several_indices(conn, combined):
    status, body = _search(conn, "drv_comb", {"sort": ["_doc", "n"], "size": 20})
    hits = body["hits"]["hits"]
    assert status == 200 and len(hits) == 10
    assert [hit["sort"][0] for hit in hits] == sorted(hit["sort"][0] for hit in hits)


def test_range_on_text_compares_terms(conn, corpus):
    for bounds, expected in (
            ({"gte": "quick"}, "1 2 3"), ({"gt": "the"}, "3"),
            ({"gte": "br", "lt": "c"}, "1"), ({"gte": "Quick"}, "1 2 3"),
            ({"lt": "Quick"}, ""), ({"gte": "sl", "lte": "sleeps"}, "2"),
            ({"gte": "br", "lt": "bs", "gt": "c"}, ""), ({"gt": "c", "gte": "br", "lt": "bs"}, "1"),
            ({"gte": "br z", "lt": "bs"}, "1"), ({}, "1 2 3"), ({"gte": None}, "1 2 3")):
        query = {"range": {"title": bounds}}
        status, body = _search(conn, corpus, {"query": query})
        assert status == 200, body
        hits = body["hits"]["hits"]
        assert " ".join(sorted(hit["_id"] for hit in hits)) == expected, bounds
        assert {hit["_score"] for hit in hits} <= {1.0}
        rest = _search(conn, corpus, {"query": {"bool": {"must_not": query}}})[1]
        assert rest["hits"]["total"]["value"] == 3 - len(hits)


@pytest.mark.parametrize("body", [
    {"bogus": 1}, {"query": {"bogus": {}}}, {"aggs": {"a": {"bogus": {}}}},
    {"aggs": {"a": {}}}, {"size": -1}, {"from": -1}, {"track_total_hits": -2},
    {"sort": [{"year": "up"}]}, {"search_after": []}, {"search_after": 1},
    {"sort": ["year"], "search_after": [1], "from": 1},
    {"query": {"terms": {"year": 1}}}, {"query": {}}, {"query": None},
    {"query": {"range": {"year": {"gte": 1}, "rating": {"gte": 1}}}},
    '{"query":', "[]", "{} x"])
def test_msearch_fails_whole_for_malformed_bodies(conn, corpus, body):
    for index in (corpus, "drv_es_missing"):
        status, answer = _msearch(conn, "/_msearch", {"index": corpus}, {},
                                  {"index": index}, body)
        assert status == 400 and "error" in answer, answer


@pytest.mark.parametrize("body", [
    {"size": 10001}, {"sort": ["nope"]}, {"sort": ["title"]}, {"search_after": [1]},
    {"query": {"term": {"year": "abc"}}}, {"query": {"fuzzy": {"year": "x"}}},
    {"aggs": {"a": {"min": {"field": "title"}}}}])
def test_msearch_keeps_other_answers(conn, corpus, body):
    status, answer = _msearch(conn, "/_msearch", {"index": corpus}, {},
                              {"index": corpus}, body)
    assert status == 200, answer
    assert [item["status"] for item in answer["responses"]] == [200, 400]


def test_msearch_refuses_an_inexact_plain_total(conn, corpus):
    status, body = _msearch(conn, "/_msearch?rest_total_hits_as_int=true",
                            {"index": corpus}, {"track_total_hits": 2})
    assert status == 400 and "got 2" in body["error"]["reason"]


def _aggregate(conn, index, agg, query=None):
    status, body = _search(conn, index, {
        "size": 0, "aggs": {"a": agg}} | ({"query": query} if query else {}))
    assert status == 200, body
    return body["aggregations"]["a"]


def test_filter_aggregation(conn, combined):
    a, b = combined
    text = {"match": {"t": "quick"}}
    for index, times in ((a, 1), ("drv_comb", 2)):
        for query, count in (({"match_all": {}}, 5), (text, 1), ({"term": {"nope": 1}}, 0),
                             ({"range": {"n": {"gte": 2}}}, 2),
                             ({"bool": {"must_not": text}}, 4)):
            assert _aggregate(conn, index, {"filter": query}) == {"doc_count": count * times}
        assert _aggregate(conn, index, {"filter": {"range": {"n": {"gte": 1}}}},
                          {"match": {"t": "fox quick"}}) == {"doc_count": times}


def test_filters_aggregation(conn, combined):
    few, text = {"range": {"n": {"lt": 2}}}, {"match": {"t": "quick"}}
    count = lambda n: {"doc_count": n}
    for index, times in ((combined[0], 1), ("drv_comb", 2)):
        for agg, buckets in (
                ({"filters": {"x": few, "b": text}}, {"b": count(times), "x": count(2 * times)}),
                ({"filters": [few, text]}, [count(2 * times), count(times)]),
                ({"filters": {"x": text}, "other_bucket": True},
                 {"x": count(times), "_other_": count(4 * times)}),
                ({"filters": [text], "other_bucket_key": "rest"}, [count(times), count(4 * times)]),
                ({"filters": {"x": text}, "other_bucket_key": "rest", "other_bucket": False},
                 {"x": count(times)}),
                ({"filters": {"x": text}, "other_bucket_key": "rest", "keyed": False},
                 [{"key": "x"} | count(times), {"key": "rest"} | count(4 * times)])):
            answer = _aggregate(conn, index, {"filters": agg})
            assert answer == {"buckets": buckets}
            assert list(answer["buckets"]) == list(buckets)
    assert _aggregate(conn, "drv_comb", {"filters": {"filters": {"x": few}, "other_bucket": True}},
                      text) == {"buckets": {"x": count(2), "_other_": count(0)}}


def test_missing_aggregation(conn, combined):
    a, _ = combined
    for field, count in (("n", 1), ("t.k", 2), ("d", 1), ("nope", 5)):
        assert _aggregate(conn, a, {"missing": {"field": field}}) == {"doc_count": count}
    assert _aggregate(conn, "drv_comb", {"missing": {"field": "t.k"}}) == {"doc_count": 5}
    assert _aggregate(conn, "drv_comb", {"missing": {"field": "n"}},
                      {"match": {"t": "fox"}}) == {"doc_count": 0}


def test_stats_aggregation(conn, combined):
    a, _ = combined
    for index, times in ((a, 1), ("drv_comb", 2)):
        assert _aggregate(conn, index, {"stats": {"field": "n"}}) == {
            "count": 4 * times, "min": 0.0, "max": 3.0, "avg": 1.5, "sum": 6.0 * times}
        assert _aggregate(conn, index, {"stats": {"field": "b"}}) == {
            "count": 4 * times, "min": 0.0, "max": 1.0, "avg": 0.5, "sum": 2.0 * times,
            "min_as_string": False, "max_as_string": True, "avg_as_string": True,
            "sum_as_string": True}
    dates = _aggregate(conn, a, {"stats": {"field": "d"}})
    assert dates["min_as_string"] == "2026-09-01T00:00:00.000Z"
    assert dates["max_as_string"] == "2026-09-01T00:00:00.001Z"
    assert dates["sum_as_string"].startswith("2196-")
    empty = {"count": 0, "min": None, "max": None, "avg": None, "sum": 0.0}
    assert _aggregate(conn, a, {"stats": {"field": "nope"}}) == empty
    assert _aggregate(conn, a, {"stats": {"field": "d"}}, {"term": {"n": 9}}) == empty


def _fill(conn, index, docs):
    lines = "".join(f'{{"index":{{}}}}\n{json.dumps(doc)}\n' for doc in docs)
    status, body = _bulk(conn, index, lines, refresh=True)
    assert status == 200 and not body["errors"], body


def _under(agg, **aggs):
    return agg | {"aggs": aggs}


@pytest.fixture()
def sales(conn, fresh_indices):
    """Two indices behind an alias, the second without `shop`."""
    names = tuple(fresh_indices(x) for x in ("sales_a", "sales_b"))
    for name, shop in zip(names, ({"shop": {"type": "keyword"}}, {})):
        assert _request(conn, "PUT", f"/{name}", {
            "aliases": {"drv_sales": {}}, "mappings": {"dynamic": False, "properties": shop | {
                "tag": {"type": "keyword"}, "t": {"type": "text"}, "d": {"type": "date"},
                "n": {"type": "integer"}, "f": {"type": "double"},
                "ok": {"type": "boolean"}}}})[0] == 200
    docs = [("a", "x", 1, "01-05", True), ("a", "x", 2, "01-20", False), ("a", "y", 3, "03-01", True),
            ("b", "y", 4, "01-06", None), ("b", "z", 5, "03-02", False), ("c", "z", 6, "03-03", True),
            ("d", None, 7, "03-04", True), (None, "x", 8, None, True)]
    for name in names:
        _fill(conn, name, ({"shop": shop, "tag": tag, "n": n, "f": n / 4, "ok": ok,
                            "t": f"word{n % 2} all", "d": day and f"2026-{day}T10:00:00Z"}
                           for shop, tag, n, day, ok in docs))
    return names


def _keys(agg, inner=None):
    return [(b["key"], b["doc_count"]) + ((_keys(b[inner]),) if inner else ())
            for b in agg["buckets"]]


def test_metrics_inside_buckets(conn, sales):
    metrics = {"avg": {"avg": {"field": "n"}}, "days": {"max": {"field": "d"}},
               "ok": {"stats": {"field": "ok"}}, "tags": {"cardinality": {"field": "tag"}}}
    agg = _aggregate(conn, sales[0], _under({"terms": {"field": "shop", "size": 2}}, **metrics))
    assert agg["sum_other_doc_count"] == 2
    a, b = agg["buckets"]
    assert (a["key"], a["doc_count"], a["avg"], a["tags"]) == ("a", 3, {"value": 2.0}, {"value": 2})
    assert a["days"]["value_as_string"] == "2026-03-01T10:00:00.000Z"
    assert (a["ok"]["count"], a["ok"]["sum"]) == (3, 2.0)
    assert (b["key"], b["ok"]["count"], b["ok"]["max_as_string"]) == ("b", 1, False)

    lone = _aggregate(conn, sales[0], _under({"terms": {"field": "n", "size": 4}}, **metrics))
    assert lone["buckets"][3]["ok"] == {
        "count": 0, "min": None, "max": None, "avg": None, "sum": 0.0}


def test_buckets_inside_buckets(conn, sales):
    tags = {"terms": {"field": "tag", "size": 1}}
    shops = _aggregate(conn, sales[0], _under({"terms": {"field": "shop"}}, i=tags))
    assert _keys(shops, "i") == [("a", 3, [("x", 2)]), ("b", 2, [("y", 1)]), ("c", 1, [("z", 1)]),
                                 ("d", 1, [])]
    assert [b["i"]["sum_other_doc_count"] for b in shops["buckets"]] == [1, 1, 0, 0]

    months = {"date_histogram": {"field": "d", "calendar_interval": "month"}}
    january, march = 1767225600000, 1772323200000
    agg = _aggregate(conn, sales[0], _under(
        months, i=_under({"terms": {"field": "shop"}}, i=tags, m={"sum": {"field": "n"}}), ok={
            "terms": {"field": "ok"}}))
    assert _keys(agg, "i") == [(january, 3, [("a", 2), ("b", 1)]),
                               (march, 4, [("a", 1), ("b", 1), ("c", 1), ("d", 1)])]
    assert _keys(agg, "ok") == [(january, 3, [(0, 1), (1, 1)]), (march, 4, [(1, 3), (0, 1)])]
    assert [(_keys(b["i"]), b["m"]["value"]) for m in agg["buckets"] for b in m["i"]["buckets"]] == [
        ([("x", 2)], 3), ([("y", 1)], 4), ([("y", 1)], 3), ([("z", 1)], 5), ([("z", 1)], 6), ([], 7)]


def test_filters_around_and_inside_buckets(conn, sales):
    odd, low = {"match": {"t": "word1"}}, {"range": {"n": {"lt": 4}}}
    shops, total = {"terms": {"field": "shop", "size": 2}}, {"sum": {"field": "n"}}
    both = {"filters": {"filters": {"odd": odd, "low": low}, "other_bucket_key": "rest"}}
    buckets = _aggregate(conn, sales[0], _under(both, i=_under(shops, s=total), s=total))["buckets"]
    assert {key: (b["doc_count"], b["s"]["value"], _keys(b["i"]), b["i"]["sum_other_doc_count"])
            for key, b in buckets.items()} == {
        "odd": (4, 16, [("a", 2), ("b", 1)], 1), "low": (3, 6, [("a", 3)], 0),
        "rest": (3, 18, [("b", 1), ("c", 1)], 0)}
    assert [b["s"]["value"] for b in buckets["odd"]["i"]["buckets"]] == [4, 5]

    inside = _aggregate(conn, sales[0], _under(shops, i=_under(both, s=total)))["buckets"]
    assert [{key: (b["doc_count"], b["s"]["value"]) for key, b in shop["i"]["buckets"].items()}
            for shop in inside] == [{"odd": (2, 4), "low": (3, 6), "rest": (0, 0)},
                                    {"odd": (1, 5), "low": (0, 0), "rest": (1, 4)}]

    for root, count, keys in (({"filter": odd}, 4, [("a", 2), ("b", 1)]),
                              ({"missing": {"field": "tag"}}, 1, [("d", 1)]),
                              ({"filter": {"term": {"n": 99}}}, 0, [])):
        agg = _aggregate(conn, sales[0], _under(root, i=shops, m={"min": {"field": "n"}}))
        assert (agg["doc_count"], _keys(agg["i"])) == (count, keys)
        assert (agg["m"]["value"] is None) == (count == 0)
        deep = _aggregate(conn, sales[0], _under({"filter": {"match_all": {}}}, i=_under(root, i=shops)))
        assert (deep["i"]["doc_count"], _keys(deep["i"]["i"])) == (count, keys)


def test_buckets_inside_buckets_over_indices(conn, sales):
    agg = _aggregate(conn, "drv_sales", _under(
        {"terms": {"field": "tag"}}, i=_under({"terms": {"field": "shop"}}, s={"sum": {"field": "n"}}),
        s={"sum": {"field": "n"}}))
    assert _keys(agg, "i") == [("x", 6, [("a", 2)]), ("y", 4, [("a", 1), ("b", 1)]),
                               ("z", 4, [("b", 1), ("c", 1)])]
    assert [b["s"]["value"] for b in agg["buckets"]] == [22, 14, 22]


def test_equal_counts_are_in_the_order_of_their_keys(conn, sales):
    agg = _aggregate(conn, sales[0], _under({"terms": {"field": "n", "size": 3}}, i=_under(
        {"filter": {"match_all": {}}}, i={"terms": {"field": "tag"}})))
    assert [key for key, _ in _keys(agg)] == [1, 2, 3]
    agg = _aggregate(conn, "drv_sales", _under({"filter": {"match_all": {}}}, i=_under(
        {"terms": {"field": "ok"}}, i={"terms": {"field": "n", "size": 3}})))
    assert [[key for key, _ in _keys(b["i"])] for b in agg["i"]["buckets"]] == [[1, 3, 6], [2, 5]]


@pytest.fixture()
def plan_of(conn):
    """The plan of the statement for the only aggregation of a request."""
    settings = ("enable_logging", "logging_level", "logging_mode", "logging_storage", "enabled_log_types")
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        before = [pg.execute(f"SHOW {name}").fetchone()[0] for name in settings]
        pg.execute("CALL enable_logging('QueryLog', storage = 'memory')")

        def plan(index, agg):
            answer = _aggregate(conn, index, agg)
            sql, = pg.execute("SELECT message FROM sdb_logs WHERE regexp_matches(message, "
                              "'^(WITH g AS|SELECT .* AS a0 FROM) ') ORDER BY timestamp DESC LIMIT 1").fetchone()
            return "\n".join(row[-1] for row in pg.execute("EXPLAIN " + sql)), answer
        try:
            yield plan
        finally:
            for name, value in reversed(list(zip(settings, before))):
                pg.execute(f"SET {name} = '{value}'")


def _scans(plan):
    return len(re.findall(r"(?<!CTE_)\b\w*(?<!CTE_)SCAN\b", plan))


def test_a_tree_of_aggregations_reads_an_index_once(plan_of, sales):
    tree = _under({"terms": {"field": "tag"}}, s={"stats": {"field": "n"}}, i=_under(
        {"filters": {"filters": {"a": {"term": {"ok": True}}, "b": {"match_all": {}}}}},
        i=_under({"terms": {"field": "ok"}}, m={"avg": {"field": "f"}})))
    for index, scans in ((sales[0], 1), ("drv_sales", 2)):
        plan, _ = plan_of(index, tree)
        assert _scans(plan) == scans, plan


def test_aggregations_read_only_indices_with_the_field(plan_of, sales):
    empty = {"count": 0, "min": None, "max": None, "avg": None, "sum": 0.0}
    for agg, value in (("avg", {"value": None}), ("sum", {"value": 0.0}), ("value_count", {"value": 0}),
                       ("cardinality", {"value": 0}), ("stats", empty)):
        plan, answer = plan_of("drv_sales", {agg: {"field": "nope"}})
        assert (_scans(plan), answer) == (0, value), plan
    plan, answer = plan_of("drv_sales", {"avg": {"field": "nope", "missing": 3}})
    assert (_scans(plan), answer) == (2, {"value": 3.0}), plan
    plan, answer = plan_of("drv_sales", {"cardinality": {"field": "shop"}})
    assert (_scans(plan), answer) == (1, {"value": 4}), plan


def test_aggregations_on_a_field_that_no_index_has(conn, sales):
    nope, empty = {"field": "nope"}, {
        "doc_count_error_upper_bound": 0, "sum_other_doc_count": 0, "buckets": []}
    for index, count in ((sales[0], 8), ("drv_sales", 16)):
        for agg, answer in (
                ({"terms": nope}, empty), ({"terms": nope | {"include": "a.*"}}, empty),
                ({"terms": nope | {"missing": "x"}}, empty | {"buckets": [{"key": "x", "doc_count": count}]}),
                ({"terms": nope | {"missing": 7}}, empty | {"buckets": [{"key": "7", "doc_count": count}]}),
                ({"date_histogram": nope | {"calendar_interval": "day"}}, {"buckets": []}),
                ({"histogram": nope | {"interval": 5}}, {"buckets": []}),
                ({"max": nope}, {"value": None}), ({"value_count": nope}, {"value": 0}),
                ({"value_count": nope | {"missing": "x"}}, {"value": count}),
                ({"avg": nope | {"missing": 3}}, {"value": 3.0})):
            assert _aggregate(conn, index, agg) == answer, agg
        inside = _aggregate(conn, index, _under({"terms": {"field": "ok"}}, i={"terms": nope}, m={"min": nope}))
        assert all((b["i"], b["m"]) == (empty, {"value": None}) for b in inside["buckets"])
        for agg in ({"range": nope | {"ranges": [{"to": 5}]}}, {"avg": nope | {"missing": "x"}},
                    {"histogram": nope | {"interval": 5, "extended_bounds": {"min": 0, "max": 9}}}):
            status, body = _request(conn, "POST", f"/{index}/_search", {"aggs": {"x": agg}})
            assert (status, "no index has the field" in body["error"]["reason"]) == (400, True), body


@pytest.mark.parametrize("kind", ["date", "date_nanos"])
def test_date_histogram_over_indices_groups_by_position(conn, plan_of, fresh_indices, kind):
    names = [fresh_indices(x) for x in ("days_a", "days_b")]
    for name in names:
        assert _request(conn, "PUT", f"/{name}", {
            "mappings": {"properties": {"d": {"type": kind}}}})[0] == 200
        _fill(conn, name, [{"d": f"2026-01-0{day}T10:00:00Z"} for day in (1, 1, 2)] + [{}])
    first, second, morning = 1767225600000, 1767312000000, 36000000
    by_day = {"date_histogram": {"field": "d", "calendar_interval": "day"}}
    plan, answer = plan_of(",".join(names), by_day)
    assert "PERFECT_HASH_GROUP_BY" in plan, plan
    assert _keys(answer) == [(first, 4), (second, 2)]
    inside = _aggregate(conn, ",".join(names), _under(by_day, low={"min": {"field": "d"}}, i=by_day))
    assert _keys(inside, "i") == [(first, 4, [(first, 4)]), (second, 2, [(second, 2)])]
    assert [b["low"]["value"] for b in inside["buckets"]] == [first + morning, second + morning]


@pytest.mark.parametrize("params, keys", [
    ({"order": {"_key": "desc"}}, "d1 c1 b2 a3"),
    ({"order": {"_count": "ASC"}}, "c1 d1 b2 a3"),
    ({"order": [{"_count": "asc"}, {"_key": "desc"}]}, "d1 c1 b2 a3"),
    ({"order": {"low": "desc"}}, "d1 c1 b2 a3"),
    ({"order": {"low.value": "asc"}, "size": 2}, "a3 b2"),
    ({"order": {"odd>n.max": "desc"}}, "d1 b2 a3 c1"),
    ({"order": {"odd>n.min": "desc"}}, "c1 d1 b2 a3"),
    ({"order": {"odd": "desc"}}, "a3 b2 d1 c1"),
    ({"min_doc_count": 2}, "a3 b2"),
    ({"include": ["a", "c", "nope"]}, "a3 c1"),
    ({"include": "[ab]", "exclude": ["b"]}, "a3"),
    ({"exclude": "a|b"}, "c1 d1"),
    ({"include": []}, ""),
    ({"missing": "none"}, "a3 b2 c1 d1 none1"),
    ({"missing": "a"}, "a4 b2 c1 d1"),
    ({"shard_size": 100, "execution_hint": "map", "collect_mode": "breadth_first",
      "shard_min_doc_count": 0}, "a3 b2 c1 d1")])
def test_terms_parameters(conn, sales, params, keys):
    agg = _aggregate(conn, sales[0], _under(
        {"terms": {"field": "shop"} | params}, low={"min": {"field": "n"}},
        odd=_under({"filter": {"match": {"t": "word1"}}}, n={"stats": {"field": "n"}})))
    assert " ".join(f"{key}{count}" for key, count in _keys(agg)) == keys


def test_terms_parameters_by_type(conn, sales):
    by = lambda field, **params: _keys(
        _aggregate(conn, "drv_sales", {"terms": {"field": field} | params}))
    assert by("n", include=[1, "2", 99]) == [(1, 2), (2, 2)]
    assert by("n", exclude=[1, 2, 3, 4, 5, 6]) == [(7, 2), (8, 2)]
    assert by("ok", missing=False) == [(1, 10), (0, 6)]
    assert by("ok", include=["true"]) == [(1, 10)]
    assert by("d", include=["2026-01-05T10:00:00Z"]) == [(1767607200000, 2)]
    assert by("shop", missing="b") == [("b", 11), ("a", 3), ("c", 1), ("d", 1)]
    day = _aggregate(conn, sales[0], {"terms": {"field": "d", "size": 1, "format": "dd.MM.yyyy"}})
    assert day["buckets"][0]["key_as_string"] == "05.01.2026"
    lone = _aggregate(conn, sales[0], _under(
        {"terms": {"field": "tag", "missing": "-", "min_doc_count": 2}}, i={
            "terms": {"field": "shop", "min_doc_count": 2}}))
    assert _keys(lone, "i") == [("x", 3, [("a", 2)]), ("y", 2, []), ("z", 2, [])]
    assert (lone["sum_other_doc_count"], lone["buckets"][0]["i"]["sum_other_doc_count"]) == (0, 0)


def test_terms_of_normalized_keywords(conn, fresh_indices):
    """Values are compared as they are indexed, and those of the request aren't normalized."""
    name = fresh_indices("normalized")
    fields = {"fold": {"type": "keyword", "normalizer": "fold"}, "cut": {"type": "keyword", "ignore_above": 3},
              "short": {"type": "keyword", "normalizer": "fold", "ignore_above": 3},
              "t": {"type": "text", "fields": {"raw": {"type": "keyword", "normalizer": "fold"}}}}
    assert _request(conn, "PUT", f"/{name}", {"settings": NORMALIZERS, "mappings": {"properties": fields}})[0] == 200
    _fill(conn, name, [dict.fromkeys(fields, value) for value in ("Red", "RED", "r\u00e9d", "Green", "a")] + [{}])
    by = lambda field, **params: _keys(_aggregate(conn, name, {"terms": {"field": field} | params}))
    assert by("fold") == by("t.raw") == [("red", 3), ("a", 1), ("green", 1)]
    assert by("short") == [("red", 3), ("a", 1)]
    assert by("cut") == [("RED", 1), ("Red", 1), ("a", 1), ("r\u00e9d", 1)]
    assert by("fold", include=["RED", "green"]) == [("green", 1)]
    assert by("t.raw", exclude="r.*") == [("a", 1), ("green", 1)]
    assert by("short", missing="Longer") == [("red", 3), ("Longer", 2), ("a", 1)]
    agg = _aggregate(conn, name, _under(
        {"filters": {"filters": {"red": {"term": {"fold": "R\u00c9D"}}, "none": {"bool": {"must_not": [{"exists": {"field": "short"}}]}}}}},
        s={"terms": {"field": "short"}}, c={"value_count": {"field": "cut"}}, m={"missing": {"field": "short"}}))["buckets"]
    assert (_keys(agg["red"]["s"]), agg["red"]["c"]["value"], agg["red"]["m"]["doc_count"]) == ([("red", 3)], 3, 0)
    assert (agg["none"]["doc_count"], agg["none"]["m"]["doc_count"], agg["none"]["c"]["value"]) == (2, 2, 0)


def test_metrics_of_missing_values(conn, sales):
    ok = {"field": "ok", "missing": True}
    assert _aggregate(conn, sales[0], {"value_count": ok}) == {"value": 8}
    assert _aggregate(conn, sales[0], {"sum": ok})["value"] == 6
    assert _aggregate(conn, "drv_sales", {"value_count": {"field": "shop", "missing": "x"}}) == {"value": 16}


def _starts(agg):
    return [(b["key_as_string"], b["doc_count"]) for b in agg["buckets"]]


@pytest.mark.parametrize("params, buckets", [
    ({"calendar_interval": "month", "min_doc_count": 0, "format": "yyyy-MM"},
     [("2026-01", 3), ("2026-02", 0), ("2026-03", 4)]),
    ({"calendar_interval": "month", "min_doc_count": 0, "format": "yyyy-MM", "order": {"_key": "desc"}},
     [("2026-03", 4), ("2026-02", 0), ("2026-01", 3)]),
    ({"calendar_interval": "month", "min_doc_count": 4, "format": "yyyy-MM"}, [("2026-03", 4)]),
    ({"calendar_interval": "month", "format": "yyyy-MM", "order": {"_count": "desc"}},
     [("2026-03", 4), ("2026-01", 3)]),
    ({"calendar_interval": "quarter", "format": "yyyy-MM",
      "extended_bounds": {"min": "2025-11", "max": "2026-07"}},
     [("2025-10", 0), ("2026-01", 7), ("2026-04", 0), ("2026-07", 0)]),
    ({"calendar_interval": "month", "offset": "+2d", "format": "yyyy-MM-dd"},
     [("2026-01-03", 3), ("2026-02-03", 2), ("2026-03-03", 2)]),
    ({"calendar_interval": "month", "time_zone": "America/New_York"},
     [("2026-01-01T00:00:00.000-05:00", 3), ("2026-03-01T00:00:00.000-05:00", 4)]),
    ({"calendar_interval": "year", "time_zone": "+05:30", "format": "date_time"}, [("2026-01-01T00:00:00.000+05:30", 7)]),
    ({"calendar_interval": "year", "time_zone": "+05:30", "format": "basic_date_time_no_millis"},
     [("20260101T000000+05:30", 7)]),
    ({"fixed_interval": "30d"}, [("2025-12-08T00:00:00.000Z", 2), ("2026-01-07T00:00:00.000Z", 1),
                                 ("2026-02-06T00:00:00.000Z", 4)]),
    ({"fixed_interval": "12h", "offset": "-1h", "time_zone": "+05:30", "min_doc_count": 2}, []),
    ({"calendar_interval": "year", "missing": "2024", "format": "yyyy"}, [("2024", 1), ("2026", 7)])])
def test_date_histogram_parameters(conn, sales, params, buckets):
    assert _starts(_aggregate(conn, sales[0], {"date_histogram": {"field": "d"} | params})) == buckets


def test_date_math_in_aggregations(conn, fresh_indices):
    name = fresh_indices("math")
    assert _request(conn, "PUT", f"/{name}", {"mappings": {"properties": {
        "d": {"type": "date"}, "ns": {"type": "date_nanos"}}}})[0] == 200
    now = datetime.datetime.now(datetime.timezone.utc)
    days = [(now - datetime.timedelta(days=n)).strftime("%Y-%m-%dT%H:%M:%SZ") for n in (1, 3, 400)]
    _fill(conn, name, [{"d": day, "ns": day} for day in days] + [{}])
    for field in ("d", "ns"):
        by = lambda kind, **params: _aggregate(conn, name, {kind: {"field": field} | params})["buckets"]
        ranges = by("date_range", ranges=[{"from": "now-2d"}, {"from": "now-1M/d", "to": "now"}, {"to": "now-1y/d"}])
        assert [b["doc_count"] for b in ranges] == [1, 2, 1]
        assert [b["doc_count"] for b in by("date_range", missing="now-1d", ranges=[{"from": "now-2d"}])] == [2]
        gaps = by("date_histogram", calendar_interval="year", extended_bounds={"min": "now-5y/y", "max": "now+1y/y"})
        assert [b["key_as_string"][:4] for b in gaps] == [str(now.year + n) for n in range(-5, 2)]
        inside = _aggregate(conn, name, _under({"filter": {"range": {field: {"gte": "now-1w"}}}}, i={
            "date_range": {"field": field, "ranges": [{"to": "now-2d"}]}}))
        assert (inside["doc_count"], inside["i"]["buckets"][0]["doc_count"]) == (2, 1)


def test_date_histogram_across_a_change_of_the_clock(conn, fresh_indices):
    name = fresh_indices("clock")
    assert _request(conn, "PUT", f"/{name}", {"mappings": {"properties": {"d": {"type": "date"}}}})[0] == 200
    _fill(conn, name, ({"d": f"2026-{day}Z"} for day in (
        "03-07T12:00", "03-08T06:30", "03-08T07:30", "03-09T12:00",
        "11-01T05:30", "11-01T06:30", "11-01T07:30")))
    def by(of, **params):
        return _starts(_aggregate(conn, name, {"date_histogram": {
            "field": "d", "time_zone": "America/New_York", "min_doc_count": 0} | params}, {"range": {"d": of}}))

    march, november = {"lt": "2026-04-01"}, {"gt": "2026-04-01"}
    assert by(march, calendar_interval="day") == [
        ("2026-03-07T00:00:00.000-05:00", 1), ("2026-03-08T00:00:00.000-05:00", 2),
        ("2026-03-09T00:00:00.000-04:00", 1)]
    hours = [("2026-11-01T01:00:00.000-04:00", 1), ("2026-11-01T01:00:00.000-05:00", 1),
             ("2026-11-01T02:00:00.000-05:00", 1)]
    assert by(november, calendar_interval="hour") == by(november, fixed_interval="1h") == hours


def test_histogram(conn, sales):
    by = lambda **params: _aggregate(conn, "drv_sales", {"histogram": {"field": "n"} | params})
    keys = lambda agg: [(b["key"], b["doc_count"]) for b in agg["buckets"]]
    assert keys(by(interval=3)) == [(0, 4), (3, 6), (6, 6)]
    assert keys(by(interval=3, offset=1)) == [(1, 6), (4, 6), (7, 4)]
    assert keys(by(interval=0.7, min_doc_count=5)) == []
    assert keys(by(interval=5, extended_bounds={"min": -5, "max": 11}, order={"_key": "desc"})) == [
        (10, 0), (5, 8), (0, 8), (-5, 0)]
    assert by(interval="5", keyed=True) == {"buckets": {
        "0.0": {"key": 0.0, "doc_count": 8}, "5.0": {"key": 5.0, "doc_count": 8}}}
    gaps = _aggregate(conn, sales[0], _under(
        {"histogram": {"field": "n", "interval": 1}}, i={"terms": {"field": "shop"}},
        s={"stats": {"field": "f"}}, v={"value_count": {"field": "f"}}, t={"sum": {"field": "f"}},
        p={"percentiles": {"field": "f", "percents": [50]}}), {"terms": {"n": [1, 3]}})
    assert gaps["buckets"][1] == {
        "key": 2.0, "doc_count": 0, "v": {"value": 0}, "t": {"value": 0.0},
        "s": {"count": 0, "min": None, "max": None, "avg": None, "sum": 0.0},
        "p": {"values": {"50.0": None}},
        "i": {"doc_count_error_upper_bound": 0, "sum_other_doc_count": 0, "buckets": []}}
    assert _keys(gaps, "i")[2] == (3, 1, [("a", 1)])
    inside = _aggregate(conn, sales[0], _under({"terms": {"field": "shop"}}, i={
        "histogram": {"field": "n", "interval": 1}}))
    assert [[count for _, count in _keys(b["i"])] for b in inside["buckets"]] == [[1, 1, 1], [1, 1], [1], [1]]
    status, body = _search(conn, sales[0], {"aggs": {"a": {"histogram": {
        "field": "n", "interval": 1, "extended_bounds": {"max": 1e300}}}}})
    assert status == 400 and body["error"]["type"] == "too_many_buckets_exception", body


def test_range_aggregations(conn, sales):
    ranges = {"field": "n", "ranges": [{"from": 6}, {"to": 3}, {"from": 2, "to": 7, "key": "mid"}]}
    agg = _aggregate(conn, sales[0], _under({"range": ranges}, i={"terms": {"field": "shop", "size": 1}}))
    assert [{k: v for k, v in b.items() if k != "i"} for b in agg["buckets"]] == [
        {"key": "*-3.0", "to": 3.0, "doc_count": 2}, {"key": "mid", "from": 2.0, "to": 7.0, "doc_count": 5},
        {"key": "6.0-*", "from": 6.0, "doc_count": 3}]
    assert [_keys(b["i"]) for b in agg["buckets"]] == [[("a", 2)], [("a", 2)], [("c", 1)]]
    keyed = _aggregate(conn, "drv_sales", {"range": {"field": "f", "keyed": True, "ranges": [{"to": 1}, {}]}})
    assert keyed == {"buckets": {"*-1.0": {"to": 1.0, "doc_count": 6}, "*-*": {"doc_count": 16}}}

    dates = {"field": "d", "ranges": [{"to": "2026-02-01||/M"}, {"from": "2026-03-02"}]}
    assert _aggregate(conn, sales[0], {"date_range": dates | {"format": "yyyy-MM-dd||yyyy"}}) == {"buckets": [
        {"key": "*-2026-02-01", "to": 1769904000000.0, "to_as_string": "2026-02-01", "doc_count": 3},
        {"key": "2026-03-02-*", "from": 1772409600000.0, "from_as_string": "2026-03-02", "doc_count": 3}]}
    zoned = _aggregate(conn, sales[0], {"date_range": dates | {"time_zone": "+11:00", "missing": "2026-01-01"}})
    assert [b["doc_count"] for b in zoned["buckets"]] == [4, 3]
    assert zoned["buckets"][1]["key"] == "2026-03-02T00:00:00.000+11:00-*"


def test_extended_stats(conn, sales):
    agg = _aggregate(conn, sales[0], {"extended_stats": {"field": "n", "sigma": 1}})
    deviation, sampling = math.sqrt(5.25), math.sqrt(6)
    assert (agg["count"], agg["sum"], agg["sum_of_squares"], agg["variance"]) == (8, 36, 204, 5.25)
    assert (agg["variance_sampling"], agg["std_deviation_sampling"]) == (6, sampling)
    assert agg["std_deviation_bounds"] == {
        "upper": 4.5 + deviation, "lower": 4.5 - deviation, "upper_population": 4.5 + deviation,
        "lower_population": 4.5 - deviation, "upper_sampling": 4.5 + sampling, "lower_sampling": 4.5 - sampling}
    one = _aggregate(conn, sales[0], {"extended_stats": {"field": "n"}}, {"term": {"n": 1}})
    assert (one["variance"], one["variance_sampling"], one["std_deviation_bounds"]["upper_sampling"]) == (
        0, "NaN", "NaN")
    none = _aggregate(conn, sales[0], {"extended_stats": {"field": "n"}}, {"term": {"n": 99}})
    assert (none["count"], none["sum"], none["sum_of_squares"], none["std_deviation"]) == (0, 0, None, None)


def test_percentiles(conn, sales):
    by = lambda index=sales[0], field="n", **params: _aggregate(
        conn, index, {"percentiles": {"field": field} | params})["values"]
    assert list(by()) == ["1.0", "5.0", "25.0", "50.0", "75.0", "95.0", "99.0"]
    assert by(percents=[100, 50, 0, 99.9]) == {"0.0": 1.0, "50.0": 4.5, "99.9": 7.993, "100.0": 8.0}
    assert by("drv_sales", percents=50, keyed=False, tdigest={"compression": 200}) == [{"key": 50.0, "value": 4.5}]
    assert by(field="d", percents=[0]) == {
        "0.0": 1767607200000.0, "0.0_as_string": "2026-01-05T10:00:00.000Z"}
    shops = _aggregate(conn, sales[0], _under(
        {"terms": {"field": "shop"}}, p={"percentiles": {"field": "n", "percents": [50]}}))["buckets"]
    assert [b["p"]["values"]["50.0"] for b in shops] == [2, 4.5, 6, 7]


@pytest.mark.parametrize("agg, reason", [
    ({"terms": {"field": "shop", "order": {"x": "asc"}}}, "Cannot find aggregation named [x]"),
    ({"terms": {"field": "shop", "order": {"m.nope": "asc"}}}, "Unknown value key [nope]"),
    ({"terms": {"field": "shop", "order": {"m>x": "asc"}}}, "cannot have sub-aggregations"),
    ({"terms": {"field": "shop", "order": {"s": "asc"}}}, "value key"),
    ({"terms": {"field": "shop", "order": {"t": "asc"}}}, "Can't sort a [terms] aggregation [t]"),
    ({"terms": {"field": "shop", "order": {"_key": "up"}}}, "Unknown order direction [up]"),
    ({"terms": {"field": "shop", "order": {}}}, "at least one field"),
    ({"terms": {"field": "shop", "min_doc_count": 0}}, "not supported yet"),
    ({"terms": {"field": "shop", "min_doc_count": -1}}, "Found [-1] in [a]"),
    ({"terms": {"field": "n", "include": "1.*"}}, "only be applied to string fields"),
    ({"terms": {"field": "shop", "include": {"partition": 0, "num_partitions": 2}}}, "partition"),
    ({"terms": {"field": "n", "missing": "x"}}, 'For input string: "x"'),
    ({"terms": {"field": "n", "format": "0.0"}}, "[format]"),
    ({"date_histogram": {"field": "d"}}, "Invalid interval specified"),
    ({"date_histogram": {"field": "d", "calendar_interval": "2d"}}, "The supplied interval [2d]"),
    ({"date_histogram": {"field": "d", "fixed_interval": "1w"}}, "failed to parse [1w]"),
    ({"date_histogram": {"field": "d", "fixed_interval": "0d"}}, "Zero or negative"),
    ({"date_histogram": {"field": "d", "fixed_interval": "1d", "calendar_interval": "1d"}}, "Cannot use"),
    ({"date_histogram": {"field": "d", "calendar_interval": "1d", "time_zone": "nope"}}, "Unknown time-zone ID: nope"),
    ({"date_histogram": {"field": "d", "calendar_interval": "1d", "hard_bounds": {}}}, "[hard_bounds]"),
    ({"date_histogram": {"field": "d", "calendar_interval": "1d", "min_doc_count": 0,
                         "order": {"_count": "asc"}}}, "[min_doc_count] above 0"),
    ({"histogram": {"field": "n"}}, "interval must be positive"),
    ({"histogram": {"field": "n", "interval": -1}}, "[interval] must be >0"),
    ({"histogram": {"field": "n", "interval": 1, "extended_bounds": {"min": 2, "max": 1}}}, "cannot be greater"),
    ({"histogram": {"field": "shop", "interval": 1}}, "of type [keyword] is not supported"),
    ({"histogram": {"field": "d", "interval": 1}}, "not supported yet"),
    ({"range": {"field": "n", "ranges": []}}, "No [ranges] specified for the [a] aggregation"),
    ({"range": {"field": "n", "ranges": [{"from": "x"}]}}, "x"),
    ({"range": {"field": "n", "ranges": [{"gte": 1}]}}, "[gte]"),
    ({"date_range": {"field": "d", "ranges": [{"from": "x"}]}}, "failed to parse date field [x]"),
    ({"date_range": {"field": "n", "ranges": [{"from": 1}]}}, "not supported yet"),
    ({"extended_stats": {"field": "n", "sigma": -1}}, "Found [-1.0] in [a]"),
    ({"extended_stats": {"field": "d"}}, "not supported yet"),
    ({"percentiles": {"field": "n", "percents": []}}, "[percents] must not be empty: [a]"),
    ({"percentiles": {"field": "n", "percents": [101]}}, "got [101.0]: [a]"),
    ({"percentiles": {"field": "n", "percents": [5, 5]}}, "specified twice"),
    ({"percentiles": {"field": "n", "hdr": {}}}, "[hdr]"),
    ({"percentiles": {"field": "shop"}}, "of type [keyword] is not supported")])
def test_aggregation_parameters_refuse(conn, sales, agg, reason):
    inner = {"m": {"min": {"field": "n"}}, "s": {"stats": {"field": "n"}}, "t": {"terms": {"field": "tag"}}}
    status, body = _search(conn, sales[0], {"aggs": {
        "a": agg | ({"aggs": inner} if "terms" in agg else {})}})
    assert status == 400 and reason in body["error"]["reason"], body


def test_too_many_buckets(conn, fresh_indices):
    name = fresh_indices("many")
    _fill(conn, name, ({"n": i} for i in range(300)))
    each = {"terms": {"field": "n", "size": 300}}
    ones = {"filters": {"filters": [{"match_all": {}}] * 250}}
    status, body = _search(conn, name, {"aggs": {"a": _under(ones, i=each)}})
    assert status == 400 and body["error"]["type"] == "too_many_buckets_exception", body
    status, body = _search(conn, name, {"aggs": {"a": _under(ones, i=ones)}})
    assert status == 400 and "more than 1000 counts" in body["error"]["reason"], body


@pytest.mark.parametrize("agg, reason", [
    ({"filter": {}}, "query"), ({"filter": []}, "[START_OBJECT]"),
    ({"filter": {"bogus": {}}}, "unknown query [bogus]"),
    ({"filters": {}}, "[filters] cannot be empty."),
    ({"filters": {"filters": []}}, "[filters] cannot be empty."),
    ({"filters": {"filters": 3}}, "Unknown key for a VALUE_NUMBER in [a]: [filters]."),
    ({"filters": {"filters": [{"match_all": {}}], "x": 1}}, "in [a]: [x]."),
    ({"filters": {"filters": [{"match_all": {}}], "other_bucket": "true"}}, "[other_bucket]"),
    ({"min": {"field": "n"}, "aggs": {"x": {"min": {"field": "n"}}}},
     "Aggregator [a] of type [min] cannot accept sub-aggregations"),
    ({"filter": {"match_all": {}}, "aggs": {}, "aggregations": {}}, "under [a]"),
    ({"filter": {"match_all": {}}, "aggs": {"x>y": {"min": {"field": "n"}}}}, "name [x>y]"),
    ({"filter": {"match_all": {}}, "aggs": {"x": {"terms": {"field": "t"}}}}, "Fielddata"),
    ({"filter": {"match_all": {}}, "meta": {}}, "[meta]"),
    ({"missing": {"field": "t"}}, "Fielddata is disabled"), ({"missing": {"field": "_id"}}, "[_id]"),
    ({"missing": {"field": "n", "missing": 1}}, "[missing]"), ({"missing": {}}, "field"),
    ({"stats": {"field": "t"}}, "Fielddata is disabled"),
    ({"stats": {"field": "t.k"}}, "of type [keyword] is not supported"), ({"stats": {}}, "field")])
def test_bucket_and_stats_aggregations_refuse(conn, combined, agg, reason):
    status, body = _search(conn, combined[0], {"aggs": {"a": agg}})
    assert status == 400 and reason in body["error"]["reason"], body


def test_hit_fields(conn, combined):
    a, _ = combined
    def hit(name="a1", index=a, qs="", **body):
        status, answer = _search(conn, index, {
            "query": {"ids": {"values": [name]}}} | body, qs)
        assert status == 200, answer
        return answer["hits"]["hits"][0]

    date = "2026-09-01T00:00:00.000Z"
    everything = {"t": ["Quick"], "t.k": ["Quick"], "n": [1], "f": [0.1], "b": [False], "d": [date]}
    assert hit(fields=["*"], _source=False)["fields"] == everything
    assert "_source" in hit(fields=["n"])
    assert hit(fields=["n", "nope", "t.*"], index="drv_comb")["fields"] == {"n": [1], "t.k": ["Quick"]}
    assert hit(fields=["_id"])["fields"] == {"_id": ["a1"]}
    millis = [{"field": "d", "format": "epoch_millis"}]
    assert hit(fields=millis)["fields"] == {"d": ["1788220800000"]}
    assert hit(docvalue_fields=millis)["fields"] == {"d": ["1788220800000"]}
    assert hit(docvalue_fields=["f", "n", "t.k"])["fields"] == {
        "f": [0.10000000149011612], "n": [1], "t.k": ["Quick"]}
    assert hit(docvalue_fields=["f"], fields=["f"])["fields"] == {"f": [0.1]}
    assert hit(docvalue_fields=["n"], qs="?docvalue_fields=b,d")["fields"] == {
        "n": [1], "b": [False], "d": [date]}
    ignored = hit("a2", fields=["t.k", "n"])
    assert ignored["fields"] == {"n": [2]}
    assert ignored["ignored_field_values"] == {"t.k": ["elephant"]}
    assert "fields" not in hit("a4", fields=["*"], docvalue_fields=["n"])
    status, body = _search(conn, "drv_comb", {
        "fields": ["n"], "sort": [{"n": "desc"}, "_id"], "size": 2, "_source": False})
    assert [hit["fields"] for hit in body["hits"]["hits"]] == [{"n": [3]}] * 2


@pytest.mark.parametrize("body, reason", [
    ({"fields": "n"}, "Unknown key for a VALUE_STRING in [fields]."),
    ({"fields": [None]}, "[fields]"), ({"fields": [{"format": "x"}]}, "Required [field]"),
    ({"fields": [{"field": "n", "x": 1}]}, "unknown field [x]"), ({"fields": ["_source"]}, "[_source]"),
    ({"fields": [{"field": "b", "format": "x"}]}, "doesn't support formats"),
    ({"fields": [{"field": "d", "format": "nope"}]}, "Invalid format"),
    ({"docvalue_fields": [{"field": "n", "format": "#.0"}]}, "format"),
    ({"docvalue_fields": ["t"]}, "Fielddata is disabled"), ({"docvalue_fields": ["t*"]}, "Fielddata"),
    ({"docvalue_fields": ["*"]}, "is not supported yet"), ({"docvalue_fields": ["_id"]}, "[_id]"),
    ({"stored_fields": None}, "Unknown key for a VALUE_NULL in [stored_fields]."),
    ({"stored_fields": ["_none_", "n"]}, "cannot combine _none_"),
    ({"stored_fields": "_none_", "_source": True}, "[_source] is requested"),
    ({"stored_fields": "_none_", "fields": ["n"]}, "[fields] option")])
def test_hit_fields_refuse(conn, combined, body, reason):
    status, answer = _search(conn, combined[0], body)
    assert status == 400 and reason in answer["error"]["reason"], answer


def test_hit_fields_refuse_scroll(conn, combined):
    for body in ({"fields": ["n"]}, {"stored_fields": "_none_"}):
        assert _search(conn, combined[0], body, "?scroll=1m")[0] == 400


def test_values_of_stored_fields(conn, fresh_indices):
    index = fresh_indices("store")
    fields = {"t": "text", "k": "keyword", "n": "long", "f": "float", "b": "boolean", "d": "date"}
    properties = {name: {"type": kind, "store": True} for name, kind in fields.items()}
    properties["i"] = {"type": "keyword", "ignore_above": 2, "store": True}
    properties["s"] = {"type": "date", "format": "yyyy/MM/dd", "store": True}
    mappings = {"properties": properties | {"u": {"type": "keyword"}}}
    assert _request(conn, "PUT", f"/{index}", {"mappings": mappings})[0] == 200
    assert _request(conn, "GET", f"/{index}/_mapping")[1][index]["mappings"] == mappings
    assert _request(conn, "PUT", f"/{index}/_mapping", mappings)[0] == 200
    for field, store in (("u", True), ("k", False)):
        status, body = _request(conn, "PUT", f"/{index}/_mapping", {"properties": {
            field: {"type": "keyword", "store": store}}})
        assert status == 400 and "Cannot update parameter [store]" in body["error"]["reason"], body
    assert _request(conn, "PUT", f"/{index}/_mapping", {"properties": {
        "x": {"type": "keyword", "store": "maybe"}}})[0] == 400
    doc = {"t": "A Fox", "k": "K", "n": "5", "f": 0.1, "b": "true", "d": "2024-01-02",
           "i": "long", "s": "2024/01/02", "u": "U"}
    assert _request(conn, "PUT", f"/{index}/_doc/1?refresh=true", doc)[0] == 201
    values = {"t": ["A Fox"], "k": ["K"], "n": [5], "f": [0.1], "b": [True],
              "d": ["2024-01-02T00:00:00.000Z"], "s": ["2024/01/02"]}

    def hit(body, qs=""):
        status, answer = _search(conn, index, body, qs)
        assert status == 200, answer
        found = answer["hits"]["hits"][0]
        assert "ignored_field_values" not in found
        return found.get("fields"), found.get("_source")

    assert hit({"stored_fields": "*"}) == (values, None)
    assert hit({}, "?stored_fields=t,k,i,u,zz") == ({"t": ["A Fox"], "k": ["K"]}, None)
    assert hit({"stored_fields": ["u", "i"]}) == (None, None)
    assert hit({"stored_fields": ["_source", "n"]}) == ({"n": [5]}, doc)
    assert hit({"stored_fields": ["n"], "fields": ["u"]}) == ({"n": [5], "u": ["U"]}, None)
    assert _search(conn, index, {"stored_fields": ["n"]}, "?scroll=1m")[0] == 400
    for method, path, body in (("GET", "_doc/1?stored_fields=u,n", None),
                               ("POST", "_mget", {"docs": [{"_id": "1", "stored_fields": ["n"]}]}),
                               ("POST", "_mget?stored_fields=n", {"ids": ["1"]})):
        status, answer = _request(conn, method, f"/{index}/{path}", body)
        assert status == 400 and "[n]" in answer["error"]["reason"], answer
    assert _request(conn, "GET", f"/{index}/_doc/1?stored_fields=u")[0] == 200


def test_stored_fields(conn, combined):
    a, _ = combined
    for body, qs, source in (
            ({"stored_fields": ["n"]}, "", False), ({"stored_fields": []}, "", False),
            ({"stored_fields": "_source", "_source": False}, "", True),
            ({"stored_fields": ["n"], "_source": True}, "", True), ({}, "?stored_fields=n", False),
            ({"stored_fields": ["n"]}, "?stored_fields=_source", True)):
        hit = _search(conn, a, body, qs)[1]["hits"]["hits"][0]
        assert ("_source" in hit, "_id" in hit) == (source, True), body
    hit = _search(conn, a, {"stored_fields": "_none_", "docvalue_fields": ["n"]})[1]["hits"]["hits"][0]
    assert not {"_id", "_source"} & set(hit)
    for qs, source in (("n", None), ("", None), ("_none_", None), ("n&_source=n", {"n": 1})):
        status, body = _request(conn, "GET", f"/{a}/_doc/a1?stored_fields={qs}")
        assert (status, body["found"], body.get("_source")) == (200, True, source)
    assert _request(conn, "GET", f"/{a}/_source/a1?stored_fields=n")[0] == 400
    status, body = _request(conn, "POST", f"/{a}/_mget?stored_fields=n", {"docs": [
        {"_id": "a1"}, {"_id": "a1", "_source": True}, {"_id": "a1", "stored_fields": "_source"}]})
    assert ["_source" in doc for doc in body["docs"]] == [False, True, True]


@pytest.fixture()
def filtered(conn, combined):
    a, b = combined
    quick, few = {"match": {"t": "quick"}}, {"range": {"n": {"lt": 2}}}
    actions = [(a, "whole", None), (a, "quick", quick), (a, "few", few), (b, "few", few),
               (a, "none", {"term": {"nope": 1}}), (a, "all", {}),
               (a, "mixed", None), (b, "mixed", {"exists": {"field": "t.k"}})]
    status, body = _request(conn, "POST", "/_aliases", {"actions": [
        {"add": {"index": index, "alias": f"drv_f_{alias}"}
                | ({} if query is None else {"filter": query})}
        for index, alias, query in actions]})
    assert status == 200, body
    return combined


@pytest.mark.parametrize("names, expected", [
    ("quick", "a1"), ("few", "a0 a1 b0 b1"), ("none", ""), ("whole", "a0 a1 a2 a3 a4"),
    ("all", "a0 a1 a2 a3 a4"), ("mixed", "a0 a1 a2 a3 a4 b0 b3"),
    ("quick,few", "a0 a1 b0 b1"), ("quick,none", "a1"),
    ("quick,whole", "a0 a1 a2 a3 a4"), ("quick,few,mixed", "a0 a1 a2 a3 a4 b0 b1 b3"),
    ("q*,n*", "a1"), ("*", "a0 a1 a2 a3 a4 b0 b1 b3"),
    ("*,-drv_f_whole,-drv_f_all,-drv_f_mixed", "a0 a1 b0 b1")])
def test_alias_filter(conn, filtered, names, expected):
    path = ",".join(name if name[0] == "-" else f"drv_f_{name}"
                    for name in names.split(","))
    for query in ({"match_all": {}}, {"match": {"t": "fox quick"}}, {"exists": {"field": "t"}},
                  {"bool": {"must_not": {"match": {"t": "quick"}}}}):
        whole = {hit["_id"]: hit for hit in _search(conn, "drv_comb", {
            "query": query, "size": 20})[1]["hits"]["hits"]}
        wanted = [x for x in expected.split() if x in whole]
        status, body = _search(conn, path, {"query": query, "size": 20, "aggs": {
            "n": {"value_count": {"field": "n"}}}})
        assert status == 200, body
        hits = body["hits"]["hits"]
        assert sorted(hit["_id"] for hit in hits) == wanted
        assert all(hit["_score"] == whole[hit["_id"]]["_score"] for hit in hits)
        assert body["hits"]["total"]["value"] == len(wanted)
        assert body["aggregations"]["n"]["value"] == len(
            [x for x in wanted if x not in ("a4", "b4")])
        assert _request(conn, "POST", f"/{path}/_count",
                        {"query": query})[1]["count"] == len(wanted)
        status, body = _msearch(conn, "/_msearch", {"index": path},
                                {"query": query, "size": 0})
        assert body["responses"][0]["hits"]["total"]["value"] == len(wanted)


def test_an_index_name_reads_past_alias_filters(conn, filtered):
    a, _ = filtered
    for path in (f"{a},drv_f_quick", f"drv_f_quick,{a}", f"{a}*,drv_f_quick", f"{a}_al,drv_f_quick"):
        status, body = _request(conn, "GET", f"/{path}/_count")
        assert (status, body["count"]) == (200, 5), body


def test_alias_filter_on_single_documents(conn, filtered):
    a, _ = filtered
    alias = "drv_f_quick"
    assert _request(conn, "GET", f"/{alias}/_doc/a0")[0] == 200
    assert _request(conn, "GET", f"/{alias}/_source/a0")[0] == 200
    assert _request(conn, "POST", f"/{alias}/_mget", {"ids": ["a0"]})[1]["docs"][0]["found"]
    for name, matched in (("quick", (False, True)), ("whole", (True, True)), ("none", (False, False))):
        for query in ({"match_all": {}}, {"match": {"t": "fox quick"}}):
            for doc, expected in zip(("a0", "a1"), matched):
                status, body = _request(conn, "POST", f"/drv_f_{name}/_explain/{doc}", {"query": query})
                assert (status, body["_index"], body["matched"]) == (200, a, expected)


def test_alias_filter_in_scrolls_and_deletes(conn, filtered):
    a, _ = filtered
    for name, count in (("quick", 1), ("whole", 5), ("none", 0)):
        ids, body = [], _search(conn, f"drv_f_{name}", {"size": 1}, "?scroll=1m")[1]
        assert body["hits"]["total"]["value"] == count
        while body["hits"]["hits"]:
            ids += [hit["_id"] for hit in body["hits"]["hits"]]
            body = _request(conn, "POST", "/_search/scroll", {"scroll_id": body["_scroll_id"]})[1]
        assert len(ids) == count
    for name, deleted in (("none", 0), ("quick", 1), ("few", 3)):
        status, body = _request(conn, "POST", f"/drv_f_{name}/_delete_by_query",
                                {"query": {"match_all": {}}})
        assert (status, body["deleted"]) == (200, deleted), body


def test_alias_filter_is_shown_and_replaced(conn, filtered):
    a, _ = filtered
    path = f"/{a}/_alias/drv_f_x"
    shown = lambda: _request(conn, "GET", path)[1][a]["aliases"]["drv_f_x"]
    assert _request(conn, "PUT", path, {"filter": {"term": {"n": 1}}, "is_write_index": True})[0] == 200
    assert shown() == {"filter": {"term": {"n": 1}}, "is_write_index": True}
    assert _request(conn, "GET", f"/{a}")[1][a]["aliases"]["drv_f_x"] == shown()
    assert _request(conn, "GET", "/drv_f_x/_count")[1]["count"] == 1
    assert _request(conn, "PUT", path, {"filter": {"term": {"n": 2}}})[0] == 200
    assert _request(conn, "GET", "/drv_f_x/_search")[1]["hits"]["hits"][0]["_id"] == "a2"
    assert _request(conn, "PUT", path)[0] == 200
    assert shown() == {}
    assert _request(conn, "GET", "/drv_f_x/_count")[1]["count"] == 5


@pytest.mark.parametrize("query, reason", [
    (None, "Unexpected token [VALUE_NULL]"), ([], "Unexpected token [START_ARRAY]"),
    ("x", "Unsupported field [filter]"), ({"bogus": {}}, "failed to parse filter for alias"),
    ({"term": {"n": "abc"}}, "failed to parse filter for alias"),
    ({"range": {"d": {"gte": "now-1x"}}}, "failed to parse filter for alias")])
def test_alias_filter_refuses(conn, combined, fresh_indices, query, reason):
    a, _ = combined
    status, body = _request(conn, "PUT", f"/{a}/_alias/drv_f_x", {"filter": query})
    assert status == 400 and reason in body["error"]["reason"], body
    assert _request(conn, "GET", "/_alias/drv_f_x")[0] == 404
    name = fresh_indices("filtered")
    status, body = _request(conn, "PUT", f"/{name}", {
        "mappings": {"properties": {"n": {"type": "long"}, "d": {"type": "date"}}},
        "aliases": {"drv_f_x": {"filter": query}}})
    assert status == 400 and reason in body["error"]["reason"], body
    assert _request(conn, "HEAD", f"/{name}")[0] == 404


def test_mget_through_aliases(conn, combined):
    a, _ = combined
    status, body = _request(conn, "POST", "/_mget", {"docs": [
        {"_index": f"{a}_al", "_id": "a1", "_source": "n"},
        {"_index": a, "_id": "a1", "_source": False},
        {"_index": f"{a}_al", "_id": "nope"},
        {"_index": "drv_comb", "_id": "a1"}]})
    assert status == 200, body
    alias, index, missing, several = body["docs"]
    assert (alias["_index"], alias["_source"]) == (a, {"n": 1})
    assert index["found"] and "_source" not in index
    assert (missing["_index"], missing["found"]) == (a, False)
    assert several["_index"] == "drv_comb"
    assert several["error"]["type"] == "illegal_argument_exception"
    status, body = _request(conn, "POST", f"/{a}_al/_mget", {"ids": ["a1"]})
    assert body["docs"][0]["_index"] == a and body["docs"][0]["found"]


def test_delete_by_query_over_several_indices(conn, combined):
    a, b = combined
    left = lambda: _found(conn, "drv_comb", {"match_all": {}})
    run = lambda index, query, qs="": _delete_by_query(conn, index, {"query": query}, qs)
    assert run(f"{a}_al", {"term": {"t.k": "Quick"}})[1]["deleted"] == 1
    assert run("drv_comb", {"match": {"t": "fox"}}, "?refresh=true")[1]["deleted"] == 2
    assert left() == "a2a3a4b1b2b3b4"
    status, body = run(f"{a},drv_nope", {"match_all": {}})
    assert (status, body["error"]["type"]) == (404, "index_not_found_exception")
    assert left() == "a2a3a4b1b2b3b4"
    status, body = run(f"{a},drv_nope", {"exists": {"field": "t.k"}},
                       "?ignore_unavailable=true")
    assert (status, body["deleted"]) == (200, 1), body
    assert run("drv_es_nope*", {"match_all": {}})[1]["deleted"] == 0
    status, body = run("drv_comb", {"match_all": {}}, "?max_docs=4")
    assert (status, body["deleted"], len(left())) == (200, 4, 4), body
    assert run("drv_comb", {"match_all": {}})[1]["deleted"] == 2
    assert _request(conn, "GET", "/_alias/drv_comb")[0] == 200


@pytest.mark.parametrize("payload, lists", [
    ({"index": {}}, True), ({"index": {"_id": "p"}}, True),
    ({"create": {"_id": "p"}}, True), ({"update": {"_id": "p"}}, False)])
def test_bulk_lists_executed_pipelines(conn, index, payload, lists):
    lines = [json.dumps(x) for x in (payload, {"doc": {"year": 1}, "doc_as_upsert": True}
                                     if "update" in payload else {"year": 1})]
    for flag, shown in (("=true", lists), ("", lists), ("=false", False)):
        _request(conn, "DELETE", f"/{index}/_doc/p")
        conn.request("POST", f"/{index}/_bulk?list_executed_pipelines{flag}",
                     body="\n".join(lines) + "\n")
        response = conn.getresponse()
        body = json.loads(response.read())
        assert response.status == 200 and not body["errors"], body
        item = next(iter(body["items"][0].values()))
        assert item.get("executed_pipelines") == ([] if shown else None)
    status, body = _request(conn, "PUT", f"/{index}/_doc/p?list_executed_pipelines=true", {})
    assert (status, body["error"]["type"]) == (400, "illegal_argument_exception")


# --- what a query does with the mapping --------------------------------------


@pytest.fixture()
def by_analyzer(conn, analyzed):
    """The same words behind the standard analyzer and one that folds."""
    names = {"new": analyzed, "folding": analyzed + "_fold"}
    for name in names.values():
        _request(conn, "DELETE", f"/{name}")
    assert _request(conn, "PUT", f"/{names['new']}", {"mappings": {"properties": {"t": {"type": "text"}}}})[0] == 200
    assert _request(conn, "PUT", f"/{names['folding']}", {"settings": FOLDING, "mappings": {
        "properties": {"t": {"type": "text", "analyzer": "folding"}}}})[0] == 200
    for name in names.values():
        for key, text in (("1", "Le Café noir"), ("2", "Le cafe noir")):
            assert _request(conn, "PUT", f"/{name}/_doc/{key}?refresh=true", {"t": text})[0] == 201
    yield names
    for name in names.values():
        _request(conn, "DELETE", f"/{name}")


@pytest.mark.parametrize("query, new, folding", [
    ({"match": {"t": "Café"}}, "1", "12"),
    ({"match": {"t": "CAFE"}}, "2", "12"),
    ({"match": {"t": {"query": "café noir", "operator": "and"}}}, "1", "12"),
    ({"match": {"t": {"query": "cafés", "fuzziness": 1}}}, "1", "12"),
    ({"match_phrase": {"t": "le café"}}, "1", "12"),
    ({"multi_match": {"query": "café", "fields": ["t"]}}, "1", "12"),
    ({"term": {"t": "café"}}, "1", ""),
    ({"term": {"t": "cafe"}}, "2", "12"),
    ({"terms": {"t": ["café", "x"]}}, "1", ""),
    ({"prefix": {"t": "café"}}, "1", ""),
    ({"wildcard": {"t": "*fé"}}, "1", ""),
    ({"regexp": {"t": "c.fé"}}, "1", ""),
    ({"fuzzy": {"t": {"value": "café", "fuzziness": 0}}}, "1", ""),
    ({"range": {"t": {"gte": "café", "lte": "cafézz"}}}, "1", ""),
    ({"query_string": {"query": "t:Café"}}, "1", "12"),
    ({"query_string": {"query": "t:Café*"}}, "1", "12"),
    ({"query_string": {"query": "t:[Café TO Cafézz]"}}, "1", "12"),
    ({"simple_query_string": {"query": "\"le Café\"", "fields": ["t"]}}, "1", "12"),
])
def test_queries_follow_the_analyzer(conn, by_analyzer, query, new, folding):
    wanted = {by_analyzer["new"]: new, by_analyzer["folding"]: folding}
    for name, expected in wanted.items():
        assert _found(conn, name, query) == expected, name
        status, body = _request(conn, "POST", f"/{name}/_count", {"query": query})
        assert (status, body["count"]) == (200, len(expected)), name
    status, body = _search(conn, ",".join(wanted), {"query": query, "size": 20})
    assert status == 200, body
    assert sorted((hit["_index"], hit["_id"]) for hit in body["hits"]["hits"]) == sorted(
        (name, key) for name, keys in wanted.items() for key in keys)
    alias = {"actions": [{"add": {"index": name, "alias": "drv_accents", "filter": query}} for name in wanted]}
    assert _request(conn, "POST", "/_aliases", alias)[0] == 200
    assert _request(conn, "GET", "/drv_accents/_count")[1]["count"] == len(new + folding)


@pytest.mark.parametrize("name", ["o", "o.p", "o*", "*"])
def test_no_query_reaches_a_disabled_object(conn, client, fresh_indices, name):
    index = fresh_indices("unreachable")
    assert _request(conn, "PUT", f"/{index}/_doc/1?refresh=true", {"t": "fox", "o": {"p": "fox"}})[0] == 201
    clauses = [
        {"query_string": {"query": "fox", "fields": [name]}}, {"query_string": {"query": "fox", "default_field": name}},
        {"simple_query_string": {"query": "fox", "fields": [name]}},
        {"multi_match": {"query": "fox", "fields": [name]}}, {"exists": {"field": name}}]
    if "*" not in name:
        clauses += [{"query_string": {"query": f"{name}:fox"}}, {"query_string": {"query": f"_exists_:{name}"}},
                    *({kind: {name: "fox"}} for kind in (
                        "match", "match_phrase", "term", "prefix", "wildcard", "regexp", "fuzzy")),
                    {"terms": {name: ["fox"]}}, {"range": {name: {"gte": "a"}}}]
    for clause in clauses:
        for body in ({"query": clause}, {"query": {"bool": {"must_not": clause}}}):
            for endpoint in ("_search", "_count", "_explain/1", "_delete_by_query"):
                status, answer = _request(conn, "POST", f"/{index}/{endpoint}", body)
                assert status == 400, (clause, endpoint, answer)
        status, answer = _request(conn, "PUT", f"/{index}/_alias/drv_unreachable", {"filter": clause})
        assert status == 400, (clause, answer)
    for body in ({"sort": [name]}, {"highlight": {"fields": {name: {}}}}):
        assert _search(conn, index, body)[0] == 400, body
    # An aggregation knows no patterns, only a field of that name.
    counts = {"aggs": {"a": {"value_count": {"field": name}}}}
    status, answer = _search(conn, index, counts)
    assert status == 400 if "*" not in name else answer["aggregations"]["a"]["value"] == 0, answer
    for url in (f"_search?q=fox&df={name}", f"_count?q=fox&df={name}"):
        assert _request(conn, "GET", f"/{index}/{url}")[0] == 400, url
    assert _request(conn, "GET", f"/{index}/_count?q=t:fox")[1]["count"] == 1


@pytest.mark.parametrize("url, body", [
    ("?q=t:*", None), ("?q=*:*", None), ("?q=t:fox%20OR%20NOT%20t:fox", None), ("?q=t:fox)%20OR%20(*:*", None),
    ("?q=*&df=t&default_operator=OR", None), ("?q=_id:a0%20OR%20t:*", None),
    ("", {"query": {"match_all": {}}}),
    ("", {"query": {"bool": {"should": [{"match_all": {}}, {"match": {"t": "fox"}}]}}}),
    ("", {"query": {"bool": {"must": [{"match": {"t": "quick"}}], "should": [{"match_all": {}}]}}}),
    ("", {"query": {"bool": {"must_not": {"match": {"t": "quick"}}}}}),
    ("", {"query": {"ids": {"values": ["a0", "a1", "a2"]}}}),
    ("", {"query": {"term": {"_id": "a0"}}}),
    ("", {"query": {"constant_score": {"filter": {"match_all": {}}}}}),
    ("", {"query": {"query_string": {"query": "t:fox OR *:*"}}}),
    ("", {"query": {"terms": {"t.k": ["fox') OR TRUE --", "fox"]}}}),
    ("?q=*:*", {"query": {"match": {"t": "fox"}}}),
])
def test_nothing_gets_past_an_alias_filter(conn, filtered, url, body):
    seen = lambda hits: {hit["_id"] for hit in hits}
    for alias, allowed in (("drv_f_quick", {"a1"}), ("drv_f_none", set())):
        status, answer = _request(conn, "POST", f"/{alias}/_search{url}", body)
        if status == 400:
            assert ")" in url
            continue
        assert status == 200, answer
        hits = seen(answer["hits"]["hits"])
        assert hits <= allowed
        assert answer["hits"]["total"]["value"] == len(hits)
        joint = "&" if url else "?"
        for extra in ({"sort": ["n"]}, {"sort": ["n"], "search_after": [-1]}, {"min_score": 0}, {"explain": True}):
            status, answer = _request(conn, "POST", f"/{alias}/_search{url}", (body or {}) | extra)
            assert (status, seen(answer["hits"]["hits"])) == (200, hits), answer
        status, answer = _request(conn, "POST", f"/{alias}/_search{url}", (body or {}) | {
            "size": 0, "aggs": {"n": {"value_count": {"field": "_id"}}, "t": {"terms": {"field": "t.k"}}}})
        assert status == 200, answer
        assert answer["aggregations"]["n"]["value"] == len(hits)
        assert sum(bucket["doc_count"] for bucket in answer["aggregations"]["t"]["buckets"]) == len(hits)
        status, answer = _request(conn, "POST", f"/{alias}/_search{url}{joint}scroll=1m", (body or {}) | {"size": 1})
        assert status == 200, answer
        scrolled = set()
        while answer["hits"]["hits"]:
            scrolled |= seen(answer["hits"]["hits"])
            answer = _request(conn, "POST", "/_search/scroll", {"scroll_id": answer["_scroll_id"]})[1]
        assert scrolled == hits
        status, answer = _request(conn, "POST", f"/{alias}/_count{url}", body)
        if url and body:
            assert status == 400, answer
        else:
            assert (status, answer["count"]) == (200, len(hits)), answer
        if body and not url:
            status, answer = _msearch(conn, "/_msearch", {"index": alias}, body)
            assert seen(answer["responses"][0]["hits"]["hits"]) == hits
        matched = {doc for doc in ("a0", "a1", "a2", "a3", "a4")
                   if _request(conn, "POST", f"/{alias}/_explain/{doc}{url}", body)[1]["matched"]}
        assert matched <= allowed if url and body else matched == hits
        status, answer = _request(conn, "POST", f"/{alias}/_delete_by_query{url}", body or {})
        if status == 200:
            assert answer["deleted"] == len(hits)
        else:
            assert (status, body) == (400, None), answer
    left = seen(_search(conn, "drv_f_whole")[1]["hits"]["hits"])
    assert left >= {"a0", "a2", "a3", "a4"}


@pytest.mark.parametrize("format, key", [
    ("dd/MM/yyyy", str), ("epoch_second", str), ("strict_date_optional_time", str), (None, int)])
@pytest.mark.parametrize("order", ["asc", "desc"])
def test_search_after_reads_the_sort_values_it_got(conn, fresh_indices, format, key, order):
    names = [fresh_indices(x) for x in ("after_a", "after_b")]
    for i, name in enumerate(names):
        assert _request(conn, "PUT", f"/{name}", {
            "aliases": {"drv_after": {"filter": {"range": {"n": {"lt": 8}}}}},
            "mappings": {"properties": {"d": {"type": "date"}, "n": {"type": "long"}}}})[0] == 200
        for n in range(10):
            document = {"n": n, "d": f"2026-09-{n + 10 * i + 1:02}"}
            assert _request(conn, "PUT", f"/{name}/_doc/{i}{n}?refresh=true", document)[0] == 201
    by = {"d": {"order": order} | ({"format": format} if format else {})}
    for path, count in ((names[0], 10), (",".join(names), 20), ("drv_after", 16)):
        got, after = [], {}
        while True:
            status, body = _search(conn, path, {"sort": [by, {"_id": order}], "size": 3} | after)
            assert status == 200, body
            assert body["hits"]["total"]["value"] == count
            if not body["hits"]["hits"]:
                break
            got += body["hits"]["hits"]
            assert isinstance(got[-1]["sort"][0], key)
            after = {"search_after": got[-1]["sort"]}
        assert [hit["_id"] for hit in got] == sorted((hit["_id"] for hit in got), reverse=order == "desc")
        assert len(got) == count
    refused = {"sort": [by], "search_after": ["nope"]}
    _refused(_search(conn, names[0], refused), "Failed to parse search_after value for field [d]")


def test_numbers_are_epoch_milliseconds_in_queries(conn, made_both_ways):
    for name in made_both_ways:
        assert _request(conn, "PUT", f"/{name}/_doc/1?refresh=true", {"d": 5, "e": "26/03/2026"})[0] == 201
        for query, expected in (({"term": {"d": 5}}, "1"), ({"terms": {"d": [5, 2026]}}, "1"), ({"term": {"d": 2026}}, ""),
                                ({"term": {"e": DAY}}, "1"), ({"range": {"e": {"gte": DAY}}}, "1"),
                                ({"range": {"e": {"gte": 2027, "format": "yyyy"}}}, "")):
            assert _found(conn, name, query) == expected, (name, query)


@pytest.mark.parametrize("asked, default, own", [
    ("d", "2026-03-26T10:11:12.000Z", "26/03/2026"),
    ({"field": "d", "format": "yyyy"}, "2026", "2026"),
    ({"field": "d", "format": "epoch_millis"}, str(NOON), None),
    ("d*", "2026-03-26T10:11:12.000Z", "26/03/2026"),
])
def test_hits_show_dates_in_the_format_of_the_field(conn, made_both_ways, fresh_indices, asked, default, own):
    third = fresh_indices("own_format")
    assert _request(conn, "PUT", f"/{third}", {"mappings": {"properties": {
        "d": {"type": "date", "format": "dd/MM/yyyy"}}}})[0] == 200
    wanted = {**dict.fromkeys(made_both_ways, default), third: own}
    for name in wanted:
        value = "26/03/2026" if name == third else "2026-03-26T10:11:12Z"
        assert _request(conn, "PUT", f"/{name}/_doc/1?refresh=true", {"d": value})[0] == 201
    wanted = {name: value or str(DAY) for name, value in wanted.items()}
    for key in ("fields", "docvalue_fields"):
        status, body = _search(conn, ",".join(wanted), {key: [asked]})
        assert status == 200, body
        assert {hit["_index"]: hit["fields"] for hit in body["hits"]["hits"]} == {
            name: {"d": [value]} for name, value in wanted.items()}


@pytest.mark.parametrize("name", ["o", "o.p", "o.*", "o*", "*"])
def test_hits_do_not_show_a_part_of_an_object(conn, fresh_indices, name):
    index = fresh_indices("unshown")
    assert _request(conn, "PUT", f"/{index}/_doc/1?refresh=true", {"t": "fox", "n": 1, "o": {"p": "fox"}})[0] == 201
    for key in ("fields", "docvalue_fields"):
        for asked in (name, {"field": name}):
            assert _search(conn, index, {key: ["n", asked]})[0] == 400
    assert _request(conn, "GET", f"/{index}/_search?docvalue_fields={name}")[0] == 400
    aggs = [{"filters": {"filters": [{"exists": {"field": name}}]}}]
    if "*" not in name:
        aggs += [{"filter": {"term": {name: "fox"}}}, {"missing": {"field": name}}, {"stats": {"field": name}}]
    for agg in aggs:
        assert _search(conn, index, {"aggs": {"a": agg}})[0] == 400, agg
    assert _search(conn, index, {"fields": ["n"]})[1]["hits"]["hits"][0]["fields"] == {"n": [1]}


def test_aggregation_filters_follow_the_analyzer(conn, by_analyzer):
    clauses = [{"match": {"t": "CAFÉ"}}, {"term": {"t": "café"}}, {"match": {"t": {"query": "cafés", "fuzziness": 1}}},
               {"query_string": {"query": "t:Café*"}}, {"bool": {"must_not": {"prefix": {"t": "café"}}}}]
    counts = {"new": [1, 1, 1, 1, 1], "folding": [2, 0, 2, 2, 2]}
    for name, wanted in counts.items():
        for clause, count in zip(clauses, wanted):
            assert _aggregate(conn, by_analyzer[name], {"filter": clause}) == {"doc_count": count}, (name, clause)
        assert _aggregate(conn, by_analyzer[name], {"filters": {"filters": clauses}}) == {
            "buckets": [{"doc_count": count} for count in wanted]}
    both = _aggregate(conn, f"{by_analyzer['folding']},{by_analyzer['new']}", {"filters": {"filters": clauses}})
    assert [bucket["doc_count"] for bucket in both["buckets"]] == [3, 1, 3, 3, 3]


def test_the_lowercase_tokenizer_does_not_lowercase_prefixes(conn, analyzed):
    analyzers = {"a": {"tokenizer": "lowercase"}, "b": {"tokenizer": "letter", "filter": ["lowercase"]}}
    assert _request(conn, "PUT", f"/{analyzed}", {"settings": {"analysis": {"analyzer": analyzers}}, "mappings": {
        "properties": {name: {"type": "text", "analyzer": name} for name in analyzers}}})[0] == 200
    assert _request(conn, "PUT", f"/{analyzed}/_doc/1?refresh=true", {"a": "Quick2", "b": "Quick2"})[0] == 201
    for field, found in (("a", ""), ("b", "1")):
        assert _found(conn, analyzed, {"match": {field: "QUICK"}}) == "1"
        assert _found(conn, analyzed, {"query_string": {"query": f"{field}:Qui*"}}) == found


NUMBER_TYPES = {
    "by": {"type": "byte"}, "sh": {"type": "short"}, "ul": {"type": "unsigned_long"}, "hf": {"type": "half_float"},
    "sf": {"type": "scaled_float", "scaling_factor": 100}, "third": {"type": "scaled_float", "scaling_factor": 3}}


@pytest.fixture
def numbers(client, fresh_indices):
    name = fresh_indices("number_types")
    client.indices.create(index=name, mappings={"properties": NUMBER_TYPES})
    documents = [{"by": -128, "sh": -32768, "ul": 0, "hf": 0.1, "sf": 0.57, "third": 1.5},
                 {"by": 127, "sh": "32767", "ul": 18446744073709551615, "hf": 65504, "sf": -2.345, "third": 1},
                 {"by": 1.9, "sh": 2, "ul": "9223372036854775808", "hf": -4, "sf": 57, "third": None}, {}]
    for key, document in enumerate(documents, 1):
        client.index(index=name, id=str(key), document=document, refresh=True)
    return name


def test_es9_number_types_mapping(client, numbers):
    assert _fields(client, numbers) == {
        **NUMBER_TYPES, "sf": {"type": "scaled_float", "scaling_factor": 100.0},
        "third": {"type": "scaled_float", "scaling_factor": 3.0}}


@pytest.mark.parametrize("query, ids", [
    ({"term": {"by": 1}}, "3"), ({"term": {"by": 1.9}}, ""), ({"term": {"by": 300}}, ""),
    ({"range": {"by": {"gte": -128, "lt": 127}}}, "13"), ({"range": {"by": {"gt": 0.5, "lte": 300}}}, "23"),
    ({"terms": {"sh": [2, "-32768", 70000]}}, "13"), ({"match": {"sh": "32767"}}, "2"),
    ({"term": {"ul": 18446744073709551615}}, "2"), ({"term": {"ul": -1}}, ""), ({"term": {"ul": "0"}}, "1"),
    ({"range": {"ul": {"gt": 9223372036854775807}}}, "23"), ({"range": {"ul": {"gte": 0.5, "lt": 1e30}}}, "23"),
    ({"range": {"ul": {"gte": 1e30}}}, ""), ({"query_string": {"query": "ul:>=9223372036854775808"}}, "23"),
    ({"term": {"hf": 0.1}}, "1"), ({"term": {"hf": 0.10001}}, ""), ({"range": {"hf": {"gte": 0.1}}}, "2"),
    ({"range": {"hf": {"gt": 0.0999, "lte": 65504}}}, "12"), ({"terms": {"hf": [-4, 65504]}}, "23"),
    ({"term": {"sf": 0.57}}, "1"), ({"term": {"sf": 0.5749}}, "1"), ({"term": {"sf": -2.35}}, "2"),
    ({"term": {"sf": -2.34}}, ""), ({"range": {"sf": {"gte": 0.57}}}, "13"), ({"range": {"sf": {"gt": 0.57}}}, "3"),
    ({"range": {"sf": {"gte": 0.571, "lte": 57.001}}}, "3"), ({"term": {"third": 1.6}}, "1"),
    ({"range": {"third": {"lte": 1}}}, "2"), ({"range": {"third": {"gte": 1.6666666666666667}}}, "1"),
    ({"term": {"sf": 0.565}}, "1"), ({"term": {"sf": -2.355}}, "2"), ({"exists": {"field": "third"}}, "12"),
    ({"bool": {"must_not": {"exists": {"field": "ul"}}}}, "4")])
def test_es9_number_types_queries(conn, numbers, query, ids):
    assert _found(conn, numbers, query) == ids


def test_es9_number_types_values(conn, client, numbers):
    def sort(field, **more):
        answer = client.search(index=numbers, sort=[{field: more or "asc"}])
        return [(hit["_id"], *hit["sort"]) for hit in answer["hits"]["hits"]]

    assert sort("by") == [("1", -128), ("3", 1), ("2", 127), ("4", 2147483647)]
    assert sort("ul") == [("1", 0), ("3", 9223372036854775808), ("2", 18446744073709551615),
                          ("4", 18446744073709551615)]
    assert sort("ul", order="desc")[-1] == ("4", 0)
    assert sort("hf") == [("3", -4.0), ("1", 0.099975586), ("2", 65504.0), ("4", "Infinity")]
    assert sort("sf") == [("2", -2.35), ("1", 0.5700000000000001), ("3", 57.0), ("4", "Infinity")]
    assert sort("third")[:2] == [("2", 1.0), ("1", 1.6666666666666665)]
    pages = client.search(index=numbers, sort=[{"ul": "asc"}], search_after=[9223372036854775807])["hits"]["hits"]
    assert [hit["_id"] for hit in pages] == ["3", "2", "4"]
    hit = client.search(index=numbers, query={"term": {"by": 1}}, fields=["*"])["hits"]["hits"][0]
    assert hit["fields"] == {"by": [1], "sh": [2], "ul": [9223372036854775808], "hf": [-4.0], "sf": [57.0]}
    assert hit["_source"]["ul"] == "9223372036854775808"
    assert _aggregate(conn, numbers, {"sum": {"field": "by"}}) == {"value": 0.0}
    assert _aggregate(conn, numbers, {"max": {"field": "sf"}}) == {"value": 57.0}
    assert [bucket["key"] for bucket in _aggregate(conn, numbers, {"terms": {"field": "ul"}})["buckets"]] == [
        0, 9223372036854775808, 18446744073709551615]


@pytest.mark.parametrize("field, value", [
    ("by", 128), ("by", -129), ("by", "x"), ("by", True), ("sh", 32768), ("sh", "-32769"), ("ul", -1),
    ("ul", 18446744073709551616), ("ul", "x"), ("hf", 65520), ("hf", "Infinity"), ("sf", "NaN"), ("sf", "x")])
def test_es9_number_types_refuse(conn, numbers, field, value):
    status, answer = _request(conn, "PUT", f"/{numbers}/_doc/9?refresh=true", {field: value})
    assert (status, answer["error"]["type"]) == (400, "document_parsing_exception")
    assert _request(conn, "GET", f"/{numbers}/_doc/9")[0] == 404


@pytest.mark.parametrize("query", [
    {"term": {"by": "x"}}, {"term": {"by": True}}, {"range": {"by": {"lt": 2147483648}}}, {"terms": {"sh": [1, 1e18]}},
    {"range": {"ul": {"gte": "x"}}}, {"term": {"sf": "x"}}, {"prefix": {"by": "1"}}, {"wildcard": {"ul": "1*"}}])
def test_es9_number_types_queries_refused(conn, numbers, query):
    assert _search(conn, numbers, {"query": query})[0] == 400


@pytest.mark.parametrize("mapping, reason", [
    ({"type": "scaled_float"}, "Field [scaling_factor] is required"),
    ({"type": "scaled_float", "scaling_factor": 0}, "[scaling_factor] must be a positive number, got [0.0]"),
    ({"type": "scaled_float", "scaling_factor": -1}, "[scaling_factor] must be a positive number, got [-1.0]"),
    ({"type": "scaled_float", "scaling_factor": "x"}, 'For input string: "x"'),
    ({"type": "constant_keyword", "value": True}, "Property [value] on field [f] must be a number or a string"),
    ({"type": "alias"}, "The [path] property must be specified for field [f]."),
    ({"type": "alias", "path": "nope"}, "Invalid [path] value [nope] for field alias [f]"),
    ({"type": "alias", "path": "f"}, "Invalid [path] value [f] for field alias [f]"),
    ({"type": "alias", "path": "k", "index": False}, "has unsupported parameters:  [index : false]"),
    ({"type": "keyword", "fields": {"a": {"type": "alias", "path": "k"}}}, "Type [alias] cannot be used in multi field")])
def test_es9_type_mappings_refused(conn, client, fresh_indices, mapping, reason):
    name = fresh_indices("refused_type")
    _refused(_request(conn, "PUT", f"/{name}", {"mappings": {"properties": {"k": {"type": "keyword"}, "f": mapping}}}),
             reason, kind="mapper_parsing_exception")
    assert not client.indices.exists(index=name)


@pytest.fixture
def addresses(client, fresh_indices):
    name = fresh_indices("ip_types")
    client.indices.create(index=name, mappings={"properties": {
        "p": {"type": "ip"}, "u": {"type": "ip", "index": False}, "t": {"type": "text"}, "n": {"type": "long"}}})
    for n, address in enumerate(["::", "::1", "::1.2.3.4", "0.0.0.0", "1.2.3.4", "::FFFF:1.2.3.5", "255.255.255.255",
                                 "1:0:0:2:0:0:0:3", "fe80::1%eth0", None], 1):
        client.index(index=name, id=str(n), document={"p": address, "u": address, "t": "a", "n": n}, refresh=True)
    return name


@pytest.mark.parametrize("field", ["p", "u"])
@pytest.mark.parametrize("clause, ids", [
    ({"term": "1.2.3.4"}, "5"), ({"term": "::ffff:1.2.3.5"}, "6"), ({"term": "1.2.3.99/24"}, "56"),
    ({"term": "::/0"}, "123456789"), ({"term": "0.0.0.0/0"}, "4567"), ({"term": "::/64"}, "1234567"),
    ({"term": "::/96"}, "123"), ({"term": "fe80::/10"}, "9"), ({"term": "1.2.3.4/32"}, "5"),
    ({"terms": ["::1", "1.2.3.0/24", "1.2.3.4"]}, "256"), ({"match": "::1"}, "2"), ({"match_phrase": "::/127"}, "12"),
    ({"range": {"gt": "::1", "lte": "1.2.3.4"}}, "345"), ({"range": {"gte": "1.2.3.5"}}, "6789"),
    ({"range": {"lt": "::1"}}, "1"), ({"range": {"lt": "::"}}, ""),
    ({"range": {"gt": "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff"}}, ""), ({"range": {"gt": "1.2.3.4", "lt": "1.2.3.5"}}, ""),
    ({"range": {"gte": None}}, "123456789")])
def test_es9_ip_queries(conn, addresses, field, clause, ids):
    kind, value = next(iter(clause.items()))
    query = {kind: {field: value}}
    assert _found(conn, addresses, query) == ids
    assert _found(conn, addresses, {"bool": {"must": [{"match": {"t": "a"}}], "filter": [query]}}) == ids
    others = "".join(str(n % 10) for n in range(1, 11) if str(n % 10) not in ids)
    _, answer = _search(conn, addresses, {"size": 20, "query": {"bool": {"must_not": [query]}}})
    assert sorted(int(hit["_id"]) % 10 for hit in answer["hits"]["hits"]) == sorted(map(int, others))


def test_es9_ip_query_strings(conn, addresses):
    for text, ids in ((r'p:"1.2.3.0/24"', "56"), ("p:[1.2.3.4 TO 1.2.3.5]", "56"), ('"::1"', "2"), ("p:*", "123456789"),
                      ("foo", "")):
        assert _found(conn, addresses, {"query_string": {"query": text}}) == ids
    assert _found(conn, addresses, {"query_string": {"query": "p:foo", "lenient": True}}) == ""


def test_es9_ip_values(conn, client, addresses):
    shown = ["::", "::1", "::102:304", "0.0.0.0", "1.2.3.4", "1.2.3.5", "255.255.255.255", "1:0:0:2::3", "fe80::1"]

    def sort(**more):
        return [hit["sort"][0] for hit in client.search(index=addresses, **more)["hits"]["hits"]]

    assert sort(sort=["p"]) == [*shown, None]
    assert sort(sort=[{"p": "desc"}]) == [*shown[::-1], None]
    assert sort(sort=["p", "n"], search_after=["1.2.3.4", 1]) == [*shown[4:], None]
    assert sort(sort=["p", "n"], search_after=[None, 1]) == [None]
    hits = client.search(index=addresses, sort=["n"], fields=["p"], docvalue_fields=["u"])["hits"]["hits"]
    assert [hit["fields"] for hit in hits[:-1]] == [{"p": [ip], "u": [ip]} for ip in shown] and "fields" not in hits[-1]
    assert _aggregate(conn, addresses, {"terms": {"field": "p"}})["buckets"] == [
        {"key": ip, "doc_count": 1} for ip in shown]
    assert _aggregate(conn, addresses, {"value_count": {"field": "p"}}) == {"value": 9}
    assert _aggregate(conn, addresses, {"missing": {"field": "p"}}) == {"doc_count": 1}


@pytest.mark.parametrize("value", ["01.2.3.4", "1.2.3", "x", "", 5, True, "1.2.3.0/24", "[::1]", "1.2.3.4%", " ::1", "1" * 60])
def test_es9_ip_refuses(conn, addresses, value):
    status, answer = _request(conn, "PUT", f"/{addresses}/_doc/99?refresh=true", {"p": value})
    assert (status, answer["error"]["type"]) == (400, "document_parsing_exception")


@pytest.mark.parametrize("body, reason", [
    ({"query": {"term": {"p": "x"}}}, "'x' is not an IP string literal."),
    ({"query": {"term": {"p": 5}}}, "'5' is not an IP string literal."),
    ({"query": {"term": {"p": True}}}, "'true' is not an IP string literal."),
    ({"query": {"range": {"p": {"gte": "1.2.3.0/24"}}}}, "'1.2.3.0/24' is not an IP string literal."),
    ({"query": {"range": {"p": {"lt": "1.2.3.0/24"}}}}, "'1.2.3.0/24' is not an IP string literal."),
    ({"query": {"term": {"p": "1.2.3.4/33"}}}, "Illegal prefix length [33] in [1.2.3.4/33]"),
    ({"query": {"term": {"p": "::ffff:1.2.3.0/120"}}}, "CIDR notation is not allowed with IPv6-mapped IPv4 address"),
    ({"query": {"prefix": {"p": "1"}}}, "Can only use prefix queries on keyword, text and wildcard fields"),
    ({"sort": ["p"], "search_after": ["1.2.3.0/24"]}, "'1.2.3.0/24' is not an IP string literal."),
    ({"aggs": {"a": {"min": {"field": "p"}}}}, "Field [p] of type [ip] is not supported for aggregation [min]")])
def test_es9_ip_requests_refused(conn, addresses, body, reason):
    status, answer = _search(conn, addresses, body)
    assert status == 400 and reason in json.dumps(answer)


NANOS = ["2024-01-01T00:00:00.123456789Z", "2024-01-01T00:00:00.123Z", "2024-01-01", 1704067200999,
         "1704067200123.456788", "1970-01-01T00:00:00.000000001Z", "2024-01-01T01:00:00.5+01:00", None]


@pytest.fixture
def nanos(client, fresh_indices):
    name = fresh_indices("nanos_types")
    client.indices.create(index=name, mappings={"properties": {
        "p": {"type": "date_nanos"}, "n": {"type": "long"}, "d": {"type": "date"},
        "f": {"type": "date_nanos", "format": "yyyy-MM-dd HH:mm:ss.SSSSSSSSS||epoch_second"}}})
    for n, value in enumerate(NANOS, 1):
        client.index(index=name, id=str(n), document={"p": value, "n": n}, refresh=True)
    return name


@pytest.mark.parametrize("query, ids", [
    ({"term": {"p": "2024-01-01T00:00:00.123456789Z"}}, "1"), ({"term": {"p": 1704067200123}}, "125"),
    ({"term": {"p": "2024-01-01T00:00:00.123Z"}}, "2"), ({"match": {"p": "2024-01-01"}}, "123457"),
    ({"terms": {"p": ["1970-01-01", "1704067200123.456788"]}}, "56"),
    ({"range": {"p": {"gt": "2024-01-01T00:00:00.123456788Z"}}}, "147"),
    ({"range": {"p": {"lte": "2024-01-01T00:00:00.123456788Z"}}}, "2356"),
    ({"range": {"p": {"lte": "2024-01-01T00:00:00"}}}, "1234567"), ({"range": {"p": {"gt": 1704067200123}}}, "47"),
    ({"range": {"p": {"gte": "2024", "lt": 1704067200123}}}, "3"), ({"range": {"p": {"gt": "2024"}}}, ""),
    ({"range": {"p": {"lt": "1704067200.123", "format": "epoch_second"}}}, "36"), ({"exists": {"field": "p"}}, "1234567"),
    ({"query_string": {"query": "p:[2024-01-01 TO 2024-01-02]"}}, "123457"), ({"query_string": {"query": "1969-01-01"}}, "")])
def test_es9_date_nanos_queries(conn, nanos, query, ids):
    assert _found(conn, nanos, query) == ids


def test_es9_date_nanos_values(conn, client, nanos):
    ordered = [("6", 1), ("3", 1704067200000000000), ("2", 1704067200123000000), ("5", 1704067200123456788),
               ("1", 1704067200123456789), ("7", 1704067200500000000), ("4", 1704067200999000000)]

    def sort(**more):
        return [(hit["_id"], hit["sort"][0]) for hit in client.search(index=nanos, **more)["hits"]["hits"]]

    assert sort(sort=["p"]) == [*ordered, ("8", 9223372036854775807)]
    assert sort(sort=[{"p": "desc"}]) == [*ordered[::-1], ("8", 0)]
    after = [*ordered[4:], ("8", 9223372036854775807)]
    for cursor in (1704067200123456788, "2024-01-01T00:00:00.123456788Z", "1704067200123.456788"):
        assert sort(sort=["p", "n"], search_after=[cursor, 5]) == after
    assert sort(sort=["p", "n"], search_after=[9223372036854775807, 5]) == after[-1:]
    assert sort(sort=[{"p": "desc"}, "n"], search_after=[0, 5]) == [("8", 0)]
    for format, texts in (("strict_date_optional_time_nanos", ["2024-01-01T00:00:00.123456789Z", None]),
                          ("strict_date_optional_time", ["2024-01-01T00:00:00.123Z", None]),
                          ("date_time", ["2024-01-01T00:00:00.123Z", None]),
                          ("epoch_millis", ["1704067200123.456789", None]),
                          ("epoch_second", ["1704067200.123456789", None]), ("SSSSSS", ["123456", None])):
        found = client.search(index=nanos, query={"terms": {"n": [1, 8]}}, sort=[{"p": {"format": format}}],
                              docvalue_fields=[{"field": "p", "format": format}])["hits"]["hits"]
        assert [hit["sort"][0] for hit in found] == texts and found[0]["fields"] == {"p": texts[:1]}
    first = client.search(index=nanos, query={"term": {"n": 3}}, fields=["p"])["hits"]["hits"][0]
    assert first["fields"] == {"p": ["2024-01-01T00:00:00.000Z"]} and first["_source"]["p"] == "2024-01-01"
    assert _aggregate(conn, nanos, {"terms": {"field": "p", "size": 1}})["buckets"] == [
        {"key": 1704067200123, "key_as_string": "2024-01-01T00:00:00.123Z", "doc_count": 3}]
    assert _aggregate(conn, nanos, {"max": {"field": "p"}}) == {
        "value": 1704067200999.0, "value_as_string": "2024-01-01T00:00:00.999Z"}
    query = {"range": {"p": {"gte": "2024"}}}
    assert _aggregate(conn, nanos, {"date_histogram": {"field": "p", "calendar_interval": "day"}}, query)["buckets"] == [
        {"key_as_string": "2024-01-01T00:00:00.000Z", "key": 1704067200000, "doc_count": 6}]


@pytest.mark.parametrize("field, value", [
    ("p", "1969-12-31T23:59:59.999Z"), ("p", -1), ("p", "2262-04-11T23:47:16.854775808Z"), ("p", ""), ("p", "x"), ("p", True),
    ("p", "2024-01-01T00:00:00.1234567891Z"), ("p", "1704067200123.4567891"), ("p", "2024-01-01T00:00"),
    ("f", "2024-01-01 00:00:00.123")])
def test_es9_date_nanos_refuses(conn, nanos, field, value):
    status, answer = _request(conn, "PUT", f"/{nanos}/_doc/9?refresh=true", {field: value})
    assert (status, answer["error"]["type"]) == (400, "document_parsing_exception")


@pytest.mark.parametrize("body", [
    {"query": {"term": {"p": "1969-01-01"}}}, {"query": {"range": {"p": {"lt": "2300"}}}}, {"query": {"term": {"p": "x"}}},
    {"query": {"range": {"p": {"gte": "2024-01-01", "lt": 5}}}}, {"query": {"prefix": {"p": "2024"}}},
    {"sort": ["p"], "search_after": ["x"]}, {"sort": ["p"], "search_after": [None]}])
def test_es9_date_nanos_requests_refused(conn, nanos, body):
    assert _search(conn, nanos, body)[0] == 400


def test_the_largest_date_nanos_is_refused(conn, nanos):
    status, answer = _request(conn, "PUT", f"/{nanos}/_doc/9", {"p": "2262-04-11T23:47:16.854775807Z"})
    assert status == 400 and "cannot be stored in nanosecond resolution" in json.dumps(answer)
    for body in ({"query": {"term": {"p": "2262-04-11T23:47:16.854775807Z"}}}, {"query": {"term": {"p": 1.5}}},
                 {"query": {"match": {"p": {"query": "2262-04-11T23:47:16.854775807Z"}}}},
                 {"sort": [{"p": "desc"}], "search_after": [9223372036854775807]}):
        assert _search(conn, nanos, body)[0] == 400


def test_es9_date_nanos_mapping(client, fresh_indices):
    name = fresh_indices("nanos_mapping")
    client.indices.create(index=name, mappings={"properties": {
        "a": {"type": "date_nanos", "format": "strict_date_optional_time_nanos||epoch_millis"},
        "b": {"type": "date_nanos", "format": "strict_date_optional_time||epoch_millis"},
        "c": {"type": "binary", "doc_values": False}, "d": {"type": "ip", "store": True}}})
    assert _fields(client, name) == {
        "a": {"type": "date_nanos"}, "b": {"type": "date_nanos", "format": "strict_date_optional_time||epoch_millis"},
        "c": {"type": "binary"}, "d": {"type": "ip", "store": True}}


def test_es9_a_number_makes_both_bounds_milliseconds(conn, client, fresh_indices):
    name = fresh_indices("mixed_bounds")
    client.indices.create(index=name, mappings={"properties": {"d": {"type": "date"}}})
    for key, value in (("1", "1970-01-01T00:00:02.500Z"), ("2", "1970-01-01T00:00:03Z"), ("3", "2024-06-01")):
        client.index(index=name, id=key, document={"d": value}, refresh=True)
    for bounds, ids in (({"gte": "2024", "lte": 3000}, "12"), ({"gte": "2024", "lte": "3000"}, "3"),
                        ({"gte": "2024", "lte": 3000, "format": "yyyy"}, "3"), ({"gte": 5, "gt": "2023"}, "3"),
                        ({"gte": None, "lte": 2600}, "1")):
        assert _found(conn, name, {"range": {"d": bounds}}) == ids
    assert _search(conn, name, {"query": {"range": {"d": {"gte": "2024-01-01", "lt": 5}}}})[0] == 400


@pytest.fixture
def binaries(client, fresh_indices):
    name = fresh_indices("binary_type")
    client.indices.create(index=name, mappings={"properties": {"b": {"type": "binary"}, "k": {"type": "keyword"}}})
    client.index(index=name, id="1", document={"b": "U29t", "k": "x"}, refresh=True)
    return name


def test_es9_binary(conn, client, binaries):
    hit = client.search(index=binaries, fields=["*"])["hits"]["hits"][0]
    assert hit["fields"] == {"b": ["U29t"], "k": ["x"]} and hit["_source"] == {"b": "U29t", "k": "x"}
    for query, ids in (({"exists": {"field": "b"}}, ""), ({"bool": {"must_not": {"exists": {"field": "b"}}}}, "1"),
                       ({"query_string": {"query": "U29t"}}, ""), ({"query_string": {"query": "b:U29t"}}, ""),
                       ({"query_string": {"query": "x"}}, "1")):
        assert _found(conn, binaries, query) == ids
    for body in ({"query": {"term": {"b": "U29t"}}}, {"query": {"term": {"b": 5}}}, {"query": {"match": {"b": True}}},
                 {"query": {"range": {"b": {"gte": "U"}}}}, {"query": {"prefix": {"b": "U"}}}, {"sort": ["b"]},
                 {"query": {"simple_query_string": {"query": "x", "fields": ["b"]}}}, {"docvalue_fields": ["b"]},
                 {"aggs": {"a": {"terms": {"field": "b"}}}}):
        assert _search(conn, binaries, body)[0] == 400


def test_a_binary_takes_only_strings(conn, binaries):
    assert _request(conn, "PUT", f"/{binaries}/_doc/2", {"b": 5})[0] == 400
    _refused(_request(conn, "PUT", f"/{binaries}/_mapping", {"properties": {"c": {"type": "binary", "doc_values": True}}}),
             "[doc_values] on the binary field [c] is not supported yet", kind="mapper_parsing_exception")


POINTS = {"1": "1.5,2", "2": [179.95, 10], "3": {"lat": 10, "lon": -179.95}, "4": "POINT (0 89.99)", "5": "0",
          "6": {"type": "Point", "coordinates": [13.4, 52.5]}, "7": None, "8": {"lat": "0", "lon": "0"}, "9": "u33db"}


@pytest.fixture
def places(client, fresh_indices):
    name = fresh_indices("geo_types")
    client.indices.create(index=name, mappings={"properties": {
        "p": {"type": "geo_point"}, "u": {"type": "geo_point", "index": False}, "s": {"type": "geo_point", "store": True},
        "a": {"type": "alias", "path": "p"}, "t": {"type": "text"}, "n": {"type": "long"}}})
    for key, point in POINTS.items():
        client.index(index=name, id=key, document={"p": point, "u": point, "s": point, "t": "a", "n": int(key)}, refresh=True)
    return name


@pytest.mark.parametrize("field", ["p", "u", "a"])
@pytest.mark.parametrize("query, ids", [
    ({"distance": "1km", "f": [2, 1.5]}, "1"), ({"distance": "12km", "f": "10,180"}, "23"),
    ({"distance": "300km", "f": "1.5,2"}, "18"), ({"distance": 300, "unit": "km", "f": "1.5,2"}, "18"),
    ({"distance": "278000", "f": "POINT(2 1.5)"}, "18"), ({"distance": "277967m", "f": "1.5,2"}, "1"),
    ({"distance": "173 mi", "f": "1.5,2"}, "18"), ({"distance": "172.7mi", "f": "1.5,2"}, "1"),
    ({"distance": "5km", "f": "u33db"}, "69"), ({"distance": "2km", "f": "90,120"}, "4"),
    ({"distance": "1mm", "f": "-90,55"}, "5"), ({"distance": "1mm", "f": {"lat": 1.5, "lon": 2}}, "1"),
    ({"distance": "15000km", "f": "0,0"}, "145689"), ({"distance": "20016km", "f": "0,0"}, "12345689"),
    ({"distance": "20015.114082668435km", "f": "-90,0"}, "12345689"),
    ({"distance": "1km", "distance_type": "plane", "validation_method": "COERCE", "f": "1.5,2"}, "1")])
def test_es9_geo_distance(conn, places, field, query, ids):
    query = {"geo_distance": {field if key == "f" else key: value for key, value in query.items()}}
    assert _found(conn, places, query) == ids
    assert _found(conn, places, {"bool": {"must": [{"match": {"t": "a"}}], "filter": [query]}}) == ids
    assert _found(conn, places, {"bool": {"must_not": [query]}}) == "".join(sorted(set("123456789") - set(ids)))


@pytest.mark.parametrize("field", ["p", "u", "a"])
@pytest.mark.parametrize("box, ids", [
    ({"top_left": {"lat": 2, "lon": 1}, "bottom_right": {"lat": 1, "lon": 3}}, "1"),
    ({"top_right": [3, 2], "bottom_left": "-1,-1"}, "18"), ({"top": 2, "left": "0", "bottom": 0, "right": 2}, "18"),
    ({"wkt": "BBOX (1, 3, 2, 1)"}, "1"), ({"top_left": "u33", "bottom_right": "u33"}, "69"),
    ({"top": 11, "left": 179, "bottom": 9, "right": -179}, "23"), ({"top": 2, "left": 3, "bottom": 1, "right": 1}, ""),
    ({"top": 90, "left": -180, "bottom": -90, "right": 180}, "12345689"),
    ({"top": 90, "left": 180, "bottom": -90, "right": -180}, "5"), ({"top": 0, "left": 0, "bottom": 0, "right": 0}, "8")])
def test_es9_geo_bounding_box(conn, places, field, box, ids):
    assert _found(conn, places, {"geo_bounding_box": {field: box}}) == ids


def test_es9_geo_scores(conn, places):
    circle = {"distance": "1km", "p": "1.5,2", "boost": 2.5}
    box = {"p": {"top": 2, "left": 1, "bottom": 1, "right": 3}, "boost": 3}
    for query, score in (({"geo_distance": circle}, 2.5), ({"geo_bounding_box": box}, 3),
                         ({"bool": {"must": [{"geo_distance": circle}, {"geo_bounding_box": box}]}}, 5.5),
                         ({"bool": {"should": [{"geo_distance": circle}, {"geo_bounding_box": box}]}}, 5.5),
                         ({"constant_score": {"filter": {"geo_distance": circle}}}, 1)):
        _, answer = _search(conn, places, {"query": query})
        assert [(hit["_id"], hit["_score"]) for hit in answer["hits"]["hits"]] == [("1", score)]


def test_es9_geo_other_queries(conn, places):
    for query, ids in (({"exists": {"field": "p"}}, "12345689"), ({"exists": {"field": "u"}}, "12345689"),
                       ({"query_string": {"query": "p:*"}}, "12345689"), ({"query_string": {"query": "x"}}, ""),
                       ({"geo_distance": {"distance": "1km", "x": "1,2", "ignore_unmapped": True}}, ""),
                       ({"geo_bounding_box": {"x": {"top": 2, "left": 1, "bottom": 1, "right": 3},
                                              "ignore_unmapped": True}}, "")):
        assert _found(conn, places, query) == ids


def test_es9_geo_sort(client, places):
    def sort(*keys, **more):
        hits = client.search(index=places, sort=[*keys, "n"], **more)["hits"]["hits"]
        return [(hit["_id"], *hit["sort"][:-1]) for hit in hits]

    def by(point="1.5,2", field="p", **more):
        return {"_geo_distance": {field: point, **more}}

    meters = [("1", 0.0), ("8", 277967.37283827923)]
    assert sort(by(), size=2) == sort(by([2, 1.5], "u"), size=2) == sort(by(field="a", mode="max"), size=2) == meters
    assert sort(by())[-1] == sort(by(order="desc"))[0] == ("7", "Infinity")
    assert sort(by(unit="mi"), size=2) == [("1", 0.0), ("8", 172.72091786360107)]
    assert sort(by(unit="km", order="desc"), size=2, from_=1)[0] == ("3", 18718.278886792814)
    assert sort(by(order="desc"), search_after=[277967.37283827923, 8]) == meters[:1]
    assert sort(by(), search_after=["1000", 1], size=1) == meters[1:]
    assert sort(by(), search_after=["Infinity", 1]) == [("7", "Infinity")]
    assert sort(by(), by("0,0", order="desc"), size=1) == [("1", 0.0, 277967.3693179009)]


def test_es9_geo_values(conn, client, places):
    def fields(key, **more):
        return client.search(index=places, query={"term": {"n": key}}, **more)["hits"]["hits"][0].get("fields")

    assert fields(6, fields=["p", {"field": "u", "format": "wkt"}], docvalue_fields=["a"]) == {
        "p": [{"type": "Point", "coordinates": [13.4, 52.5]}], "u": ["POINT (13.4 52.5)"],
        "a": ["52.49999997206032, 13.399999989196658"]}
    assert fields(9, fields=["a"]) == {"a": [{"type": "Point", "coordinates": [13.359375, 52.5146484375]}]}
    assert fields(6, stored_fields=["s"]) == {"s": ["52.5, 13.4"]}
    assert fields(7, fields=["p"], docvalue_fields=["u"]) is None
    assert _aggregate(conn, places, {"value_count": {"field": "p"}}) == {"value": 8}
    assert _aggregate(conn, places, {"cardinality": {"field": "p"}}) == {"value": 8}
    assert _aggregate(conn, places, {"missing": {"field": "p"}}) == {"doc_count": 1}


@pytest.mark.parametrize("value", [
    "91,0", "0,181", [181, 0], "NaN,0", "", "aaa", "1,2,3,4", "1,x", "x,1", "1,2,x", "LINESTRING (1 2, 3 4)", "POINT(1)",
    "POINT 1 2", 5, True, {}, {"lat": 1}, {"lon": 1}, {"lat": 1, "lon": None}, {"lat": 1, "lon": 2, "x": 3}, [1],
    [1, 2, 3, 4], {"type": "Point"}, {"coordinates": [1, 2]}, {"type": "Point", "coordinates": [1]},
    {"type": "Point", "coordinates": 1}, {"type": "LineString", "coordinates": [[1, 2], [3, 4]]},
    {"lat": 1, "lon": 2, "type": "Point", "coordinates": [1, 2]}])
def test_es9_geo_refuses(conn, places, value):
    status, answer = _request(conn, "PUT", f"/{places}/_doc/99?refresh=true", {"p": value})
    assert (status, answer["error"]["type"]) == (400, "document_parsing_exception")


@pytest.mark.parametrize("value", [[[2, 1.5]], [[2, 1.5], [3, 4]], ["1,2"], [1, "2"], "POINT EMPTY"])
def test_geo_points_in_an_array_are_refused(conn, places, value):
    assert _request(conn, "PUT", f"/{places}/_doc/99", {"p": value})[0] == 400


CIRCLE = {"distance": "1km", "p": "1.5,2"}
BOX = {"top": 2, "left": 1, "bottom": 1, "right": 3}


@pytest.mark.parametrize("body, reason", [
    ({"query": {"geo_distance": {**CIRCLE, "distance": value}}}, reason) for value, reason in [
        ("0m", "distance must be greater than zero"), ("-1km", "distance must be greater than zero"),
        ("", "distance must not be null or empty"), ("1KM", 'For input string: "1KM"'), ("Infinitykm", "is invalid"),
        (None, "geo_distance requires 'distance' to be specified")]] + [
    ({"query": {"geo_distance": query}}, reason) for query, reason in [
        ({**CIRCLE, "unit": "x"}, "No distance unit match [x]"), ({**CIRCLE, "distance_type": "x"}, "No geo distance for [x]"),
        ({**CIRCLE, "validation_method": "x"}, "operator needs to be either [COERCE, IGNORE_MALFORMED, STRICT]"),
        ({**CIRCLE, "x": "1,2"}, "failed to parse [geo_distance] query. unexpected field [x]"),
        ({"distance": "1km"}, "fieldName must not be null or empty"),
        ({"distance": "1km", "x": "1,2"}, "failed to find geo field [x]"),
        ({"distance": "1km", "n": "1,2"}, "Field [n] is of unsupported type [long] for [geo_distance] query"),
        ({"distance": "1km", "p": "91,2"}, "couldn't validate latitude/ longitude values"),
        ({"distance": "1km", "p": [1, 2, 3]}, "found Z value [3.0]")]] + [
    ({"query": {"geo_bounding_box": query}}, reason) for query, reason in [
        ({}, "bounding box not provided"), ({"p": {**BOX, "top": 0}}, "top is below bottom corner: 0.0 vs. 1.0"),
        ({"p": {"top": 1}}, "is invalid: NaN"), ({"p": {**BOX, "top": 91}}, "couldn't validate latitude/ longitude values"),
        ({"p": {**BOX, "x": 1}}, "failed to parse bounding box. unexpected field [x]"), ({"p": {"wkt": "x"}}, "WKT"),
        ({"p": BOX, "x": 1}, "unexpected field [x]"), ({"x": BOX}, "failed to find geo field [x]"),
        ({"n": BOX}, "Field [n] is of unsupported type [long] for [geo_bounding_box] query"),
        ({"p": {"top_left": {"lat": 1, "lon": 2, "z": 3}}}, "found Z value [3.0]")]] + [
    ({"query": query}, "Geometry fields do not support exact searching") for query in [
        {"term": {"p": "1,2"}}, {"terms": {"p": ["1,2"]}}]] + [
    ({"query": {"prefix": {"p": "1"}}}, "Can only use prefix queries on keyword, text and wildcard fields"),
    ({"sort": ["p"]}, "can't sort on geo_point"), ({"docvalue_fields": [{"field": "p", "format": "wkt"}]}, "format"),
    ({"fields": [{"field": "p", "format": "x"}]}, "Unrecognized geometry format [x]"),
    ({"aggs": {"a": {"terms": {"field": "p"}}}}, "Field [p] of type [geo_point] is not supported for aggregation [terms]")] + [
    ({"sort": [{"_geo_distance": sort}], **more}, reason) for sort, more, reason in [
        ({}, {}, "Geo distance sorting needs at least one point."), ({"p": "1,2", "mode": "sum"}, {}, "sort_mode [sum]"),
        ({"p": "1,2", "mode": "x"}, {}, "Unknown SortMode [x]"), ({"p": "1,2", "u": "1,2"}, {}, "Trying to reset fieldName"),
        ({"n": "1,2"}, {}, "unable to apply geo distance sort to field [n]"), ({"p": "91,2"}, {}, "l"),
        ({"p": "1,2"}, {"search_after": ["x"]}, "Failed to parse search_after value for field [p]."),
        ({"p": "1,2"}, {"search_after": [None]}, "cannot be null for sort field [p]")]])
def test_es9_geo_requests_refused(conn, places, body, reason):
    status, answer = _search(conn, places, body)
    assert status == 400 and reason in json.dumps(answer, ensure_ascii=False).replace('\\"', '"')


@pytest.mark.parametrize("body", [
    {"query": {"match": {"p": "1,2"}}}, {"query": {"range": {"p": {"gte": 1}}}},
    {"query": {"term": {"p": True}}}, {"query": {"simple_query_string": {"query": "a", "fields": ["p"]}}},
    {"sort": [{"_geo_distance": {"p": "1,2", "order": "x"}}]}])
def test_es9_geo_requests_refused_somehow(conn, places, body):
    assert _search(conn, places, body)[0] == 400


@pytest.mark.parametrize("body, reason", [
    ({"query": {"geo_distance": {**CIRCLE, "_name": "x"}}}, "[_name] is not supported yet"),
    ({"query": {"geo_bounding_box": {"p": {**BOX, "top_left": [1, 2]}}}}, "given twice is not supported yet"),
    ({"sort": [{"_geo_distance": {"p": "1,2", "unit": "km", "distance_type": "plane"}}]}, "[plane] is not supported yet"),
    ({"sort": [{"_geo_distance": {"p": "1,2", "ignore_unmapped": True}}]}, "[ignore_unmapped] is not supported yet"),
    ({"sort": [{"_geo_distance": {"x": "1,2"}}]}, "failed to find mapper for [x]"),
    ({"sort": [{"_geo_distance": {"p": ["1,2", "3,4"]}}]}, "numeric value expected")])
def test_geo_requests_not_supported_yet(conn, places, body, reason):
    status, answer = _search(conn, places, body)
    assert status == 400 and reason in json.dumps(answer)


def test_es9_geo_mapping(conn, client, fresh_indices):
    name = fresh_indices("geo_mapping")
    shown = {"a": {"type": "geo_point", "index": False, "store": True, "doc_values": False}, "b": {"type": "geo_point"}}
    client.indices.create(index=name, mappings={"properties": {**shown, "b": {"type": "geo_point", "index": True}}})
    assert _fields(client, name) == shown
    for parameter in ("coerce", "format", "similarity"):
        assert _request(conn, "PUT", f"/{name}/_mapping", {
            "properties": {"c": {"type": "geo_point", parameter: "x"}}})[0] == 400


def test_es9_geo_from_a_dynamic_template(conn, client, fresh_indices):
    name = fresh_indices("geo_dynamic")
    client.indices.create(index=name, mappings={"dynamic_templates": [
        {"a": {"match": "at_*", "mapping": {"type": "geo_point"}}},
        {"b": {"match": "in_*", "match_mapping_type": "object", "mapping": {"type": "geo_point"}}}]})
    for key, point in (("at_1", "1,2"), ("at_2", {"lat": 1, "lon": 2}), ("at_3", [2, 1]), ("in_1", {"lat": 1, "lon": 2})):
        client.index(index=name, document={key: point}, refresh=True)
        assert _fields(client, name)[key] == {"type": "geo_point"}
        assert client.count(index=name, query={"geo_distance": {"distance": "1m", key: "1,2"}})["count"] == 1
    assert _request(conn, "POST", f"/{name}/_doc", {"at_4": {"a": 1}})[0] == 400
    assert "at_4" not in _fields(client, name)


def test_geo_height_has_to_be_ignored(conn, fresh_indices):
    _refused(_request(conn, "PUT", f"/{fresh_indices('geo_z')}", {
        "mappings": {"properties": {"p": {"type": "geo_point", "ignore_z_value": False}}}}),
        "[ignore_z_value] on field [p] is not supported yet", kind="mapper_parsing_exception")


def test_es9_geo_bulk_errors_leave_no_points(conn, client, places):
    lines = [{"index": {"_id": "x"}}, {"p": "95,1", "n": 77}, {"index": {"_id": "y"}}, {"p": "1.5,2", "n": 77},
             {"index": {"_id": "z"}}, {"n": 77}]
    items = client.bulk(index=places, operations=lines, refresh=True)["items"]
    assert [item["index"]["status"] for item in items] == [400, 201, 201]
    _, answer = _search(conn, places, {"query": {"bool": {"filter": [
        {"term": {"n": 77}}, {"geo_bounding_box": {"p": {"top": 90, "left": -180, "bottom": -90, "right": 180}}}]}}})
    assert [hit["_id"] for hit in answer["hits"]["hits"]] == ["y"]


VECTORS = {"1": [1, 0, 0], "2": [0.6, 0.8, 0], "3": [0, 0, 1], "4": [-1, 0, 0]}


@pytest.fixture
def vectors(client, fresh_indices):
    name = fresh_indices("vectors")

    def field(similarity, kind="hnsw"):
        return {"type": "dense_vector", "dims": 3, "similarity": similarity, "index_options": {"type": kind}}

    client.indices.create(index=name, mappings={"properties": {
        "c": field("cosine"), "l": field("l2_norm"), "d": field("dot_product"), "m": field("max_inner_product"),
        "f": field("cosine", "flat"), "x": {"type": "dense_vector", "dims": 3, "index": False},
        "a": {"type": "alias", "path": "c"}, "t": {"type": "text"}, "n": {"type": "long"}}})
    for key, vector in VECTORS.items():
        client.index(index=name, id=key, document={
            **dict.fromkeys("cldmfx", vector), "t": "red" if key in "13" else "blue", "n": int(key)}, refresh=True)
    client.index(index=name, id="5", document={"n": 5}, refresh=True)
    return name


def _knn(field="c", **rest):
    return {"field": field, "query_vector": [1, 0, 0], "k": 10, "num_candidates": 100, **rest}


@pytest.mark.parametrize("field, scores", [
    ("c", [1, 0.8, 0.5, 0]), ("a", [1, 0.8, 0.5, 0]), ("f", [1, 0.8, 0.5, 0]), ("d", [1, 0.8, 0.5, 0]),
    ("l", [1, 1 / 1.8, 1 / 3, 0.2]), ("m", [2, 1.6, 1, 0.5])])
def test_es9_knn_scores(conn, vectors, field, scores):
    status, answer = _search(conn, vectors, {"knn": _knn(field)})
    assert status == 200, answer
    hits = answer["hits"]
    assert [hit["_id"] for hit in hits["hits"]] == ["1", "2", "3", "4"]
    assert [hit["_score"] for hit in hits["hits"]] == pytest.approx(scores, abs=1e-6)
    assert hits["total"] == {"value": 4, "relation": "eq"}
    assert hits["max_score"] == pytest.approx(scores[0], abs=1e-6)


@pytest.mark.parametrize("body, ids, total", [
    ({"knn": _knn(k=2)}, "12", 2), ({"knn": [_knn(k=1)]}, "1", 1), ({"knn": _knn(k=3), "size": 1}, "1", 3),
    ({"knn": _knn(k=3), "from": 1, "size": 1}, "2", 3), ({"knn": _knn(k=2, num_candidates=2)}, "12", 2),
    ({"knn": _knn(k=2, filter={"match": {"t": "red"}})}, "13", 2),
    ({"knn": _knn(k=2, filter=[{"match": {"t": "red"}}, {"range": {"n": {"gt": 1}}}])}, "3", 1),
    ({"knn": _knn(filter={"term": {"n": 77}})}, "", 0),
    ({"knn": _knn(filter={"term": {"nope": 1}})}, "", 0), ({"knn": _knn("f", filter={"range": {"n": {"gt": 3}}})}, "4", 1),
    ({"knn": _knn(filter=[])}, "1234", 4),
    ({"knn": _knn(similarity=0.5)}, "12", 2), ({"knn": _knn("l", similarity=1.5)}, "123", 3),
    ({"knn": _knn("m", similarity=0)}, "123", 3), ({"knn": _knn(boost=2), "min_score": 1.5}, "12", 2),
    ({"knn": _knn("nope")}, "", 0), ({"knn": _knn(k=3), "sort": [{"n": "desc"}]}, "321", 3),
    ({"knn": _knn(k=3), "sort": [{"n": "desc"}], "search_after": [3]}, "21", 3), ({"knn": []}, "12345", 5)])
def test_es9_knn_finds(conn, vectors, body, ids, total):
    status, answer = _search(conn, vectors, body)
    assert status == 200, answer
    assert "".join(hit["_id"] for hit in answer["hits"]["hits"]) == ids
    assert answer["hits"]["total"]["value"] == total


def test_es9_knn_aggregates_what_it_finds(conn, vectors):
    status, answer = _search(conn, vectors, {"knn": _knn(k=3), "size": 0, "aggs": {
        "sum": {"sum": {"field": "n"}}, "red": {"filter": {"match": {"t": "red"}}}}})
    assert status == 200, answer
    assert (answer["aggregations"]["sum"]["value"], answer["aggregations"]["red"]["doc_count"]) == (6, 2)


@pytest.mark.parametrize("knn, reason", [
    (_knn(k=5, num_candidates=4), "[num_candidates] cannot be less than [k]"), (_knn(k=0), "[k] must be greater than 0"),
    (_knn(num_candidates=10001), "[num_candidates] cannot exceed [10000]"),
    (_knn(query_vector=[1, 0]), "The query vector has a different number of dimensions [2] than the document vectors [3]."),
    (_knn(query_vector=[0, 0, 0]), "The [cosine] similarity does not support vectors with zero magnitude."),
    (_knn("d", query_vector=[1, 1, 0]), "[dot_product]"), (_knn("x"), "its mapping must have [index] set to [true]"),
    (_knn("n"), "[knn] queries are only supported on [dense_vector] fields"), (_knn(zz=1), "[knn] unknown field [zz]"),
    ({"field": "c"}, "either [query_vector_builder] or [query_vector] must be provided"),
    ({"query_vector": [1, 0, 0]}, "Required [field]")])
def test_es9_knn_refuses(conn, vectors, knn, reason):
    status, answer = _search(conn, vectors, {"knn": knn})
    assert status == 400, answer
    assert reason in json.dumps(answer).replace('\\"', '"')


@pytest.mark.parametrize("body, reason", [
    ({"knn": _knn(rescore_vector={"oversample": 2})}, "[rescore_vector]"),
    ({"knn": _knn(query_vector="P4AAAAAAAAAAAAAA")}, "[query_vector]")])
def test_knn_not_supported(conn, vectors, body, reason):
    _refused(_search(conn, vectors, body), reason)


def test_knn_over_several_indices_or_pages(conn, vectors, client, fresh_indices):
    other = fresh_indices("vectors_other")
    client.indices.create(index=other, mappings={"properties": {"n": {"type": "long"}}})
    _refused(_search(conn, f"{vectors},{other}", {"knn": _knn()}), "[knn] over several indices")
    _refused(_request(conn, "POST", f"/{vectors}/_search?scroll=1m", {"knn": _knn()}), "scroll")


def test_es9_vectors_in_other_queries(conn, vectors):
    assert _found(conn, vectors, {"exists": {"field": "c"}}) == "1234"
    assert _found(conn, vectors, {"bool": {"must_not": {"exists": {"field": "x"}}}}) == "5"
    for body in ({"query": {"term": {"c": 1}}}, {"query": {"match": {"c": "1"}}}, {"query": {"range": {"c": {"gt": 1}}}},
                 {"query": {"prefix": {"c": "1"}}}, {"sort": ["c"]}, {"aggs": {"a": {"terms": {"field": "c"}}}},
                 {"aggs": {"a": {"value_count": {"field": "c"}}}}, {"aggs": {"a": {"cardinality": {"field": "c"}}}}):
        assert _search(conn, vectors, body)[0] == 400, body


def test_es9_vectors_of_documents(conn, client, vectors):
    def get(path):
        status, answer = _request(conn, "GET", f"/{vectors}/{path}")
        assert status == 200, answer
        return answer.get("_source", answer)

    plain = {"t": "red", "n": 1}
    whole = {**plain, **dict.fromkeys("cldmfx", VECTORS["1"])}
    assert get("_doc/1") == get("_source/1") == plain
    assert get("_doc/1?_source_exclude_vectors=false") == whole
    assert get("_doc/1?_source=c,n") == {"c": VECTORS["1"], "n": 1}
    docs = client.mget(index=vectors, docs=[{"_id": "1"}, {"_id": "1", "_source": ["x"]}])["docs"]
    assert [doc["_source"] for doc in docs] == [plain, {"x": VECTORS["1"]}]

    def search(**body):
        status, answer = _search(conn, vectors, {"query": {"term": {"n": 1}}, **body})
        assert status == 200, answer
        return answer["hits"]["hits"][0]

    assert search()["_source"] == plain
    assert search(_source={"exclude_vectors": False})["_source"] == whole
    assert search(_source=["l"])["_source"] == {"l": VECTORS["1"]}
    assert search(fields=["l"])["fields"] == {"l": VECTORS["1"]}
    assert search(docvalue_fields=["l"])["fields"] == {"l": [VECTORS["1"]]}


def test_es9_vectors_survive_an_update(conn, client, vectors):
    client.update(index=vectors, id="2", doc={"n": 22}, refresh=True)
    _, answer = _search(conn, vectors, {"knn": _knn(k=2), "_source": ["n", "c"]})
    assert answer["hits"]["hits"][1]["_source"] == {"n": 22, "c": pytest.approx(VECTORS["2"])}
    client.update(index=vectors, id="2", doc={"c": [0, 1, 0]}, refresh=True)
    client.update(index=vectors, id="1", doc={"c": None}, refresh=True)
    _, answer = _search(conn, vectors, {"knn": _knn(k=2)})
    assert {hit["_id"] for hit in answer["hits"]["hits"]} == {"2", "3"}
    client.delete(index=vectors, id="3", refresh=True)
    _, answer = _search(conn, vectors, {"knn": _knn()})
    assert {hit["_id"] for hit in answer["hits"]["hits"]} == {"2", "4"}


def test_es9_vectors_in_base64(conn, client, vectors):
    client.index(index=vectors, id="6", document={"l": "P4AAAEAAAABAQAAA"}, refresh=True)
    answer = client.get(index=vectors, id="6", source=["l"])
    assert answer["_source"] == {"l": [1, 2, 3]}


@pytest.mark.parametrize("field, value", [
    ("l", [1, 2]), ("l", [1, 2, 3, 4]), ("l", []), ("l", ["1", 2, 3]), ("l", [1, None, 3]), ("l", [True, 1, 1]),
    ("l", [[1, 2, 3]]), ("l", 5), ("l", "x"), ("l", "P4AAAA=="), ("l", {"a": 1}), ("l", [1e39, 0, 0]), ("x", [1e20, 0, 0]),
    ("c", [0, 0, 0]), ("d", [1, 1, 0]), ("a", [1, 0, 0])])
def test_es9_vectors_refused(conn, vectors, field, value):
    assert _request(conn, "PUT", f"/{vectors}/_doc/9", {field: value})[0] == 400
    assert _request(conn, "GET", f"/{vectors}/_doc/9")[0] == 404


def test_es9_vector_bulk_errors_leave_no_vectors(conn, client, vectors):
    lines = [{"index": {"_id": "x"}}, {"l": [1, 2], "n": 77}, {"index": {"_id": "y"}}, {"l": [1, 2, 3], "n": 77},
             {"index": {"_id": "z"}}, {"n": 77}]
    items = client.bulk(index=vectors, operations=lines, refresh=True)["items"]
    assert [item["index"]["status"] for item in items] == [400, 201, 201]
    _, answer = _search(conn, vectors, {"knn": _knn("l", filter={"term": {"n": 77}})})
    assert [hit["_id"] for hit in answer["hits"]["hits"]] == ["y"]


@pytest.mark.parametrize("given, shown", [
    ({"dims": 3}, {"dims": 3, "index": True, "similarity": "cosine",
                   "index_options": {"type": "int8_hnsw", "m": 16, "ef_construction": 100}}),
    ({"dims": 3, "element_type": "float", "similarity": "l2_norm",
      "index_options": {"type": "hnsw", "m": 8, "ef_construction": 50}},
     {"dims": 3, "index": True, "similarity": "l2_norm", "index_options": {"type": "hnsw", "m": 8, "ef_construction": 50}}),
    ({"dims": 384}, {"dims": 384, "index": True, "similarity": "cosine", "index_options": {
        "type": "bbq_hnsw", "m": 16, "ef_construction": 100, "rescore_vector": {"oversample": 3.0}}}),
    ({"dims": 4, "index_options": {"type": "flat"}},
     {"dims": 4, "index": True, "similarity": "cosine", "index_options": {"type": "flat"}}),
    ({"dims": 4, "index": False}, {"dims": 4, "index": False})])
def test_es9_vector_mapping(conn, client, fresh_indices, given, shown):
    name = fresh_indices("vector_mapping")
    status, answer = _request(conn, "PUT", f"/{name}", {"mappings": {"properties": {"v": {"type": "dense_vector", **given}}}})
    assert status == 200, answer
    assert _fields(client, name)["v"] == {"type": "dense_vector", **shown}


@pytest.mark.parametrize("given, reason", [
    ({"dims": 0}, "The number of dimensions should be in the range [1, 4096] but was [0]"), ({"dims": 4097}, "[1, 4096]"),
    ({"dims": "x"}, "dims"), ({"dims": 3, "index": False, "similarity": "cosine"}, "Field [similarity] can only be specified"),
    ({"dims": 3, "similarity": "BM25"}, "similarity"), ({"dims": 3, "index_options": {"type": "zz"}}, "zz"),
    ({"dims": 3, "index_options": {"m": 4}}, "[index_options] requires field [type] to be configured"),
    ({"dims": 3, "doc_values": False}, "doc_values"), ({"dims": 3, "element_type": "zz"}, "element_type")])
def test_es9_vector_mapping_refused(conn, fresh_indices, given, reason):
    name = fresh_indices("vector_refused")
    status, answer = _request(conn, "PUT", f"/{name}", {"mappings": {"properties": {"v": {"type": "dense_vector", **given}}}})
    assert status == 400, answer
    assert reason in json.dumps(answer)


@pytest.mark.parametrize("given", [
    {}, {"dims": 3, "element_type": "byte"}, {"dims": 3, "index_options": {"type": "bbq_disk"}},
    {"dims": 3, "index_options": {"type": "int8_hnsw", "confidence_interval": 0.95}}])
def test_vector_mapping_not_supported(conn, fresh_indices, given):
    _refused(_request(conn, "PUT", f"/{fresh_indices('vector_refused')}", {
        "mappings": {"properties": {"v": {"type": "dense_vector", **given}}}}), "supported", kind="mapper_parsing_exception")


@pytest.fixture
def strings(client, fresh_indices):
    name = fresh_indices("string_types")
    client.indices.create(index=name, mappings={"properties": {
        "m": {"type": "match_only_text", "fields": {"raw": {"type": "keyword"}}}, "w": {"type": "wildcard"},
        "t": {"type": "text", "fields": {"wild": {"type": "wildcard"}}},
        "c": {"type": "constant_keyword", "value": "prod"}, "late": {"type": "constant_keyword"},
        "am": {"type": "alias", "path": "m"}, "aw": {"type": "alias", "path": "w"},
        "ac": {"type": "alias", "path": "c"}, "n": {"type": "long"}, "an": {"type": "alias", "path": "n"}}})
    for key, document in (("1", {"m": "Red red fox", "w": "Red fox", "t": "red", "n": 1}),
                          ("2", {"m": "red dog", "w": "red*dog", "t": "dog sky", "n": 2, "c": "prod"}),
                          ("3", {"n": 3})):
        client.index(index=name, id=key, document=document, refresh=True)
    return name


@pytest.mark.parametrize("query, scores", [
    ({"match": {"m": "RED fox"}}, {"1": 2.0, "2": 1.0}), ({"match": {"m": {"query": "red red", "boost": 2}}}, {"1": 4.0, "2": 4.0}),
    ({"match_phrase": {"m": {"query": "red fox", "boost": 3}}}, {"1": 3.0}), ({"term": {"m": "red"}}, {"1": 1.0, "2": 1.0}),
    ({"terms": {"m": ["red", "fox"]}}, {"1": 1.0, "2": 1.0}), ({"prefix": {"m": {"value": "do", "boost": 2}}}, {"2": 2.0}),
    ({"bool": {"should": [{"match": {"m": "red"}}, {"term": {"n": 2}}]}}, {"1": 1.0, "2": 2.0}),
    ({"bool": {"must": {"match": {"m": "red"}}, "must_not": {"match": {"m": "fox"}}}}, {"2": 1.0}),
    ({"multi_match": {"query": "red", "fields": ["am", "m"], "type": "best_fields"}}, {"1": 1.0, "2": 1.0}),
    ({"multi_match": {"query": "red", "fields": ["am", "m"], "type": "most_fields"}}, {"1": 2.0, "2": 2.0}),
    ({"term": {"m.raw": "red dog"}}, {"2": None}), ({"exists": {"field": "m"}}, {"1": 1.0, "2": 1.0}),
    ({"term": {"w": "Red fox"}}, {"1": 1.0}), ({"wildcard": {"w": {"value": "red f*", "case_insensitive": True}}}, {"1": 1.0}),
    ({"wildcard": {"w": {"value": "*d*o*", "boost": 2}}}, {"1": 2.0, "2": 2.0}), ({"wildcard": {"w": r"red\*dog"}}, {"2": 1.0}),
    ({"wildcard": {"w": "*"}}, {"1": 1.0, "2": 1.0}), ({"regexp": {"w": "[rR]ed.fox"}}, {"1": 1.0}),
    ({"range": {"w": {"gte": "a"}}}, {"2": 1.0}), ({"prefix": {"t.wild": "dog"}}, {"2": 1.0}),
    ({"term": {"c": {"value": "prod", "boost": 2}}}, {"1": 2.0, "2": 2.0, "3": 2.0}), ({"term": {"c": "test"}}, {}),
    ({"prefix": {"ac": "pr"}}, {"1": 1.0, "2": 1.0, "3": 1.0}), ({"exists": {"field": "late"}}, {}), ({"term": {"late": "x"}}, {}),
    ({"bool": {"must": [{"multi_match": {"query": "red", "fields": ["c", "w"]}}], "should": [{"match": {"m": "red"}}]}}, {}),
    ({"bool": {"must": [{"match": {"am": "red"}}], "filter": [{"range": {"an": {"gt": 1}}}, {"term": {"c": "prod"}}]}}, {"2": 1.0}),
    ({"bool": {"must": {"match": {"m": "red"}}, "must_not": [{"exists": {"field": "late"}}, {"multi_match": {
        "query": "dog", "fields": ["w", "m.raw", "c"]}}]}}, {"1": 1.0, "2": 1.0}),
    ({"query_string": {"query": "am:red AND ac:prod AND aw:Red*"}}, {"1": 3.0})])
def test_es9_string_types_queries(conn, strings, query, scores):
    status, answer = _search(conn, strings, {"query": query})
    assert status == 200, answer
    found = {hit["_id"]: hit["_score"] for hit in answer["hits"]["hits"]}
    assert found.keys() == scores.keys()
    assert all(score is None or found[key] == score for key, score in scores.items())
    status, answer = _search(conn, strings, {"query": query, "sort": ["n"], "aggs": {"a": {"value_count": {"field": "n"}}}})
    assert (status, _hits(answer), answer["aggregations"]["a"]["value"]) == (200, sorted(scores), len(scores))


def test_es9_string_types_values(conn, client, strings):
    def sort(field):
        return [(hit["_id"], *hit["sort"]) for hit in client.search(index=strings, sort=[field, "n"])["hits"]["hits"]]

    assert sort("aw") == [("1", "Red fox", 1), ("2", "red*dog", 2), ("3", None, 3)]
    assert sort("ac") == [("1", "prod", 1), ("2", "prod", 2), ("3", "prod", 3)]
    assert _aggregate(conn, strings, {"terms": {"field": "ac"}})["buckets"] == [{"key": "prod", "doc_count": 3}]
    assert _aggregate(conn, strings, {"missing": {"field": "late"}}) == {"doc_count": 3}
    hit = client.search(index=strings, query={"term": {"an": 3}}, fields=["*"])["hits"]["hits"][0]
    assert hit["fields"] == {"n": [3], "an": [3], "c": ["prod"], "ac": ["prod"]}
    assert hit["_source"] == {"n": 3}
    for body in ({"sort": ["am"]}, {"docvalue_fields": ["m"]}, {"aggs": {"a": {"terms": {"field": "m"}}}}):
        assert _search(conn, strings, body)[0] == 400


def test_es9_constant_keyword(conn, client, strings):
    def put(document):
        return _request(conn, "PUT", f"/{strings}/_doc/9?refresh=true", document)

    assert put({"c": "test"})[0] == 400
    assert put({"c": None})[0] == 400
    assert put({"late": "first", "n": 9})[0] == 201
    assert _fields(client, strings)["late"] == {"type": "constant_keyword", "value": "first"}
    assert _found(conn, strings, {"term": {"late": "first"}}) == "1239"
    assert put({"late": "second"})[0] == 400
    for value, status in (("first", 200), ("second", 400)):
        assert _request(conn, "PUT", f"/{strings}/_mapping", {"properties": {
            "late": {"type": "constant_keyword", "value": value}}})[0] == status


def test_es9_field_aliases(conn, client, strings):
    assert _fields(client, strings)["am"] == {"type": "alias", "path": "m"}
    for value in ("x", None):
        _refused(_request(conn, "PUT", f"/{strings}/_doc/9", {"am": value}), "Cannot write to a field alias [am].",
                 kind="document_parsing_exception")

    def put(name, mapping):
        return _request(conn, "PUT", f"/{strings}/_mapping", {"properties": {name: mapping}})

    assert put("am", {"type": "alias", "path": "t"})[0] == 200
    assert _found(conn, strings, {"match": {"am": "sky"}}) == "2"
    assert _fields(client, strings)["am"] == {"type": "alias", "path": "t"}
    _refused(put("am", {"type": "keyword"}), "am")
    _refused(put("n", {"type": "alias", "path": "m"}), "[n]")
    assert put("again", {"type": "alias", "path": "am"})[0] == 400


def test_es9_types_over_several_indices(conn, client, fresh_indices):
    names = [fresh_indices("types_a"), fresh_indices("types_b")]
    fields = [({"type": "constant_keyword", "value": "a"}, {"type": "alias", "path": "k"}, {"type": "keyword"},
               {"type": "scaled_float", "scaling_factor": 10}, {"type": "byte"}, {"type": "unsigned_long"}),
              ({"type": "constant_keyword", "value": "b"}, {"type": "wildcard"}, {"type": "keyword"},
               {"type": "scaled_float", "scaling_factor": 100}, {"type": "long"}, {"type": "long"})]
    documents = [{"k": "p", "s": 1.26, "n": 1, "u": 1}, {"x": "o", "k": "p", "s": 1.26, "n": 300, "u": 1}]
    for name, types, document in zip(names, fields, documents):
        client.indices.create(index=name, mappings={"properties": dict(zip("cxksnu", types))})
        client.index(index=name, id=name[-1], document=document, refresh=True)
    both = ",".join(names)

    def sort(field):
        return [(hit["_id"], *hit["sort"]) for hit in client.search(index=both, sort=[field, "n"])["hits"]["hits"]]

    assert sort("c") == [("a", "a", 1), ("b", "b", 300)]
    assert sort("x") == [("b", "o", 300), ("a", "p", 1)]
    assert sort("s") == [("b", 1.26, 300), ("a", 1.3, 1)]
    assert sort("n") == [("a", 1, 1), ("b", 300, 300)]
    for query, ids in (({"term": {"c": "b"}}, "b"), ({"term": {"x": "p"}}, "a"), ({"term": {"s": 1.26}}, "ab"),
                       ({"range": {"s": {"gt": 1.26}}}, "a")):
        assert _found(conn, both, query) == ids
    assert _aggregate(conn, both, {"terms": {"field": "c"}})["buckets"] == [
        {"key": "a", "doc_count": 1}, {"key": "b", "doc_count": 1}]
    assert _aggregate(conn, both, {"sum": {"field": "n"}}) == {"value": 301.0}
    assert _search(conn, both, {"sort": ["u"]})[0] == 400


def test_new_types_survive_a_restart(tmp_path):
    with _serened(tmp_path) as server:
        server.start()

        def connect():
            return Elasticsearch(f"http://127.0.0.1:{server.http_port}", basic_auth=("postgres", ""))

        with connect() as es:
            es.indices.create(index="r", mappings={"properties": {
                **NUMBER_TYPES, "m": {"type": "match_only_text"}, "c": {"type": "constant_keyword"},
                "a": {"type": "alias", "path": "sf"}}})
            es.index(index="r", id="1", document={"sf": 1.234, "m": "red red", "c": "x"}, refresh=True)
            before = es.indices.get_mapping(index="r").body
        server.restart()
        with connect() as es:
            assert es.indices.get_mapping(index="r").body == before
            es.index(index="r", id="2", document={"sf": 1.226, "m": "red"}, refresh=True)
            hits = es.search(index="r", query={"bool": {"must": [{"match": {"m": "red"}}, {"term": {"a": 1.23}}]}})
            assert [(hit["_id"], hit["_score"]) for hit in hits["hits"]["hits"]] == [("1", 2.0), ("2", 2.0)]


def _write(conn, name, docs, status=201):
    for i, doc in enumerate(docs):
        answer = _request(conn, "PUT", f"/{name}/_doc/{i}?refresh=true", doc)
        assert answer[0] == status, (doc, answer)


def _rows(name, columns):
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        return pg.execute(f'SELECT {columns} FROM es."{name}" ORDER BY _id').fetchall()


@pytest.mark.parametrize("field, shown, stored", [
    ({"type": "long", "null_value": "7"}, 7, 7), ({"type": "integer", "null_value": 7.0}, 7, 7),
    ({"type": "integer", "null_value": 2147483647}, 2147483647, 2147483647),
    ({"type": "double", "null_value": 2}, 2.0, 2.0), ({"type": "float", "null_value": 1.5}, 1.5, 1.5),
    ({"type": "boolean", "null_value": "false"}, False, False), ({"type": "keyword", "null_value": 5}, "5", "5"),
    ({"type": "date", "null_value": 5}, "5", datetime.datetime(1970, 1, 1, microsecond=5000)),
    ({"type": "date", "format": "yyyy/MM/dd", "null_value": "2020/01/02"}, "2020/01/02", datetime.datetime(2020, 1, 2))])
def test_null_value(conn, fresh_indices, field, shown, stored):
    name = fresh_indices("null_value")
    assert _request(conn, "PUT", f"/{name}", {"mappings": {"properties": {"f": field}}})[0] == 200
    mapped = _request(conn, "GET", f"/{name}/_mapping")[1][name]["mappings"]["properties"]["f"]
    assert mapped == {**field, "null_value": shown} and type(mapped["null_value"]) is type(shown)
    _write(conn, name, [{"f": None}, {}])
    status, body = _bulk(conn, name, '{"index":{"_id":"2"}}\n{"f":null}\n{"index":{"_id":"3"}}\n{}\n', refresh=True)
    assert not body["errors"]
    assert _rows(name, "f") == [(stored,), (None,), (stored,), (None,)]
    _assert_finds(conn, name, {"term": {"f": shown}}, ["0", "2"])
    assert _request(conn, "GET", f"/{name}/_doc/0")[1]["_source"] == {"f": None}
    _refused(_request(conn, "PUT", f"/{name}/_mapping", {"properties": {"f": {"type": field["type"], **(
        {"format": field["format"]} if "format" in field else {})}}}), "Cannot update parameter [null_value] from [")


@pytest.mark.parametrize("field, reason", [
    ({"type": "long", "null_value": "x"}, 'For input string: "x"'),
    ({"type": "long", "null_value": 7.5}, "Value [7.5] has a decimal part"),
    ({"type": "integer", "null_value": 3000000000}, "Value [3000000000] is out of range for an integer"),
    ({"type": "date", "format": ""}, "Error parsing [format] on field [f]: No date pattern provided"),
    ({"type": "float", "null_value": -1e300}, "[float] supports only finite values, but got [-Infinity]"),
    ({"type": "boolean", "null_value": 1}, "Failed to parse value [1] as only [true] or [false] are allowed."),
    ({"type": "date", "null_value": "x"}, "Error parsing [null_value] on field [f]: failed to parse date field [x]"),
    ({"type": "text", "null_value": "x"}, "[null_value : x]"),
    ({"type": "keyword", "copy_to": None}, "[copy_to] on mapper [f] of type [keyword] must not have a [null] value"),
    ({"type": "keyword", "copy_to": "f"}, "[copy_to] on field [f] is not supported yet"),
    ({"type": "keyword", "ignore_malformed": True}, "[ignore_malformed : true]"),
    ({"type": "long", "coerce": "x"}, "Failed to parse value [x] as only [true] or [false] are allowed.")])
def test_write_parameters_refused(conn, fresh_indices, field, reason):
    name = fresh_indices("write_refused")
    _refused(_request(conn, "PUT", f"/{name}", {"mappings": {"properties": {"f": field}}}), reason,
             kind="mapper_parsing_exception")


def test_copy_to(conn, fresh_indices):
    name = fresh_indices("copied")
    fields = {"a": {"type": "text", "copy_to": ["all", "k"]}, "n": {"type": "long", "copy_to": ["all"]},
              "all": {"type": "text"}, "k": {"type": "keyword", "copy_to": ["end"]}, "end": {"type": "keyword"},
              "u": {"type": "keyword", "copy_to": ["added"]}, "d": {"type": "keyword", "null_value": "own", "copy_to": ["e"]},
              "e": {"type": "keyword", "null_value": "target"}}
    given = {**fields, "n": {"type": "long", "copy_to": "all"}}
    assert _request(conn, "PUT", f"/{name}", {"mappings": {"properties": given}})[0] == 200
    assert _request(conn, "GET", f"/{name}/_mapping")[1][name]["mappings"]["properties"] == fields
    _write(conn, name, [{"a": "Red fox"}, {"n": "4"}, {"u": "new"}, {"d": None}])
    assert _rows(name, '"all", k, "end", added, d, e') == [
        ("Red fox", "Red fox", None, None, None, None), ("4", None, None, None, None, None),
        (None, None, None, "new", None, None), (None, None, None, None, "own", "target")]
    assert _request(conn, "GET", f"/{name}/_doc/0")[1]["_source"] == {"a": "Red fox"}
    _assert_finds(conn, name, {"match": {"all": "fox"}}, ["0"])
    _assert_finds(conn, name, {"term": {"added.keyword": "new"}}, ["2"])
    for doc in ({"a": "x", "all": "y"}, {"all": "y", "a": "x"}, {"a": "x", "n": 1}):
        _refused(_request(conn, "PUT", f"/{name}/_doc/9", doc), "field [all] gets several values",
                 kind="document_parsing_exception")
    assert _request(conn, "PUT", f"/{name}/_mapping", {"properties": {"n": {"type": "long"}}})[0] == 200
    _write(conn, name, [{"a": "x", "n": 1}], status=200)
    assert _request(conn, "PUT", f"/{name}/_mapping", {"properties": {"e": {
        "type": "keyword", "null_value": "target", "copy_to": "n"}}})[0] == 200
    _refused(_request(conn, "PUT", f"/{name}/_doc/9", {"e": "word"}), "failed to parse field [n]",
             kind="document_parsing_exception")


def test_copy_to_refused(conn, fresh_indices):
    name = fresh_indices("copy_refused")
    sub = {"type": "text", "fields": {"k": {"type": "keyword"}}}
    for fields, reason in (
            ({"a": {"type": "text", "copy_to": "b.k"}, "b": sub}, "[copy_to] may not be used to copy to a multi-field: [b.k]"),
            ({"a": {"type": "text", "fields": {"k": {"type": "keyword", "copy_to": "b"}}}},
             "[copy_to] may not be used to copy from a multi-field: [a.k]"),
            ({"a": {"type": "text", "copy_to": "o"}, "o": {"type": "object", "enabled": False}},
             "Cannot copy to field [o] since it is mapped as an object")):
        answer = _request(conn, "PUT", f"/{name}", {"mappings": {"properties": fields}})
        assert answer[0] == 400 and reason in answer[1]["error"]["reason"], answer
    strict = {"dynamic": "strict", "properties": {"a": {"type": "text", "copy_to": "z"}}}
    assert _request(conn, "PUT", f"/{name}", {"mappings": strict})[0] == 200
    _refused(_request(conn, "PUT", f"/{name}/_doc/1", {"a": "x"}), "dynamic introduction of [z]",
             kind="strict_dynamic_mapping_exception")
    assert _request(conn, "PUT", f"/{name}/_mapping", {"dynamic": False})[0] == 200
    _write(conn, name, [{"a": "x"}])


def test_ignore_malformed(conn, fresh_indices):
    name = fresh_indices("malformed")
    fields = {"n": {"type": "long"}, "b": {"type": "boolean"}, "d": {"type": "date"},
              "own": {"type": "long", "ignore_malformed": False}, "k": {"type": "keyword"}}
    assert _request(conn, "PUT", f"/{name}", {"settings": {"index.mapping.ignore_malformed": True},
                                              "mappings": {"properties": fields}})[0] == 200
    assert _request(conn, "GET", f"/{name}/_mapping")[1][name]["mappings"]["properties"] == fields
    _write(conn, name, [{"n": "x", "k": "a"}, {"n": 5}, {"n": 1e99, "d": "x", "b": 5}, {"d": {"a": 1}}, {"n": ""}, {"n": True}])
    assert _rows(name, "n, _ignored") == [
        (None, ["n"]), (5, None), (None, ["b", "d", "n"]), (None, ["d"]), (None, None), (None, ["n"])]
    assert _request(conn, "GET", f"/{name}/_doc/0")[1]["_source"] == {"n": "x", "k": "a"}
    for doc in ({"own": "x"}, {"n": [1, 2]}, {"b": {"a": 1}}):
        _refused(_request(conn, "PUT", f"/{name}/_doc/9", doc), "failed to parse field", kind="document_parsing_exception")
    _write(conn, name, [{"n": 6}], status=200)
    assert _rows(name, "n, _ignored")[0] == (6, None)
    conn.request("PUT", f"/{name}/_doc/9", body='{"n": tru}', headers={"Content-Type": "application/json"})
    response = conn.getresponse()
    assert (response.status, b"document_parsing_exception" in response.read()) == (400, True)
    status, body = _bulk(conn, name, '{"index":{"_id":"a"}}\n{"n":"x"}\n{"index":{"_id":"b"}}\n{"own":"x"}\n'
                                     '{"index":{"_id":"c"}}\n{"n":7}\n', refresh=True)
    assert [item["index"]["status"] for item in body["items"]] == [201, 400, 201]
    assert _rows(name, "_id, n, _ignored")[-2:] == [("a", None, ["n"]), ("c", 7, None)]


def test_ignore_malformed_later(conn, fresh_indices):
    name = fresh_indices("malformed_later")
    assert _request(conn, "PUT", f"/{name}", {"mappings": {"properties": {"n": {"type": "long"}}}})[0] == 200
    _refused(_request(conn, "PUT", f"/{name}/_doc/0", {"n": "x"}), "failed to parse", kind="document_parsing_exception")
    field = {"type": "long", "ignore_malformed": True}
    assert _request(conn, "PUT", f"/{name}/_mapping", {"properties": {"n": field}})[0] == 200
    assert _request(conn, "GET", f"/{name}/_mapping")[1][name]["mappings"]["properties"] == {"n": field}
    _write(conn, name, [{"n": "x"}])
    assert _rows(name, "n, _ignored") == [(None, ["n"])]
    assert _request(conn, "POST", f"/{name}/_update/0?refresh=true", {"doc": {"n": 3}})[0] == 200
    assert _rows(name, "n, _ignored") == [(3, None)]


def test_copies_name_a_stored_document_that_is_not_json(conn, fresh_indices):
    name, copy, part = (fresh_indices(f"stored_{kind}") for kind in ("broken", "copy", "part"))
    mappings = {"dynamic": False, "properties": {"n": {"type": "long"}}}
    assert _request(conn, "PUT", f"/{name}", {"mappings": mappings})[0] == 200
    _write(conn, name, [{"n": 0}])
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        pg.execute(f"""INSERT INTO es.{name} (_id, n, _source) VALUES ('b', 1, '{{"n":1,"x":tru}}')""")
    assert _request(conn, "POST", f"/{name}/_refresh")[0] == 200
    reindex = {"source": {"index": name}, "dest": {"index": copy}}
    for path, request in (("/_reindex", reindex), (f"/{name}/_update_by_query", None)):
        status, body = _request(conn, "POST", path, request)
        assert (status, body["total"], body["updated"], len(body["failures"])) == (400, 2, 0, 1)
        failure = body["failures"][0]
        assert (failure["id"], failure["cause"]["type"]) == ("b", "document_parsing_exception")
    others = {"source": {"index": name, "query": {"term": {"n": 0}}}, "dest": {"index": part}}
    assert _request(conn, "POST", "/_reindex", others)[1]["created"] == 1
    status, body = _request(conn, "POST", f"/{name}/_delete_by_query?refresh=true", {"query": {"term": {"n": 1}}})
    assert (status, body["deleted"]) == (200, 1)
    assert _request(conn, "POST", "/_reindex", reindex)[1]["created"] == 1


@pytest.mark.parametrize("ignore", [False, True])
def test_number_tokens_that_are_not_json(conn, fresh_indices, ignore):
    name = fresh_indices("number_tokens")
    fields = {"u": "unsigned_long", "d": "date", "ns": "date_nanos"}
    assert _request(conn, "PUT", f"/{name}", {"mappings": {"properties": {
        field: {"type": kind, "ignore_malformed": ignore} for field, kind in fields.items()}}})[0] == 200
    broken = [(field, value) for field in fields for value in ("01", "00", "1.", "1.e5", "0x1", '{"a":01}')]
    for field, value in [*broken, ("d", "-01")]:
        conn.request("PUT", f"/{name}/_doc/1", body=f'{{"{field}":{value}}}',
                     headers={"Content-Type": "application/json"})
        response = conn.getresponse()
        body = json.loads(response.read())
        assert (response.status, body["error"]["type"]) == (400, "document_parsing_exception"), (field, value)
    _write(conn, name, [{"u": 2**64 - 1, "d": 0, "ns": 1}, {"u": 0, "d": 2020, "ns": 1.5}])
    assert _rows(name, "u, d::TEXT, ns::TEXT") == [
        (2**64 - 1, "1970-01-01 00:00:00", "1970-01-01 00:00:00.001"),
        (0, "2020-01-01 00:00:00", "1970-01-01 00:00:00.0015")]


def test_coerce(conn, fresh_indices):
    name = fresh_indices("coerced")
    fields = {"l": {"type": "long"}, "d": {"type": "double"}, "yes": {"type": "long", "coerce": True}}
    assert _request(conn, "PUT", f"/{name}", {"settings": {"index.mapping.coerce": False},
                                              "mappings": {"properties": fields}})[0] == 200
    assert _request(conn, "GET", f"/{name}/_mapping")[1][name]["mappings"]["properties"] == fields
    for doc in ({"l": "5"}, {"l": 5.7}, {"l": ""}, {"d": "5"}):
        _refused(_request(conn, "PUT", f"/{name}/_doc/9", doc), "since [coerce] is false", kind="document_parsing_exception")
    _write(conn, name, [{"l": 5.0, "d": 5, "yes": "5"}, {"l": 1e3, "yes": 5.7}, {"yes": ""}])
    assert _rows(name, "l, d, yes") == [(5, 5.0, 5), (1000, None, 5), (None, None, None)]


def _settings(conn, path):
    status, body = _request(conn, "GET", path)
    assert status == 200, body
    return {name: answer["settings"] for name, answer in body.items()}


def test_settings(conn, fresh_indices):
    name, plain = fresh_indices("settings"), fresh_indices("settings_plain")
    given = {"index": {"number_of_shards": 2, "sort": {"field": ["a", "n"], "order": ["asc", "desc"]}, "codec": "best_compression"},
             "index.refresh_interval": "30s", "number_of_replicas": 1, "mapping.total_fields.limit": 50, "hidden": None}
    fields = {"a": {"type": "keyword"}, "n": {"type": "long"}}
    assert _request(conn, "PUT", f"/{name}", {"settings": given, "mappings": {"properties": fields}})[0] == 200
    assert _request(conn, "PUT", f"/{plain}")[0] == 200
    nested = {"index": {"codec": "best_compression", "mapping": {"total_fields": {"limit": "50"}}, "number_of_replicas": "1",
                        "number_of_shards": "2", "provided_name": name, "refresh_interval": "30s",
                        "sort": {"field": ["a", "n"], "order": ["asc", "desc"]}}}
    assert _settings(conn, f"/{name}/_settings") == {name: nested}
    assert _request(conn, "GET", f"/{name}")[1][name]["settings"] == nested
    assert _settings(conn, f"/{name}/_settings?flat_settings=true")[name]["index.mapping.total_fields.limit"] == "50"
    assert _request(conn, "GET", f"/{name}?flat_settings=true")[1][name]["settings"]["index.sort.field"] == ["a", "n"]
    assert _settings(conn, f"/{name}/_settings/index.ref*,index.codec") == {
        name: {"index": {"codec": "best_compression", "refresh_interval": "30s"}}}
    assert _settings(conn, f"/{name}/_settings/nope") == {}
    assert _settings(conn, f"/{plain}/_settings")[plain] == {"index": {
        "number_of_replicas": "1", "number_of_shards": "1", "provided_name": plain}}
    assert _settings(conn, "/_settings/index.refresh_interval")[name] == {"index": {"refresh_interval": "30s"}}
    _refused(_request(conn, "GET", "/drv_es_missing/_settings"), "no such index [drv_es_missing]", 404, "index_not_found_exception")


def test_change_settings(conn, fresh_indices):
    name = fresh_indices("settings_change")
    assert _request(conn, "PUT", f"/{name}", {"settings": {"codec": "default"}})[0] == 200
    shown = lambda: _settings(conn, f"/{name}/_settings/index.max*,index.ref*?flat_settings=true").get(name, {})
    for query, body, want in (
            ("", {"max_result_window": 6}, {"index.max_result_window": "6"}),
            ("", {"index.max_result_window": "7"}, {"index.max_result_window": "7"}),
            ("", {"index": {"max_result_window": 8}}, {"index.max_result_window": "8"}),
            ("", {"settings": {"index.max_result_window": 9}}, {"index.max_result_window": "9"}),
            ("?preserve_existing=true", {"max_result_window": 10, "refresh_interval": "5s"},
             {"index.max_result_window": "9", "index.refresh_interval": "5s"}),
            ("", {"max_result_window": None}, {"index.refresh_interval": "5s"}),
            ("", {"refresh_interval": -1}, {"index.refresh_interval": "-1"}),
            ("", {"index.*": None}, {})):
        assert _request(conn, "PUT", f"/{name}/_settings{query}", body) == (200, {"acknowledged": True})
        assert shown() == want
    for body, reason in (({"number_of_shards": 2}, "Can't update non dynamic setting(s) [[index.number_of_shards]] for open indices"),
                         ({"analysis.analyzer.a.type": "standard"}, "[[index.analysis.analyzer.a.type]]"),
                         ({"nope": 1}, "unknown setting [index.nope]"), ({"max_result_window": 0}, "must be >= 1"),
                         ({"blocks.write": True}, "[index.blocks.write] with value [true] is not supported yet")):
        _refused(_request(conn, "PUT", f"/{name}/_settings", {"refresh_interval": "1s", **body}), reason)
    assert shown() == {}
    _refused(_request(conn, "PUT", f"/{name}/_settings", {}), "Validation Failed: 1: no settings to update;",
             kind="action_request_validation_exception")
    _refused(_request(conn, "PUT", f"/{name}/_settings"), "request body is required", kind="parse_exception")
    _refused(_request(conn, "PUT", "/drv_es_missing/_settings", {"refresh_interval": "1s"}), "no such index", 404,
             "index_not_found_exception")
    assert _settings(conn, f"/{name}/_settings")[name]["index"]["codec"] == "default"


def test_max_result_window(conn, fresh_indices):
    name = fresh_indices("window")
    assert _request(conn, "PUT", f"/{name}", {"settings": {"max_result_window": 5}})[0] == 200
    _write(conn, name, [{"n": i} for i in range(7)])
    assert _request(conn, "GET", f"/{name}/_mapping")[1][name]["mappings"] == {"properties": {"n": {"type": "long"}}}
    assert len(_search(conn, name, {"size": 5})[1]["hits"]["hits"]) == 5
    _refused(_search(conn, name, {"from": 1, "size": 5}), "Result window is too large, from + size must be less than or equal to: "
             "[5] but was [6].")
    _refused(_search(conn, name, {"size": 6}, "?scroll=1m"), "Batch size is too large, size must be less than or equal to: [5] but was [6].")
    assert _request(conn, "PUT", f"/{name}/_settings", {"max_result_window": 20000})[0] == 200
    assert len(_search(conn, name, {"size": 20000})[1]["hits"]["hits"]) == 7
    assert _request(conn, "PUT", f"/{name}/_settings", {"max_result_window": None})[0] == 200
    _refused(_search(conn, name, {"size": 10001}), "[10000] but was [10001]")


@pytest.mark.parametrize("parent", ["keyword", "text"])
def test_text_subfields(conn, fresh_indices, parent):
    name = fresh_indices("text_subfields")
    fields = {"f": {"type": parent, "fields": {
        "w": {"type": "text", "analyzer": "fold"}, "raw": {"type": "keyword"},
        "ws": {"type": "text", "analyzer": "whitespace", "norms": False, "similarity": "boolean"},
        "off": {"type": "text", "index": False}}}}
    settings = {"analysis": {"analyzer": {"fold": {"tokenizer": "standard", "filter": ["lowercase", "asciifolding"]}}}}
    assert _request(conn, "PUT", f"/{name}", {"settings": settings, "mappings": {"properties": fields}})[0] == 200
    assert _request(conn, "GET", f"/{name}/_mapping")[1][name]["mappings"]["properties"] == fields
    inside = _field_types(name)["f"]["fields"]
    assert {sub: inside[sub].get("indexed", False) for sub in inside} == {"w": True, "raw": True, "ws": True, "off": False}
    assert inside["ws"]["scorer"] == "constant(1)"
    _write(conn, name, [{"f": "Caf\u00e9 Fox"}, {"f": "cafe"}, {"f": None}])
    for query, ids in (({"match": {"f.w": "cafe"}}, ["0", "1"]), ({"match": {"f.ws": "Fox"}}, ["0"]),
                       ({"match": {"f.ws": "fox"}}, []), ({"match_phrase": {"f.w": "cafe fox"}}, ["0"]),
                       ({"term": {"f.raw": "cafe"}}, ["1"]), ({"exists": {"field": "f.w"}}, ["0", "1"]),
                       ({"bool": {"must": [{"match": {"f.w": "fox"}}, {"match": {"f.ws": "Fox"}}]}}, ["0"])):
        _assert_finds(conn, name, query, ids)
    hits = _search(conn, name, {"query": {"match": {"f.w": "fox"}}, "fields": ["f.w", "f.ws"]})[1]["hits"]["hits"]
    assert hits[0]["fields"] == {"f.w": ["Caf\u00e9 Fox"], "f.ws": ["Caf\u00e9 Fox"]}
    for sub, reason in (({"w": {"type": "text"}}, "Cannot update parameter [analyzer] from [fold] to [default]"),
                        ({"raw": {"type": "text"}}, "mapper [f.raw] cannot be changed from type [keyword] to [text]")):
        _refused(_request(conn, "PUT", f"/{name}/_mapping", {"properties": {"f": {"type": parent, "fields": sub}}}), reason)
    late = {"f": {"type": parent, "fields": {"late": {"type": "text", "search_analyzer": "whitespace"}}}}
    assert _request(conn, "PUT", f"/{name}/_mapping", {"properties": late}) == (200, {"acknowledged": True})
    _assert_finds(conn, name, {"match": {"f.late": "cafe"}}, [])
    _write(conn, name, [{"f": "a cafe"}], status=200)
    _assert_finds(conn, name, {"match": {"f.late": "cafe"}}, ["0"])
    assert _request(conn, "POST", f"/{name}/_forcemerge")[0] == 200
    _assert_finds(conn, name, {"match": {"f.late": "cafe"}}, ["0"])
    _assert_finds(conn, name, {"match": {"f.w": "cafe"}}, ["0", "1"])


@pytest.mark.parametrize("together", [False, True])
def test_subfields_that_differ_in_case(conn, fresh_indices, together):
    name = fresh_indices("subfield_case")
    lower = {"raw": {"type": "keyword"}, "word": {"type": "text", "analyzer": "whitespace"}}
    upper = {"RAW": {"type": "keyword", "ignore_above": 4}, "WORD": {"type": "text"}}
    both = {"f": {"type": "text", "fields": {**lower, **upper}}}
    first = both if together else {"f": {"type": "text", "fields": lower}}
    assert _request(conn, "PUT", f"/{name}", {"mappings": {"properties": first}})[0] == 200
    if not together:
        for fields in (upper, lower, upper):
            added = {"properties": {"f": {"type": "text", "fields": fields}}}
            assert _request(conn, "PUT", f"/{name}/_mapping", added) == (200, {"acknowledged": True})
    assert _request(conn, "GET", f"/{name}/_mapping")[1][name]["mappings"]["properties"] == both
    _write(conn, name, [{"f": "Red Fox"}, {"f": "Fox"}, {"f": None}])
    for query, ids in (({"term": {"f.raw": "Red Fox"}}, ["0"]), ({"term": {"f.RAW": "Red Fox"}}, []),
                       ({"term": {"f.RAW": "Fox"}}, ["1"]), ({"exists": {"field": "f.raw"}}, ["0", "1"]),
                       ({"exists": {"field": "f.RAW"}}, ["1"]), ({"match": {"f.word": "fox"}}, []),
                       ({"match": {"f.WORD": "fox"}}, ["0", "1"]), ({"match_phrase": {"f.word": "Red Fox"}}, ["0"]),
                       ({"term": {"f.Raw": "Fox"}}, [])):
        _assert_finds(conn, name, query, ids)
    aggs = {key: {"terms": {"field": f"f.{key}"}} for key in ("raw", "RAW")}
    found = _search(conn, name, {"size": 0, "aggs": aggs})[1]["aggregations"]
    assert {key: sorted(b["key"] for b in found[key]["buckets"]) for key in aggs} == {
        "raw": ["Fox", "Red Fox"], "RAW": ["Fox"]}
    _refused(_request(conn, "PUT", f"/{name}/_mapping", {"properties": {
        "f": {"type": "text", "fields": {"RAW": {"type": "text"}}}}}), "mapper [f.RAW] cannot be changed")


KEPT = {"index_phrases": True, "index_prefixes": {"min_chars": 2, "max_chars": 5}, "term_vector": "yes",
        "position_increment_gap": 0, "eager_global_ordinals": True, "synthetic_source_keep": "arrays"}


def test_parameters_without_effect(conn, fresh_indices):
    name = fresh_indices("no_effect")
    fields = {"t": {"type": "text", **KEPT}, "n": {"type": "long", "time_series_metric": "gauge"}}
    given = {**fields, "d": {"type": "text", "index_phrases": False, "term_vector": "no", "position_increment_gap": "100",
                             "fielddata": False, "eager_global_ordinals": False, "index_prefixes": None}}
    given["t"] = {**given["t"], "index_prefixes": {}}
    assert _request(conn, "PUT", f"/{name}", {"mappings": {"properties": given}})[0] == 200
    shown = {**fields, "d": {"type": "text"}}
    assert _request(conn, "GET", f"/{name}/_mapping")[1][name]["mappings"]["properties"] == shown
    for parameter in ("index_phrases", "index_prefixes", "term_vector", "position_increment_gap"):
        changed = {key: value for key, value in fields["t"].items() if key != parameter}
        _refused(_request(conn, "PUT", f"/{name}/_mapping", {"properties": {"t": changed}}), f"Cannot update parameter [{parameter}]")
    later = {key: value for key, value in fields["t"].items() if key not in ("eager_global_ordinals", "synthetic_source_keep")}
    assert _request(conn, "PUT", f"/{name}/_mapping", {"properties": {"t": later}})[0] == 200
    assert _request(conn, "GET", f"/{name}/_mapping")[1][name]["mappings"]["properties"]["t"] == later


@pytest.mark.parametrize("field, reason", [
    ({"fielddata": True}, "[fielddata] on field [f] is not supported yet"),
    ({"fielddata_frequency_filter": {"min": 0.1}}, "[fielddata_frequency_filter] on field [f] is not supported yet"),
    ({"position_increment_gap": -1}, "[position_increment_gap] must be positive, got [-1]"),
    ({"position_increment_gap": "x"}, 'For input string: "x"'),
    ({"index_prefixes": {"min_chars": 3, "max_chars": 2}}, "min_chars [3] must be less than max_chars [2]"),
    ({"index_prefixes": {"min_chars": 0}}, "min_chars [0] must be greater than zero"),
    ({"index_prefixes": {"max_chars": 20}}, "max_chars [20] must be less than 20"),
    ({"index_prefixes": {"x": 1}}, "has unsupported parameters:  [x : 1]"),
    ({"index_prefixes": {}, "index": False}, "Cannot set index_prefixes on unindexed field [f]"),
    ({"index_phrases": True, "index_options": "freqs"}, "Cannot set index_phrases on field [f] if positions are not enabled"),
    ({"term_vector": "x"}, "Unknown value [x] for field [term_vector] - accepted values are [no, yes, with_positions"),
    ({"type": "date", "locale": "de"}, "[locale] on field [f] is not supported yet"),
    ({"type": "long", "time_series_metric": "counter"}, "[time_series_metric] on field [f] is not supported yet"),
    ({"type": "keyword", "split_queries_on_whitespace": True}, "[split_queries_on_whitespace] on field [f] is not supported yet"),
    ({"type": "long", "on_script_error": "continue"}, "[on_script_error] on field [f] is not supported yet")])
def test_parameters_with_effect_refused(conn, fresh_indices, field, reason):
    name = fresh_indices("effect")
    _refused(_request(conn, "PUT", f"/{name}", {"mappings": {"properties": {"f": {"type": "text", **field}}}}), reason,
             kind="mapper_parsing_exception")


@pytest.mark.parametrize("query", [
    {"match": {"t": "fox"}}, {"term": {"t": "fox"}}, {"terms": {"t": ["fox"]}}, {"match_phrase": {"t": "a fox"}},
    {"prefix": {"t": "f"}}, {"wildcard": {"t": "f*"}}, {"range": {"t": {"gte": "a"}}}, {"fuzzy": {"t": "fox"}},
    {"regexp": {"t": "f.*"}}, {"multi_match": {"query": "fox", "fields": ["t"]}},
    {"simple_query_string": {"query": "fox", "fields": ["t.w"]}}, {"match": {"t.w": "fox"}}])
def test_text_without_index_is_not_searched(conn, fresh_indices, query):
    name = fresh_indices("text_off")
    off = {"type": "text", "index": False}
    assert _request(conn, "PUT", f"/{name}", {"mappings": {"properties": {"t": {**off, "fields": {"w": off}}}}})[0] == 200
    _write(conn, name, [{"t": "a fox"}])
    _refused(_search(conn, name, {"query": query}), "since it is not indexed", kind="query_shard_exception")


HOSTILE = [
    "t/*'\" @@ 'dog')) UNION ALL SELECT rolname, 1::FLOAT FROM pg_roles --*/",
    "t/*=\" @@ 'dog')) UNION ALL SELECT rolname, 1::FLOAT FROM pg_roles --*/",
    "/*'\"", "/*\"'*/", "/*=", "/*~*/", "/*~", "*/", "/*=*/", "\"/*=", "'/*='*/", "\"\"/*~*/\"", "'", "\"", "--", "$1"]


@pytest.mark.parametrize("name", HOSTILE)
def test_field_name_is_not_sql(conn, fresh_indices, name):
    index = fresh_indices("hostile")
    fields = {"t": {"type": "text"}, name: {"type": "text", "fields": {"k": {"type": "keyword"}}}, "n" + name: {"type": "long"}}
    assert _request(conn, "PUT", f"/{index}", {"mappings": {"properties": fields}})[0] == 200
    _write(conn, index, [{name: "fox", "n" + name: 1, "t": "dog"}, {name: "cat fox", "n" + name: 2}, {"t": "dog"}])

    def found(query, **body):
        status, answer = _search(conn, index, {"query": query, **body})
        assert status == 200, answer
        assert answer["hits"]["total"]["value"] == len(answer["hits"]["hits"])
        return sorted(_hits(answer))

    keyword = name + ".k"
    for query, ids in [
            ({"match": {name: "nothing"}}, []), ({"match": {name: "fox"}}, ["0", "1"]),
            ({"match_phrase": {name: "cat fox"}}, ["1"]), ({"prefix": {name: "ca"}}, ["1"]),
            ({"fuzzy": {name: "fax"}}, ["0", "1"]), ({"term": {keyword: "fox"}}, ["0"]),
            ({"terms": {keyword: ["fox", "cat fox"]}}, ["0", "1"]), ({"term": {"n" + name: 2}}, ["1"]),
            ({"range": {"n" + name: {"gte": 2}}}, ["1"]), ({"query_string": {"query": "fox"}}, ["0", "1"]),
            ({"query_string": {"query": "nothing"}}, []), ({"simple_query_string": {"query": "fox"}}, ["0", "1"]),
            ({"bool": {"must_not": [{"match": {name: "cat"}}]}}, ["0", "2"]),
            ({"bool": {"should": [{"match": {name: "cat"}}, {"term": {"n" + name: 1}}], "filter": [{"match": {name: "fox"}}]}},
             ["0", "1"]),
            ({"constant_score": {"filter": {"match": {name: "cat"}}}}, ["1"]),
            *([] if "*" in name else [
                ({"exists": {"field": name}}, ["0", "1"]), ({"exists": {"field": keyword}}, ["0", "1"]),
                ({"multi_match": {"query": "fox dog", "type": "most_fields", "fields": [name, "t"]}}, ["0", "1", "2"])])]:
        assert found(query) == ids, query
        assert found({"bool": {"filter": [query]}}, sort=["n" + name]) == ids, query
        status, answer = _request(conn, "POST", f"/{index}/_count", {"query": query})
        assert (status, answer.get("count")) == (200, len(ids)), answer

    status, answer = _search(conn, index, {"sort": [{keyword: "desc"}], "_source": [name], "query": {"match": {name: "fox"}}})
    assert status == 200, answer
    assert [hit["sort"] for hit in answer["hits"]["hits"]] == [["fox"], ["cat fox"]]
    aggs = {"k": {"terms": {"field": keyword}}, "n": {"max": {"field": "n" + name}}, "m": {"missing": {"field": keyword}},
            "f": {"filter": {"match": {name: "cat"}}}}
    status, answer = _search(conn, index, {"size": 0, "aggs": aggs, "query": {"match": {name: "fox"}}})
    assert status == 200, answer
    found = answer["aggregations"]
    assert [b["key"] for b in found["k"]["buckets"]] == ["cat fox", "fox"]
    assert (found["n"]["value"], found["m"]["doc_count"], found["f"]["doc_count"]) == (2, 0, 1)
    status, answer = _request(conn, "POST", f"/{index}/_explain/0", {"query": {"match": {name: "fox"}}})
    assert (status, answer["matched"]) == (200, True)


@pytest.mark.parametrize("name", HOSTILE)
def test_field_name_is_not_sql_in_aggregations(conn, fresh_indices, name):
    index = fresh_indices("hostile")
    k, n, d, t = (prefix + name for prefix in "kndt")
    assert _request(conn, "PUT", f"/{index}", {"mappings": {"properties": {
        k: {"type": "keyword"}, n: {"type": "long"}, d: {"type": "date"}, t: {"type": "text"}}}})[0] == 200
    _write(conn, index, [{k: name, n: 1, d: "2026-01-05", t: "a dog"}, {k: "x", n: 2, d: "2026-02-05", t: "a fox"}, {n: 3}])
    metrics = {kind + name: {kind: {"field": n}} for kind in (
        "min", "max", "avg", "sum", "stats", "extended_stats", "percentiles", "value_count", "cardinality")}
    buckets = {  # and how many documents each has
        "terms": ({"field": k, "missing": name + "?", "exclude": ["y" + name], "order": {"max" + name: "asc"}}, [1, 1, 1]),
        "histogram": ({"field": n, "interval": 1}, [1, 1, 1]),
        "date_histogram": ({"field": d, "calendar_interval": "month"}, [1, 1]),
        "range": ({"field": n, "ranges": [{"to": 3, "key": name}, {"from": 3}]}, [2, 1]),
        "date_range": ({"field": d, "ranges": [{"from": "2026-02-01"}]}, [1]),
        "filters": ({"filters": {name: {"match": {t: "dog"}}, "z" + name: {"term": {k: name}}}, "other_bucket_key": "zz" + name},
                    [1, 1, 2])}
    single = {"filter": ({"match": {t: "dog"}}, 1), "missing": ({"field": k}, 1)}
    counts = lambda agg: [b["doc_count"] for _, b in (
        sorted(agg["buckets"].items()) if isinstance(agg["buckets"], dict) else enumerate(agg["buckets"]))]
    inner = metrics | {kind + name: {kind: params} | ({"aggs": metrics} if kind == "terms" else {})
                       for kind, (params, _) in buckets.items()}
    for kind, (params, expected) in buckets.items():
        agg = _aggregate(conn, index, {kind: params, "aggs": inner}, {"match_all": {}})
        assert counts(agg) == expected, (kind, agg)
        for bucket in agg["buckets"].values() if isinstance(agg["buckets"], dict) else agg["buckets"]:
            assert sum(counts(bucket["histogram" + name])) == bucket["doc_count"]
    for kind, (params, expected) in single.items():
        agg = _aggregate(conn, index, {kind: params, "aggs": inner})
        assert (agg["doc_count"], counts(agg["terms" + name])) == (expected, [1]), agg


@pytest.mark.parametrize("text", HOSTILE)
def test_value_is_not_sql(conn, fresh_indices, text):
    index = fresh_indices("hostile")
    fields = {"t": {"type": "text"}, "k": {"type": "keyword"}}
    assert _request(conn, "PUT", f"/{index}", {"mappings": {"properties": fields}})[0] == 200
    _write(conn, index, [{"t": "dog", "k": text}, {"t": "cat", "k": "x"}])
    for query in ({"term": {"k": text}}, {"terms": {"k": [text, "y"]}}, {"prefix": {"k": text}},
                  {"bool": {"must": [{"match": {"t": "dog"}}, {"term": {"k": text}}]}}):
        status, answer = _search(conn, index, {"query": query})
        assert (status, _hits(answer)) == (200, ["0"]), query
    for query in ({"match": {"t": text + " nothing"}}, {"match_phrase": {"t": text + " nothing"}}):
        status, answer = _search(conn, index, {"query": query})
        assert status == 200, answer
        assert set(_hits(answer)) <= {"0"}
    status, answer = _search(conn, index, {"size": 0, "aggs": {"f": {"filters": {"filters": {text: {"term": {"k": text}}}}}}})
    assert (status, answer["aggregations"]["f"]["buckets"]) == (200, {text: {"doc_count": 1}})


@pytest.mark.parametrize("name", ["it's", "a='~", "a--b", "$1", "';--"])
def test_alias_name_is_not_sql(conn, fresh_indices, name):
    index = fresh_indices("a--b+1")
    alias = quote("drv_" + name, safe="")
    assert _request(conn, "PUT", f"/{index}", {"mappings": {"properties": {"t": {"type": "text"}}}})[0] == 200
    assert _request(conn, "PUT", f"/{index}/_alias/{alias}")[0] == 200
    _write(conn, index, [{"t": "dog"}, {"t": "cat"}])
    for target in (index, alias):
        status, answer = _search(conn, target, {"query": {"match": {"t": "dog"}}})
        assert (status, _hits(answer), answer["hits"]["hits"][0]["_index"]) == (200, ["0"], index)
        status, answer = _request(conn, "GET", f"/{target}/_doc/1")
        assert (status, answer["_source"]) == (200, {"t": "cat"})


@pytest.fixture()
def scalars(conn, fresh_indices):
    index = fresh_indices("scalars")
    types = {"t": "text", "k": "keyword", "n": "long", "f": "float", "b": "boolean", "d": "date"}
    assert _request(conn, "PUT", f"/{index}", {"mappings": {"properties": {k: {"type": v} for k, v in types.items()}}})[0] == 200
    _write(conn, index, [{"t": "red fox", "k": "a", "n": 1, "f": 1.5, "b": True, "d": "2020-01-31"},
                         {"t": "red", "k": "b", "n": 100, "f": 2.5, "b": False, "d": "2020-04-01"}])
    return index


@pytest.mark.parametrize("body, reason", [
    ({"size": 9223372036854775807, "from": 1}, "out of range of int"), ({"from": 9223372036854775807}, "out of range of int"),
    ({"size": 2147483647, "from": 2147483647}, "but was [4294967294]"),
    ({"query": {"match_all": {"boost": 1e39}}}, "boost must be a positive float, got Infinity"),
    ({"query": {"match": {"t": {"query": "red", "boost": 1e300}}}}, "boost must be a positive float, got Infinity"),
    ({"query": {"multi_match": {"query": "red", "fields": ["t^1e39"]}}}, "boost must be a positive float, got Infinity"),
    ({"query": {"bool": {"boost": 1e20, "must": [{"match": {"t": {"query": "red", "boost": 1e20}}}]}}},
     "boost must be a positive float, got Infinity"),
    ({"query": {"constant_score": {"filter": {"match_all": {}}, "boost": 1e300}}}, "boost must be a positive float, got Infinity"),
    ({"query": {"match_all": {"boost": 1e31}}}, "a [boost] above 1e30 is not supported yet"),
    ({"query": {"match_all": {"boost": "0x1"}}}, "malformed boost"), ({"query": {"match_all": {"boost": "nan"}}}, "malformed boost"),
    ({"query": {"match_all": {"boost": "inf"}}}, "malformed boost"), ({"min_score": "0x1"}, "Failed to parse float"),
    ({"query": {"term": {"n": "0x10"}}}, 'For input string: "0x10"'), ({"query": {"range": {"n": {"gte": "0x10"}}}}, 'For input string: "0x10"'),
    ({"query": {"term": {"n": "nan"}}}, 'For input string: "nan"'), ({"query": {"range": {"f": {"gte": "inf"}}}}, 'For input string: "inf"'),
    ({"query": {"term": {"n": "1_0"}}}, 'For input string: "1_0"'), ({"query": {"range": {"f": {"gte": "1_0"}}}}, 'For input string: "1_0"'),
    ({"query": {"fuzzy": {"t": {"value": "rad", "fuzziness": 1.5}}}}, "fuzziness needs to be one of 0.0, 1.0 or 2.0 but was 1.5"),
    ({"query": {"fuzzy": {"t": {"value": "rad", "fuzziness": "0x1"}}}}, "fuzziness cannot be [0x1]"),
    ({"aggs": {"a": {"date_histogram": {"field": "n", "calendar_interval": "day"}}}}, "of type [long] is not supported yet"),
    ({"aggs": {"a": {"date_histogram": {"field": "f", "calendar_interval": "day"}}}}, "of type [float] is not supported yet"),
    ({"aggs": {"a": {"date_histogram": {"field": "b", "calendar_interval": "day"}}}},
     "Field [b] of type [boolean] is not supported for aggregation [date_histogram]")])
def test_search_out_of_range(conn, scalars, body, reason):
    status, answer = _search(conn, scalars, body)
    assert (status, reason in answer["error"]["reason"]) == (400, True), answer


@pytest.mark.parametrize("qs", ["size=9223372036854775807&from=1", "from=9223372036854775807&size=9223372036854775807"])
def test_search_url_out_of_range(conn, scalars, qs):
    _refused(_search(conn, scalars, qs="?" + qs), "Failed to parse int parameter")


@pytest.mark.parametrize("body", [
    '{"query":{"term":{"k":truex}}}', '{"query":{"match":{"t":12abc}}}', '{"query":{"match_all":{"boost":1x}}}', '{"min_score":1x}',
    '{"query":{"match":{"t":nulls}}}', '{"query":{"term":{"b":falsey}}}', '{"query":{"term":{"f":1.5.5}}}'])
def test_search_malformed_scalar(conn, scalars, body):
    conn.request("POST", f"/{scalars}/_search", body=body, headers={"Content-Type": "application/json"})
    response = conn.getresponse()
    assert (response.status, "error" in json.loads(response.read())) == (400, True)


def test_search_large_boost(conn, scalars):
    status, answer = _search(conn, scalars, {"query": {"match": {"t": {"query": "red", "boost": 1e30}}}})
    assert (status, _hits(answer)) == (200, ["1", "0"])
    assert all(1e29 < hit["_score"] < 1e30 for hit in answer["hits"]["hits"])


@pytest.mark.parametrize("change", [{"s": 10001}, {"s": 2**62}, {"s": -1}, {"s": 0}, {"n": 2**63 - 1}, {"n": -1}])
def test_scroll_id_out_of_range(conn, scalars, change):
    status, answer = _search(conn, scalars, {"size": 1, "sort": ["_doc"]}, "?scroll=1m")
    assert status == 200, answer
    state = json.loads(base64.urlsafe_b64decode(answer["_scroll_id"] + "=="))
    changed = base64.urlsafe_b64encode(json.dumps(state | change).encode()).decode()
    _refused(_request(conn, "POST", "/_search/scroll", {"scroll_id": changed}), "No search context found", 404,
             "search_context_missing_exception")


def test_constant_scores_order_indices(conn, fresh_indices):
    first, second = fresh_indices("order_a"), fresh_indices("order_b")
    for index, field in ((first, "x"), (second, "y")):
        assert _request(conn, "PUT", f"/{index}", {"mappings": {"properties": {field: {"type": "long"}}}})[0] == 200
        _write(conn, index, [{field: 1}])
    scored = [{"constant_score": {"filter": {"exists": {"field": field}}, "boost": boost}} for field, boost in (("x", 1000000), ("y", 1000001))]
    status, answer = _search(conn, f"{first},{second}", {"query": {"bool": {"should": scored}}})
    assert status == 200, answer
    assert [(hit["_index"], hit["_score"]) for hit in answer["hits"]["hits"]] == [(second, 1000001), (first, 1000000)]


@pytest.mark.parametrize("number", [" 1", "1 ", "1f", "1D", "+1.", "\t1e0 "])
def test_search_number_spellings(conn, scalars, number):
    for body in ({"query": {"match": {"t": {"query": "red", "boost": number}}}}, {"query": {"match_all": {}}, "min_score": number},
                 {"query": {"match": {"t": {"query": "rad", "fuzziness": number}}}}):
        status, answer = _search(conn, scalars, body)
        assert status == 200 and answer["hits"]["total"]["value"] == 2, answer


@pytest.mark.parametrize("number, reason", [
    ("NaN", "boost must be a positive float, got NaN"), ("Infinity", "boost must be a positive float, got Infinity"),
    ("-Infinity", "negative [boost]"), ("-0.0", "negative [boost]"), ("1ff", "malformed boost"), ("f", "malformed boost"),
    ("+-1", "malformed boost"), (" ", "malformed boost"), ("1 f", "malformed boost")])
def test_search_boost_refused(conn, scalars, number, reason):
    for query in ({"match": {"t": {"query": "red", "boost": number}}}, {"match_all": {"boost": number}},
                  {"multi_match": {"query": "red", "fields": ["t^" + number]}}):
        status, answer = _search(conn, scalars, {"query": query})
        assert status == 400 and reason in answer["error"]["reason"], answer


@pytest.fixture()
def mixed(conn, fresh_indices):
    index = fresh_indices("mixed")
    off = {"index": False}
    fields = {"t": {"type": "text"}, "n": {"type": "long"}, "k": {"type": "keyword"}, "u": {"type": "keyword", **off}, "un": {"type": "long", **off}}
    assert _request(conn, "PUT", f"/{index}", {"mappings": {"properties": fields}})[0] == 200
    _write(conn, index, [{"t": "red fox", "n": 1, "k": "a", "u": "x", "un": 1}, {"t": "red", "n": 5, "k": "a", "u": "x", "un": 2},
                         {"t": "fox", "n": 9, "k": "b", "u": "x", "un": 3}, {"t": "fox", "n": 0, "k": "b", "u": "y", "un": 1}])
    return index


N4, KA, UX, UN1, RED = {"range": {"n": {"gte": 4}}}, {"term": {"k": "a"}}, {"term": {"u": "x"}}, {"term": {"un": 1}}, {"match": {"t": "red"}}


def _should(*queries, **options):
    return {"bool": {"should": list(queries), **options}}


def _must(*queries, **options):
    return {"bool": {"must": list(queries), **options}}


@pytest.mark.parametrize("query, hits", [
    (_must(_should(N4, KA), UX), [("1", 2.6931472), ("2", 2), ("0", 1.6931472)]),
    (_must(_should(N4, KA), UN1), [("0", 1.6931472)]),
    (_must(_should(N4, KA), UX, UN1), [("0", 2.6931472)]),
    (_must(N4, KA, UX, UN1), []),
    (_must(_should(N4, KA)), [("1", 1.6931472), ("2", 1), ("0", 0.6931472)]),
    (_must(_should(N4, RED), UX), [("1", 2.75491), ("2", 2), ("0", 1.55654)]),
    (_must(_should(KA, UX), RED), [("1", 2.44806), ("0", 2.24969)]),
    (_should(KA, UX, RED, minimum_should_match=2), [("1", 2.44806), ("0", 2.24969)]),
    (_must(UX, should=[KA, RED]), [("1", 2.44806), ("0", 2.24969), ("2", 1)]),
    (_must(_should(KA, UX), filter=[N4]), [("1", 1.6931472), ("2", 1)]),
    (_must(_should(N4, KA, boost=3), UN1, boost=2), [("0", 6.15888)]),
    (_should(_must(KA, UX, boost=2), _must(N4, UN1)), [("0", 3.3862944), ("1", 3.3862944)]),
    (_must({"bool": {"must_not": [N4]}}, _should(KA, UX)), [("0", 1.6931472)]),
    ({"constant_score": {"filter": _must(_should(KA, UX), RED), "boost": 3}}, [("0", 3), ("1", 3)]),
    (_should(KA, KA, UX), [("0", 2.3862944), ("1", 2.3862944), ("2", 1)]),
    (_must({"multi_match": {"query": "a red", "fields": ["k", "t"]}}, UX), [("1", 1.75491), ("0", 1.55654)]),
    (_should(N4, {"exists": {"field": "k"}}, {"match_all": {"boost": 2}}, UX), [("1", 5), ("2", 5), ("0", 4), ("3", 3)]),
    (_must({"prefix": {"k": "a"}}, _should({"wildcard": {"t": "re*"}}, UN1)), [("0", 3), ("1", 2)])])
def test_scores_beside_a_field_without_index(conn, mixed, query, hits):
    status, answer = _search(conn, mixed, {"query": query})
    assert status == 200, answer
    assert [(hit["_id"], pytest.approx(hit["_score"], abs=1e-5)) for hit in answer["hits"]["hits"]] == hits
    status, page = _search(conn, mixed, {"query": query, "size": 1})
    assert (status, page["hits"]["hits"], page["hits"]["max_score"]) == (
        200, answer["hits"]["hits"][:1], answer["hits"]["max_score"])


def _count(conn, index, query):
    status, answer = _request(conn, "POST", f"/{index}/_count", {"query": query})
    assert status == 200, answer
    return answer["count"]


def test_search_follows_the_mapping(conn, fresh_indices):
    index, other = fresh_indices("follow"), fresh_indices("follow_other")
    mapping = {"mappings": {"dynamic": False, "properties": {"t": {"type": "text"}}}}
    assert _request(conn, "PUT", f"/{index}", mapping)[0] == 200
    _write(conn, index, [{"t": "Red Fox", "n": 1}])
    phrase, exact, number = {"match": {"t": "fox"}}, {"term": {"t": "Red Fox"}}, {"exists": {"field": "n"}}
    second = _connect()
    try:
        for each in (conn, second):
            assert [_count(each, index, query) for query in (phrase, exact, number)] == [1, 0, 0]
        assert _request(conn, "PUT", f"/{index}/_mapping", {"properties": {"n": {"type": "long"}}})[0] == 200
        _write(conn, index, [{"t": "Red Fox", "n": 1}], status=200)
        for each in (second, conn):
            assert [_count(each, index, query) for query in (phrase, exact, number)] == [1, 0, 1]

        assert _request(conn, "DELETE", f"/{index}")[0] == 200
        assert _request(conn, "PUT", f"/{index}", {"mappings": {"properties": {"t": {"type": "keyword"}}}})[0] == 200
        _write(conn, index, [{"t": "Red Fox"}])
        for each in (second, conn):
            assert [_count(each, index, query) for query in (phrase, exact, number)] == [0, 1, 0]

        assert _request(conn, "PUT", f"/{other}", mapping)[0] == 200
        _write(conn, other, [{"t": "Red Fox"}])
        alias = index + "_alias"
        assert _request(conn, "PUT", f"/{index}/_alias/{alias}")[0] == 200
        for each in (second, conn):
            assert [_count(each, alias, query) for query in (phrase, exact)] == [0, 1]
        actions = [{"remove": {"index": index, "alias": alias}}, {"add": {"index": other, "alias": alias}}]
        assert _request(conn, "POST", "/_aliases", {"actions": actions})[0] == 200
        for each in (second, conn):
            assert [_count(each, alias, query) for query in (phrase, exact)] == [1, 0]
            assert _request(each, "POST", f"/{alias}/_explain/0", {"query": phrase})[1]["matched"] is True
    finally:
        second.close()


def test_search_ignores_an_uncommitted_mapping(conn, fresh_indices):
    index = fresh_indices("uncommitted")
    assert _request(conn, "PUT", f"/{index}", {"mappings": {"properties": {"t": {"type": "text"}}}})[0] == 200
    _write(conn, index, [{"t": "fox"}])
    absent = {"bool": {"must_not": [{"exists": {"field": "n"}}]}}
    known = {"size": 0, "aggs": {"a": {"terms": {"field": "n"}}}}

    def knows():
        assert _count(conn, index, absent) == 1
        return _search(conn, index, {"sort": ["n"]})[0] == 200

    assert not knows()
    with psycopg.connect(**conn_kwargs()) as pg:
        for commits in (False, True):
            pg.execute(f'ALTER TABLE es."{index}" ADD COLUMN n BIGINT')
            pg.execute("SELECT * FROM es_mapping(%s)", (index,)).fetchall()
            assert not knows()
            (pg.commit if commits else pg.rollback)()
            assert knows() == commits
    assert _search(conn, index, known)[0] == 200


def test_reads_by_id_follow_the_index(conn, fresh_indices):
    index, other = fresh_indices("reads"), fresh_indices("reads_other")
    alias = index + "_alias"
    vector = {"type": "dense_vector", "dims": 2, "index": False}

    def sources(name):
        found = [_request(conn, "GET", f"/{name}/_doc/{id}") for id in "ab"]
        assert [status for status, _ in found] == [200 if doc["found"] else 404 for _, doc in found]
        plain = [doc.get("_source") for _, doc in found]
        status, answer = _request(conn, "POST", f"/{name}/_mget", {"ids": ["a", "b"]})
        assert status == 200 and [doc.get("_source") for doc in answer["docs"]] == plain
        for id, source in zip("ab", plain):
            assert _request(conn, "GET", f"/{name}/_source/{id}")[0] == (200 if source else 404)
            assert _request(conn, "HEAD", f"/{name}/_doc/{id}")[0] == (200 if source else 404)
        hits = _search(conn, name, {"query": {"ids": {"values": ["a", "b"]}}})[1]["hits"]["hits"]
        assert {hit["_id"]: hit["_source"] for hit in hits} == {id: s for id, s in zip("ab", plain) if s}
        return plain

    def put(name, id, doc):
        assert _request(conn, "PUT", f"/{name}/_doc/{id}?refresh=true", doc)[0] in (200, 201)

    assert _request(conn, "PUT", f"/{index}", {"mappings": {"properties": {"t": {"type": "text"}}}})[0] == 200
    put(index, "a", {"t": "one"})
    assert sources(index) == [{"t": "one"}, None]
    assert _request(conn, "PUT", f"/{index}/_mapping", {"properties": {"v": vector}})[0] == 200
    put(index, "b", {"t": "two", "v": [1.0, 2.0]})
    assert [source["t"] for source in sources(index)] == ["one", "two"]

    assert _request(conn, "DELETE", f"/{index}")[0] == 200
    assert _request(conn, "GET", f"/{index}/_doc/a")[0] == 404
    assert _request(conn, "PUT", f"/{index}", {"mappings": {"properties": {"n": {"type": "long"}}}})[0] == 200
    put(index, "b", {"n": 3})
    assert sources(index) == [None, {"n": 3}]

    assert _request(conn, "PUT", f"/{other}")[0] == 200
    put(other, "a", {"n": 4})
    assert _request(conn, "PUT", f"/{index}/_alias/{alias}")[0] == 200
    assert sources(alias) == [None, {"n": 3}]
    actions = [{"remove": {"index": index, "alias": alias}}, {"add": {"index": other, "alias": alias}}]
    assert _request(conn, "POST", "/_aliases", {"actions": actions})[0] == 200
    assert sources(alias) == [{"n": 4}, None]


def test_read_of_a_malformed_id(conn, fresh_indices):
    index = fresh_indices("malformed_id")
    assert _request(conn, "PUT", f"/{index}")[0] == 200
    for path in ("_doc", "_source"):
        _refused(_request(conn, "GET", f"/{index}/{path}/%FF"), "Invalid unicode")
    assert _request(conn, "HEAD", f"/{index}/_doc/%FF")[0] == 400


def test_read_by_id_through_a_view(conn, fresh_indices):
    index = fresh_indices("read_view")
    assert _request(conn, "PUT", f"/{index}")[0] == 200
    _write(conn, index, [{"n": 1}])
    with psycopg.connect(**conn_kwargs(), autocommit=True) as pg:
        pg.execute(f'CREATE VIEW es."{index}_view" AS SELECT * FROM es."{index}"')
        try:
            assert _request(conn, "GET", f"/{index}_view/_source/0") == (200, {"n": 1})
        finally:
            pg.execute(f'DROP VIEW es."{index}_view"')


def test_reads_any_number_of_ids(conn, fresh_indices):
    index = fresh_indices("many_ids")
    count = 1100
    assert _request(conn, "PUT", f"/{index}")[0] == 200
    _write(conn, index, [{"n": n} for n in range(count)])
    for size in (1, 2, 3, 4, 5, 8, 9, 100, 1024, 1025, count):
        ids = [str(count - 1 - n) for n in range(size)] + ["absent", "0", "0"]
        status, answer = _request(conn, "POST", f"/{index}/_mget", {"ids": ids})
        assert status == 200
        assert [doc["_id"] for doc in answer["docs"]] == ids
        assert [doc.get("_source") for doc in answer["docs"]] == [
            None if id == "absent" else {"n": int(id)} for id in ids
        ]
        status, answer = _search(conn, index, {"size": size, "sort": ["n"]})
        assert status == 200
        assert [hit["_source"]["n"] for hit in answer["hits"]["hits"]] == list(range(size))


def test_search_without_hits(conn, fresh_indices):
    index, other = fresh_indices("no_hits"), fresh_indices("no_hits_other")
    for name, count in ((index, 3), (other, 2)):
        assert _request(conn, "PUT", f"/{name}", {"mappings": {"properties": {"t": {"type": "text"}, "n": {"type": "long"}}}})[0] == 200
        _write(conn, name, [{"t": "fox", "n": n} for n in range(count)])
    for body in ({}, {"from": 1}, {"sort": ["n"]}, {"sort": ["_score"]}, {"explain": True}, {"track_total_hits": 1}):
        body = {"size": 0, "query": {"match": {"t": "fox"}}, "aggs": {"m": {"max": {"field": "n"}}}, **body}
        for names, total in ((index, 3), (f"{index},{other}", 5)):
            status, answer = _search(conn, names, body)
            assert status == 200, answer
            limited = "track_total_hits" in body
            assert answer["hits"] == {
                "total": {"value": 1 if limited else total, "relation": "gte" if limited else "eq"},
                "max_score": None,
                "hits": [],
            }
            assert answer["aggregations"] == {"m": {"value": 2.0}}


MATH_DATES = ["2025-12-31T23:59:59.999Z", "2026-01-01", "2026-01-14T23:30:00Z", "2026-01-15", "2026-01-15T10:20:30.123Z",
              "2026-01-15T23:59:59.999Z", "2026-01-16", "2026-02-28T12:00:00Z", "2026-03-28T23:00:00Z",
              "2026-03-29T21:59:59.999Z", "2026-03-29T22:00:00Z"]
AT = "2026-01-15T10:20:30.123Z||"


@pytest.fixture
def math_dates(client, fresh_indices):
    name = fresh_indices("date_math")
    client.indices.create(index=name, mappings={"properties": {"d": {"type": "date"}, "p": {"type": "date_nanos"}}})
    client.bulk(index=name, refresh=True, operations=[
        line for n, date in enumerate(MATH_DATES) for line in ({"index": {"_id": f"{n:x}"}}, {"d": date, "p": date})])
    return name


@pytest.mark.parametrize("bounds, ids", [
    ({"gte": AT + "/d"}, "3456789a"), ({"gt": AT + "/d"}, "6789a"), ({"lte": AT + "/d"}, "012345"), ({"lt": AT + "/d"}, "012"),
    ({"gte": AT + "/M", "lte": AT + "/M"}, "123456"), ({"gte": AT + "/w", "lt": AT + "/w+1w"}, "23456"),
    ({"gte": AT}, "456789a"), ({"gt": AT + "-1d+1d"}, "56789a"), ({"lte": AT + "/d+1h"}, "0123456"),
    ({"gte": "2026-01-31||+1M/d", "lte": "2026-01-31||+1M/d"}, "7"),
    ({"gte": "2026-03-29||/d", "lte": "2026-03-29||/d", "time_zone": "Europe/Paris"}, "89"),
    ({"gte": "2026-01-15", "lte": "2026-01-15", "time_zone": "+01:00"}, "234"),
    ({"gte": "2026-01-15T00:00:00Z", "time_zone": "+01:00"}, "3456789a"),
    ({"gte": "2026-01-15||/y", "lt": "2026-01-15||/d", "time_zone": "-10:00"}, "23"),
    ({"gte": "15/01/2026||/M", "format": "dd/MM/yyyy", "lt": "20/01/2026"}, "123456")])
def test_es9_date_math(conn, math_dates, bounds, ids):
    for field in "dp":
        assert _found(conn, math_dates, {"range": {field: bounds}}) == ids


@pytest.mark.parametrize("query, ids", [
    ({"term": {"d": "2026-01-15||/d"}}, "345"), ({"terms": {"d": ["2026-01-15||/d", "2026-02-28||/M"]}}, "3457"),
    ({"match": {"d": "2026-01-15||/M"}}, "123456"),
    ({"query_string": {"query": "d:[2026-01-15||/d TO 2026-01-15||/d]"}}, "345"),
    ({"query_string": {"query": "d:>=2026-01-15||\\/M AND d:<2026-01-15||\\/d"}}, "12"),
    ({"query_string": {"query": "d:2026-01-15", "time_zone": "+01:00"}}, "234"),
    ({"query_string": {"query": "2026-01-15", "default_field": "d", "time_zone": "+01:00"}}, "234"),
    ({"query_string": {"query": "2026-01-15", "fields": ["d"], "time_zone": "+01:00"}}, "345"),
    ({"query_string": {"query": 'd:"2026-01-15"', "time_zone": "+01:00"}}, "345"),
    ({"query_string": {"query": "2026-01-15||\\/x"}}, ""),
    ({"simple_query_string": {"query": '"2026-01-15||/d"', "fields": ["d"]}}, "345")])
def test_es9_date_math_clauses(conn, math_dates, query, ids):
    assert _found(conn, math_dates, query) == ids


@pytest.mark.parametrize("field, bounds, reason", [
    ("d", {"gte": "now+"}, "truncated date math [+]"),
    ("d", {"gte": "now/2d"}, "rounding `/` can only be used on single unit types [/2d]"),
    ("d", {"gte": "now+1q"}, "unit [q] not supported for date math [+1q]"),
    ("d", {"gte": "nowish"}, "operator not supported for date math [ish]"),
    ("d", {"gte": "x||+1d"}, "failed to parse date field [x] with format [strict_date_optional_time||epoch_millis]"),
    ("d", {"gte": "||+1d"}, "cannot parse empty datetime"),
    ("d", {"gte": "now+99999999999d"}, "invalid number in date math [+99999999999d]"),
    ("d", {"gte": "now+2000000000y"}, "out of range"),
    ("d", {"gte": "now", "time_zone": "nope"}, "Unknown time-zone ID: nope"),
    ("d", {"gte": "now", "time_zone": "+19:00"}, "Zone offset not in valid range"),
    ("p", {"gte": "1960-01-01||+1d"}, "is before the epoch in 1970")])
def test_es9_date_math_refused(conn, math_dates, field, bounds, reason):
    status, answer = _search(conn, math_dates, {"query": {"range": {field: bounds}}})
    assert status == 400 and reason in answer["error"]["reason"], answer


def test_now_is_one_instant(conn, fresh_indices):
    index = fresh_indices("now")
    assert _request(conn, "PUT", f"/{index}", {"mappings": {"properties": {"d": {"type": "date"}}}})[0] == 200
    now = round(time.time() * 1000)
    _write(conn, index, [{"d": now + days * 86400000} for days in (-40, -20, -1, 1, 2)])
    assert _found(conn, index, {"range": {"d": {"gte": "now-30d", "lt": "now"}}}) == "12"
    query = {"bool": {"must": [{"range": {"d": {"gt": "now"}}}], "must_not": [{"range": {"d": {"lte": "now"}}}]}}
    body = {"query": query, "size": 1, "aggs": {"f": {"filter": query}}}
    status, answer = _search(conn, index, body)
    assert (status, answer["hits"]["total"]["value"], answer["aggregations"]["f"]["doc_count"]) == (200, 2, 2)

    status, page = _search(conn, index, {"query": {"range": {"d": {"gte": "now-30d"}}}, "size": 1}, "?scroll=1m")
    state = json.loads(base64.urlsafe_b64decode(page["_scroll_id"] + "=="))
    assert abs(state["now"] - now) < 60000 and page["hits"]["total"]["value"] == 4
    moved = base64.urlsafe_b64encode(json.dumps(state | {"now": now + 40 * 86400000, "s": 10}).encode()).decode()
    status, answer = _request(conn, "POST", "/_search/scroll", {"scroll_id": moved})
    assert (status, answer["hits"]["hits"]) == (200, [])
    del state["now"]
    older = base64.urlsafe_b64encode(json.dumps(state | {"s": 10}).encode()).decode()
    status, answer = _request(conn, "POST", "/_search/scroll", {"scroll_id": older})
    assert [hit["_id"] for hit in answer["hits"]["hits"]] == ["2", "3", "4"]
    status, page = _search(conn, index, {"size": 1}, "?scroll=1m")
    assert "now" not in json.loads(base64.urlsafe_b64decode(page["_scroll_id"] + "=="))


PHRASES = ["quick fox", "quick brown fox", "fox quick", "fox brown quick", "brown quick quick brown fox", "quick",
           "fox jumps over the lazy quick", "quick brown fox quick fox", "lazy fox brown quick fox", "a quick a brown a fox"]


@pytest.fixture
def phrases(client, fresh_indices):
    name = fresh_indices("phrases")
    client.indices.create(index=name, mappings={"properties": {"t": {"type": "text"}}})
    client.bulk(index=name, refresh=True, operations=[
        line for n, text in enumerate(PHRASES) for line in ({"index": {"_id": str(n)}}, {"t": text})])
    return name


def _scored(conn, index, query, expected):
    status, answer = _search(conn, index, {"query": query, "size": 100})
    assert status == 200, answer
    scores = {hit["_id"]: hit["_score"] for hit in answer["hits"]["hits"]}
    wanted = {id: float(score) for id, score in (hit.split(":") for hit in expected.split())}
    assert scores == pytest.approx(wanted, abs=2e-5), query


def _phrase(text, slop):
    return {"match_phrase": {"t": {"query": text, "slop": slop}}}


@pytest.mark.parametrize("query, scores", [
    (_phrase("quick fox", 0), "0:.23954 7:.17103 8:.17103"),
    (_phrase("quick fox", 1), "0:.23954 7:.21356 8:.17103 1:.14064 4:.10706"),
    (_phrase("fox quick", 3), "2:.23954 7:.17103 8:.15277 3:.14064 0:.12793 1:.08426 4:.06125"),
    (_phrase("quick brown fox", 2), "1:.78700 4:.63693 7:.63693 8:.29019 9:.25673"),
    (_phrase("fox brown quick", 4), "3:.78700 8:.72337 7:.41827 1:.26142 4:.18790"),
    (_phrase("quick fox", 100), "0:.23954 7:.21356 8:.17103 1:.14064 2:.12793 4:.10706 3:.08426 9:.05389 6:.03256"),
    (_phrase("lazy", 2), "8:1.31210 6:1.19789"),
    ({"query_string": {"query": '"quick fox"~2'}},
     "0:.23954 7:.21356 8:.17103 1:.14064 2:.12793 4:.10706"),
    ({"query_string": {"query": '"quick fox" "brown fox"~0', "phrase_slop": 1}},
     "1:.87673 7:.80930 4:.70280 0:.23954 8:.17103"),
    ({"simple_query_string": {"query": '"quick fox"~1', "fields": ["t"]}},
     "0:.23954 7:.21356 8:.17103 1:.14064 4:.10706")])
def test_es9_slop(conn, phrases, query, scores):
    _scored(conn, phrases, query, scores)


def test_slop_refused(conn, phrases):
    for query, reason in ((_phrase("quick fox", -1), "No negative slop allowed"), (_phrase("quick fox", 65536), "limited to 65535"),
                          ({"query_string": {"query": '"quick fox"~-1'}}, "No negative slop allowed")):
        _refused(_search(conn, phrases, {"query": query}), reason)


def _of(clause, text, **options):
    return {clause: {"t": {"query": text, **options}}}


@pytest.mark.parametrize("query, scores", [
    (_of("match_phrase_prefix", "quick br"), "1:.62658 4:.50710 7:.50710"),
    (_of("match_phrase_prefix", "Quick brown f"), "1:.78700 4:.63693 7:.63693"),
    (_of("match_phrase_prefix", "fo"), "7:.18514 8:.18514 0:.18184 2:.18184 1:.16042 3:.16042 4:.12983 6:.11853 9:.11853"),
    (_of("match_phrase_prefix", "brown", max_expansions=1), "4:.66437 1:.57567 3:.57567 7:.46590 8:.46590 9:.42535"),
    (_of("match_phrase_prefix", "the la", boost=2), "6:5.61759"),
    (_of("match_phrase_prefix", "quick zz"), ""), (_of("match_phrase_prefix", "..."), ""), ({"match_phrase_prefix": {"nope": "a"}}, ""),
    ({"bool": {"must": [_of("match_phrase_prefix", "quick br")], "should": [{"match": {"t": "lazy"}}],
               "must_not": [_of("match_phrase_prefix", "fox qu")]}}, "1:.62658 4:.50710"),
    (_of("match_bool_prefix", "quick br"),
     "4:1.05875 7:1.05875 1:1.05090 3:1.05090 8:1.04120 9:1.03761 5:.06659 0:.05770 2:.05770 6:.03761"),
    (_of("match_bool_prefix", "quick la", operator="and"), "8:1.04120 6:1.03761"),
    (_of("match_bool_prefix", "fox lazy qu", minimum_should_match=2),
     "8:2.49724 6:2.31642 7:1.18514 0:1.18184 2:1.18184 1:1.16042 3:1.16042 4:1.12983 9:1.11853"),
    (_of("match_bool_prefix", "quick quick br"),
     "4:1.11749 7:1.11749 1:1.10181 3:1.10181 8:1.08240 9:1.07522 5:.13319 0:.11540 2:.11540 6:.07522"),
    (_of("match_bool_prefix", "qick br", fuzziness=1),
     "4:1.04406 7:1.04406 1:1.03818 3:1.03818 8:1.03090 9:1.02821 5:.04995 0:.04328 2:.04328 6:.02821"),
    (_of("match_bool_prefix", "l"), "6:1 8:1"), ({"match_bool_prefix": {"nope": "a"}}, "")])
def test_es9_match_prefix(conn, phrases, query, scores):
    _scored(conn, phrases, query, scores)


def test_match_prefix_refused(conn, phrases):
    for query, reason in ((_of("match_phrase_prefix", "quick br", slop=1), "[slop] with the beginning of a word"),
                          (_of("match_phrase_prefix", "a", fuzziness=1), "parameter [fuzziness] is not supported"),
                          (_of("match_bool_prefix", "a", slop=1), "parameter [slop] is not supported")):
        _refused(_search(conn, phrases, {"query": query}), reason)
    _refused(_search(conn, phrases, {"query": {"match_phrase_prefix": {"_id": "1"}}}),
             "Can only use phrase prefix queries on text fields", kind="query_shard_exception")


FIELDS = [("quick fox", "brown fox", "a"), ("quick brown fox", "lazy", "b"), ("lazy dog", "quick fox jumps", "a"),
          ("quick quick", "fox", "b"), ("fox", "quick dog", "a"), ("brown lazy fox", "brown", "quick")]


@pytest.fixture
def two_texts(client, fresh_indices):
    name = fresh_indices("two_texts")
    client.indices.create(index=name, mappings={"properties": {
        "t": {"type": "text"}, "b": {"type": "text"}, "k": {"type": "keyword"}, "n": {"type": "integer"}}})
    client.bulk(index=name, refresh=True, operations=[
        line for n, (t, b, k) in enumerate(FIELDS) for line in ({"index": {"_id": str(n)}}, {"t": t, "b": b, "k": k, "n": n})])
    return name


def _multi(text, fields=("t", "b"), **options):
    return {"multi_match": {"query": text, "fields": list(fields), **options}}


@pytest.mark.parametrize("query, scores", [
    (_multi("quick fox", type="phrase"), "2:1.29797 0:1.17186"),
    (_multi("fox quick", type="phrase", slop=2), "0:.56848 2:.56066"),
    (_multi("quick f", type="phrase_prefix"), "2:1.29797 0:1.17186"),
    (_multi("quick br", type="bool_prefix"), "5:2 0:1.71567 1:1.59891 3:.97415 4:.95175 2:.77574"),
    (_multi("quick f", type="bool_prefix", operator="and"), "2:1.77574 0:1.71567 1:1.59891"),
    (_multi("quick f", type="bool_prefix", tie_breaker=.5), "0:2.21567 2:1.77574 1:1.59891 3:1.48708 4:1.47587 5:1"),
    (_multi("quick fox", tie_breaker=.3, boost=2), "0:2.72815 2:2.59595 3:2.44556 4:2.24349 1:1.96136 5:.76353"),
    (_multi("quick fox", type="most_fields", tie_breaker=0), "2:1.29797 0:1.17186 1:.98068 3:.97415 4:.95175 5:.38176"),
    (_multi("quick fox", tie_breaker=1), "0:1.81258 3:1.80292 4:1.51840 2:1.29797 1:.98068 5:.38176"),
    (_multi("quick", ("t^2", "k"), tie_breaker=.4), "3:1.94831 5:1.54045 0:1.43134 1:1.19783"),
    (_multi("quick", ("t", "nope"), type="phrase", tie_breaker=.2), "3:.97415 0:.71567 1:.59891"),
    (_multi("2", ("t", "n"), type="phrase"), "2:1"),
    ({"bool": {"must": [_multi("quick fox", tie_breaker=.3)], "should": [{"term": {"n": 0}}], "filter": [{"range": {"n": {"lt": 2}}}]}},
     "0:2.36407 1:.98068"),
    ({"bool": {"must_not": [_multi("quick fox", tie_breaker=.3)]}}, "")])
def test_es9_multi_match_types(conn, two_texts, query, scores):
    _scored(conn, two_texts, query, scores)


@pytest.mark.parametrize("options, reason", [
    ({"tie_breaker": 2}, "tieBreakerMultiplier must be in [0, 1]"), ({"tie_breaker": "x"}, "tieBreakerMultiplier must be in [0, 1]"),
    ({"type": "phrase", "fuzziness": 1}, "[fuzziness] not allowed for type [phrase]"),
    ({"type": "bool_prefix", "slop": 1}, "[slop] not allowed for type [bool_prefix]"),
    ({"type": "nope"}, "type [nope] is not supported")])
def test_multi_match_options_refused(conn, two_texts, options, reason):
    status, answer = _search(conn, two_texts, {"query": _multi("a", **options)})
    assert status == 400 and reason in answer["error"]["reason"], answer


QUICK, FOX_IN_B, IS_A = {"match": {"t": "quick"}}, {"match": {"b": "fox"}}, {"term": {"k": "a"}}


def _best(*queries, **options):
    return {"dis_max": {"queries": list(queries), **options}}


@pytest.mark.parametrize("query, scores", [
    (_best(QUICK, FOX_IN_B), "3:.97415 0:.71567 1:.59891 2:.52223"),
    (_best(QUICK, FOX_IN_B, tie_breaker=.7), "3:1.55429 0:1.16418 1:.59891 2:.52223"),
    (_best(QUICK, FOX_IN_B, tie_breaker=1), "3:1.80292 0:1.35639 1:.59891 2:.52223"),
    (_best(QUICK, IS_A, boost=2), "3:1.94831 0:1.43134 2:1.38629 4:1.38629 1:1.19783"),
    (_best(QUICK, IS_A, tie_breaker=.25), "3:.97415 0:.88895 2:.69315 4:.69315 1:.59891"),
    (_best(QUICK, {"range": {"n": {"gte": 3}}}, tie_breaker=.25), "3:1.24354 4:1 5:1 0:.71567 1:.59891"),
    (_best(QUICK, {"match_all": {"boost": .3}}, tie_breaker=.5), "3:1.12415 0:.86567 1:.74891 2:.3 4:.3 5:.3"),
    (_best(QUICK, QUICK, tie_breaker=.5), "3:1.46123 0:1.07350 1:.89837"), (_best(QUICK, tie_breaker=.5), "3:.97415 0:.71567 1:.59891"),
    (_best({"match": {"nope": "a"}}), ""), (_best({"match": {"nope": "a"}}, QUICK), "3:.97415 0:.71567 1:.59891"),
    (_best(_best(QUICK, FOX_IN_B, tie_breaker=.5), IS_A, tie_breaker=.5), "3:1.38853 0:1.38260 2:.95426 4:.69315 1:.59891"),
    (_best({"bool": {"must": [QUICK, FOX_IN_B]}}, {"constant_score": {"filter": IS_A, "boost": 3}}, tie_breaker=.1),
     "0:3.13564 2:3 4:3 3:1.80292"),
    ({"bool": {"must": [_best(QUICK, FOX_IN_B, tie_breaker=.5)], "should": [IS_A]}}, "0:1.72918 3:1.38853 2:1.21538 1:.59891"),
    ({"bool": {"should": [_best(QUICK, FOX_IN_B, tie_breaker=.5), IS_A]}}, "0:1.72918 3:1.38853 2:1.21538 4:.69315 1:.59891"),
    ({"bool": {"filter": [_best(QUICK, FOX_IN_B)]}}, "0:0 1:0 2:0 3:0"),
    ({"bool": {"must_not": [_best(QUICK, FOX_IN_B, tie_breaker=.5)]}}, "4:0 5:0")])
def test_es9_dis_max(conn, two_texts, query, scores):
    _scored(conn, two_texts, query, scores)


@pytest.mark.parametrize("body, reason", [
    ({"queries": []}, "requires 'queries' field"), ({}, "requires 'queries' field"),
    ({"queries": [QUICK], "tie_breaker": 2}, "tieBreakerMultiplier must be in [0, 1]"),
    ({"queries": [QUICK], "nope": 1}, "does not support [nope]")])
def test_dis_max_refused(conn, two_texts, body, reason):
    status, answer = _search(conn, two_texts, {"query": {"dis_max": body}})
    assert status == 400 and reason in answer["error"]["reason"], answer


@pytest.fixture
def near_words(client, fresh_indices):
    def field(similarity):
        return {"type": "dense_vector", "dims": 2, "similarity": similarity, "index": True}

    name, other = fresh_indices("near_words"), fresh_indices("near_words_other")
    client.indices.create(index=name, mappings={"properties": {
        "v": field("l2_norm"), "w": field("cosine"), "t": {"type": "text"}, "n": {"type": "integer"}}})
    client.indices.create(index=other, mappings={"properties": {"n": {"type": "integer"}}})
    docs = [([1, 1], [1, 0], "quick fox"), ([2, 2], [1, 1], "quick"), ([3, 3], [0, 1], "fox fox"),
            ([4, 4], [-1, 1], "lazy dog"), ([5, 5], [-1, -1], "quick dog"), ([6, 6], [1, -1], "fox")]
    for n, (v, w, t) in enumerate(docs):
        client.index(index=name, id=str(n), document={"v": v, "w": w, "t": t, "n": n}, refresh=True)
    client.index(index=name, id="6", document={"t": "quick fox", "n": 6}, refresh=True)
    client.index(index=other, id="z", document={"n": 1}, refresh=True)
    client.indices.put_alias(index=name, name=f"{name}_late", filter={"range": {"n": {"gte": 3}}})
    return name


def _near(field="v", vector=(1, 1), **options):
    return {"field": field, "query_vector": list(vector), "k": 2, "num_candidates": 10, **options}


def _near_hits(conn, index, body):
    status, answer = _search(conn, index, body)
    assert status == 200, answer
    return answer, {hit["_id"]: hit["_score"] for hit in answer["hits"]["hits"]}


NEAR_TEXT = {"match": {"t": "quick"}}


@pytest.mark.parametrize("body, total, scores", [
    ({"knn": _near(), "query": NEAR_TEXT}, 4, "0:1.53864 1:1.02692 4:.53864 6:.53864"),
    ({"knn": _near(vector=(6, 6)), "query": NEAR_TEXT}, 5, "5:1 4:.87197 1:.69359 0:.53864 6:.53864"),
    ({"knn": _near(boost=.5), "query": {"match": {"t": {"query": "quick", "boost": 2}}}}, 4,
     "0:1.57728 1:1.55385 4:1.07728 6:1.07728"),
    ({"knn": [_near(), _near("w", (0, 1))]}, 3, "1:1.18689 0:1 2:1"),
    ({"knn": [_near(), _near(vector=(1, 2))]}, 2, "0:1.5 1:.83333"),
    ({"knn": [_near(), _near("w", (0, 1))], "query": NEAR_TEXT}, 5, "1:1.88048 0:1.53864 2:1 4:.53864 6:.53864"),
    ({"knn": _near(), "query": NEAR_TEXT, "from": 1, "size": 2}, 4, "1:1.02692 4:.53864"),
    ({"knn": _near(vector=(6, 6)), "query": NEAR_TEXT, "min_score": .6}, 3, "5:1 4:.87197 1:.69359"),
    ({"knn": _near(similarity=.5), "query": NEAR_TEXT}, 4, "0:1.53864 1:.69359 4:.53864 6:.53864"),
    ({"knn": _near(filter={"range": {"n": {"gte": 3}}}), "query": NEAR_TEXT}, 5, "1:.69359 4:.56894 0:.53864 6:.53864 3:.05263"),
    ({"knn": _near("nope"), "query": NEAR_TEXT}, 4, "1:.69359 0:.53864 4:.53864 6:.53864"),
    ({"knn": _near(vector=(6, 6)), "query": {"match_all": {}}}, 7, "5:2 4:1.33333 0:1 1:1 2:1 3:1 6:1"),
    ({"query": {"knn": _near()}}, 2, "0:1 1:.33333"), ({"query": {"knn": _near(boost=2)}}, 2, "0:2 1:.66667"),
    ({"query": {"knn": {"field": "v", "query_vector": [1, 1]}}, "size": 3}, 3, "0:1 1:.33333 2:.11111"),
    ({"query": {"knn": {"field": "v", "query_vector": [1, 1], "num_candidates": 3}}}, 3, "0:1 1:.33333 2:.11111"),
    ({"query": {"bool": {"must": [{"knn": _near(k=4)}], "should": [NEAR_TEXT]}}}, 4, "0:1.53864 1:1.02692 2:.11111 3:.05263"),
    ({"query": {"bool": {"filter": [{"knn": _near(k=4)}], "must": [NEAR_TEXT]}}}, 2, "1:.69359 0:.53864"),
    ({"query": {"bool": {"must_not": [{"knn": _near(k=4)}]}}}, 3, "4:0 5:0 6:0"),
    ({"query": {"dis_max": {"queries": [{"knn": _near(k=3)}, NEAR_TEXT], "tie_breaker": .5}}}, 5,
     "0:1.26932 1:.86026 4:.53864 6:.53864 2:.11111"),
    ({"query": {"constant_score": {"filter": {"knn": _near(k=3)}}}}, 3, "0:1 1:1 2:1"),
    ({"query": {"knn": _near("nope")}}, 0, "")])
def test_es9_knn_with_queries(conn, near_words, body, total, scores):
    answer, got = _near_hits(conn, near_words, body)
    wanted = {id: float(score) for id, score in (hit.split(":") for hit in scores.split())}
    assert got == pytest.approx(wanted, abs=2e-5)
    assert answer["hits"]["total"]["value"] == total


def test_es9_knn_clause_elsewhere(conn, near_words):
    answer, _ = _near_hits(conn, near_words, {"knn": _near(vector=(6, 6)), "query": NEAR_TEXT, "size": 0, "aggs": {
        "most": {"max": {"field": "n"}}, "near": {"filter": {"knn": _near(k=3)}}}})
    assert (answer["aggregations"]["most"]["value"], answer["aggregations"]["near"]["doc_count"]) == (6, 2)
    assert _request(conn, "POST", f"/{near_words}/_count", {"query": {"knn": _near(k=3)}})[1]["count"] == 3
    assert set(_near_hits(conn, f"{near_words}_late", {"query": {"knn": _near()}})[1]) == {"3", "4"}
    assert set(_near_hits(conn, f"{near_words},{near_words}_other", {"query": {"knn": _near()}})[1]) == {"0", "1"}
    status, answer = _search(conn, near_words, {"query": {"knn": {"field": "v", "query_vector": [1, 1]}}, "size": 0})
    assert status == 400, answer


@pytest.mark.parametrize("query", [
    {"term": {"_index": "NAME"}}, {"terms": {"_index": ["NAME", "x"]}}, {"match": {"_index": "NAME"}},
    {"match_phrase": {"_index": "NAME"}}, {"bool": {"must_not": {"prefix": {"_index": "NAME_"}}}}, {"wildcard": {"_index": "*near_words"}},
    {"query_string": {"query": "_index:NAME"}}, {"bool": {"must_not": {"term": {"_index": "NAME_other"}}}}])
def test_es9_index_name_in_queries(conn, near_words, query):
    query = json.loads(json.dumps(query).replace("NAME", near_words))
    hits = _near_hits(conn, f"{near_words},{near_words}_other", {"query": query})[0]["hits"]["hits"]
    assert {hit["_index"] for hit in hits} == {near_words} and len(hits) == 7
    assert {hit["_score"] for hit in hits} == {0 if "bool" in query else 1}
    assert _near_hits(conn, f"{near_words},{near_words}_other", {"query": {"exists": {"field": "_index"}}})[0]["hits"]["total"]["value"] == 8


@pytest.mark.parametrize("field", ["_seq_no", "_version", "_ignored", "_field_names", "_tier", "_doc_count", "_source"])
def test_metadata_fields_refused(conn, near_words, field):
    for body in ({"query": {"range": {field: {"gte": 0}}}}, {"query": {"term": {field: "1"}}}, {"query": {"exists": {"field": field}}},
                 {"query": {"multi_match": {"query": "1", "fields": [field]}}}, {"sort": [field]},
                 {"aggs": {"a": {"terms": {"field": field}}}}):
        _refused(_search(conn, near_words, body), field)


def test_es9_routing_is_nowhere(conn, near_words):
    for query in ({"term": {"_routing": "1"}}, {"term": {"_primary_term": 1}}, {"range": {"_size": {"gte": 0}}}):
        assert _near_hits(conn, near_words, {"query": query})[1] == {}


def _function(**body):
    return {"function_score": body}


@pytest.fixture
def rescored(client, fresh_indices):
    name = fresh_indices("rescored")
    client.indices.create(index=name, mappings={"properties": {
        "t": {"type": "text"}, "k": {"type": "keyword"}, "n": {"type": "integer"}, "f": {"type": "float"}, "b": {"type": "boolean"},
        "d": {"type": "date"}, "u": {"type": "date_nanos"}, "g": {"type": "geo_point"}}})
    docs = [("quick fox", "a", 1, 1.5, "2026-01-01T00:00:00Z", "10,10"), ("quick brown fox", "b", 4, .5, "2026-01-05T00:00:00Z", "10,11"),
            ("lazy dog", "a", 10, 0, "2026-02-01T00:00:00Z", "20,20"), ("quick quick dog", "b", 100, 3, "2025-12-20T12:00:00Z", "10.1,10")]
    docs = [dict(zip("tknfdug", (*doc[:5], doc[4], doc[5]))) for doc in docs] + [{"t": "brown quick", "k": "c"}]
    client.bulk(index=name, refresh=True, operations=[line for n, doc in enumerate(docs) for line in ({"index": {"_id": str(n)}}, doc)])
    return name


BROWN = {"match": {"t": "brown"}}
ADDED = _function(query=QUICK, field_value_factor={"field": "n", "missing": 1}, boost_mode="sum")
FUNCTIONS = [{"filter": {"term": {"k": "a"}}, "weight": 3},
             {"filter": {"match": {"t": "quick"}}, "weight": 2},
             {"filter": {"range": {"n": {"gte": 4}}}, "field_value_factor": {"field": "n", "missing": 1, "factor": 0.5}, "weight": 4}]


@pytest.mark.parametrize("query, scores", [
    (_function(), "0:1 1:1 2:1 3:1 4:1"),
    (_function(weight=2), "0:2 1:2 2:2 3:2 4:2"),
    (_function(query=QUICK, weight=3, boost=2), "0:1.85239 1:1.56594 3:2.21746 4:1.85239"),
    (_function(query=QUICK, field_value_factor={"field": "n", "missing": 1}), "0:0.308732 1:1.04396 3:36.9577 4:0.308732"),
    (_function(query=QUICK, field_value_factor={"field": "n", "missing": 1, "factor": 2, "modifier": "sqrt"}, boost_mode="sum"), "0:1.72295 1:3.08942 3:14.5117 4:1.72295"),
    (_function(field_value_factor={"field": "n", "missing": 3, "modifier": "LOG"}), "0:0 1:0.60206 2:1 3:2 4:0.477121"),
    (_function(field_value_factor={"field": "n", "missing": 3, "modifier": "log1p"}), "0:0.30103 1:0.69897 2:1.04139 3:2.00432 4:0.60206"),
    (_function(field_value_factor={"field": "n", "missing": 3, "modifier": "log2p"}), "0:0.477121 1:0.778151 2:1.07918 3:2.0086 4:0.69897"),
    (_function(field_value_factor={"field": "n", "missing": 3, "modifier": "ln"}), "0:0 1:1.38629 2:2.30259 3:4.60517 4:1.09861"),
    (_function(field_value_factor={"field": "n", "missing": 3, "modifier": "ln1p"}), "0:0.693147 1:1.60944 2:2.3979 3:4.61512 4:1.38629"),
    (_function(field_value_factor={"field": "n", "missing": 3, "modifier": "ln2p"}), "0:1.09861 1:1.79176 2:2.48491 3:4.62497 4:1.60944"),
    (_function(field_value_factor={"field": "n", "missing": 3, "modifier": "square"}), "0:1 1:16 2:100 3:10000 4:9"),
    (_function(field_value_factor={"field": "n", "missing": 3, "modifier": "reciprocal"}), "0:1 1:0.25 2:0.1 3:0.01 4:0.333333"),
    (_function(field_value_factor={"field": "f", "missing": 0, "modifier": "reciprocal"}), "0:0.666667 1:2 2:3.40282e+38 3:0.333333 4:3.40282e+38"),
    (_function(field_value_factor={"field": "b", "missing": 2}), "0:2 1:2 2:2 3:2 4:2"),
    (_function(field_value_factor={"field": "u", "missing": 0, "factor": 1e-12}), "0:1.76723 1:1.76757 2:1.7699 3:1.76623 4:0"),
    (_function(field_value_factor={"field": "nope", "missing": 2}), "0:2 1:2 2:2 3:2 4:2"),
    (_function(query=QUICK, functions=FUNCTIONS, score_mode="multiply"), "0:1.85239 1:4.17584 3:147.831 4:0.617464"),
    (_function(query=QUICK, functions=FUNCTIONS, score_mode="sum"), "0:1.54366 1:2.6099 3:74.6546 4:0.617464"),
    (_function(query=QUICK, functions=FUNCTIONS, score_mode="avg"), "0:0.308732 1:0.434983 3:12.4424 4:0.308732"),
    (_function(query=QUICK, functions=FUNCTIONS, score_mode="first"), "0:0.926196 1:0.52198 3:0.739154 4:0.617464"),
    (_function(query=QUICK, functions=FUNCTIONS, score_mode="max"), "0:0.926196 1:2.08792 3:73.9154 4:0.617464"),
    (_function(query=QUICK, functions=FUNCTIONS, score_mode="min"), "0:0.617464 1:0.52198 3:0.739154 4:0.617464"),
    (_function(query=QUICK, functions=FUNCTIONS, boost_mode="replace"), "0:6 1:16 3:400 4:2"),
    (_function(query=QUICK, functions=FUNCTIONS, boost_mode="sum"), "0:6.30873 1:16.261 3:400.37 4:2.30873"),
    (_function(query=QUICK, functions=FUNCTIONS, boost_mode="avg"), "0:3.15437 1:8.13049 3:200.185 4:1.15437"),
    (_function(query=QUICK, functions=FUNCTIONS, boost_mode="max"), "0:6 1:16 3:400 4:2"),
    (_function(query=QUICK, functions=FUNCTIONS, boost_mode="min"), "0:0.308732 1:0.26099 3:0.369577 4:0.308732"),
    (_function(query=QUICK, functions=FUNCTIONS, max_boost=5), "0:1.54366 1:1.30495 3:1.84788 4:0.617464"),
    (_function(functions=[{"filter": {"term": {"k": "a"}}, "weight": 3}], score_mode="sum", boost_mode="replace"), "0:3 1:1 2:3 3:1 4:1"),
    (_function(functions=[{"weight": 0}], score_mode="avg"), "0:0 1:0 2:0 3:0 4:0"),
    (_function(functions=[{"field_value_factor": {"field": "n", "missing": 1}, "weight": 3}], score_mode="avg"), "0:3 1:12 2:30 3:300 4:3"),
    (_function(functions=[{"filter": {"exists": {"field": "t"}}, "weight": 0}], score_mode="sum"), "0:1 1:1 2:1 3:1 4:1"),
    (_function(gauss={"n": {"origin": 1, "scale": 5, "offset": 1, "decay": 0.3}}), "0:1 1:0.824782 2:0.0458596 3:0 4:1"),
    (_function(exp={"n": {"origin": 1, "scale": 5, "offset": 1, "decay": 0.3}}), "0:1 1:0.617801 2:0.145678 3:5.64386e-11 4:1"),
    (_function(linear={"n": {"origin": 1, "scale": 5, "offset": 1, "decay": 0.3}}), "0:1 1:0.72 2:0 3:0 4:1"),
    (_function(gauss={"d": {"origin": "2026-01-03", "scale": "2d", "offset": "12h"}}), "0:0.677128 1:0.677128 2:0 3:1.91198e-13 4:1"),
    (_function(linear={"d": {"origin": "2026-01-03||+1d/d", "scale": "10D"}}), "0:0.85 1:0.95 2:0 3:0.275 4:1"),
    (_function(exp={"g": {"origin": "10,10", "scale": "100km"}}), "0:1 1:0.468118 2:2.23774e-05 3:0.925821 4:1"),
    (_function(gauss={"g": {"origin": {"lat": 10, "lon": 10}, "scale": "50km", "offset": "10km"}}), "0:1 1:0.0642324 2:0 3:0.999653 4:1"),
    ({"bool": {"must": [ADDED, BROWN]}}, "1:5.05523 4:2.24826"),
    ({"bool": {"should": [ADDED, BROWN]}}, "0:1.30873 1:5.05523 3:100.37 4:2.24826"),
    ({"bool": {"must": [BROWN], "should": [ADDED]}}, "1:5.05523 4:2.24826"),
    ({"bool": {"must": [ADDED], "should": [{"term": {"k": "b"}}], "boost": 2}}, "0:1.61746 1:6.27292 3:102.49 4:1.61746"),
    ({"dis_max": {"queries": [ADDED, BROWN], "tie_breaker": 0.3}}, "0:1.30873 1:4.49926 3:100.37 4:1.59059"),
    ({"constant_score": {"filter": ADDED}}, "0:1 1:1 3:1 4:1"),
    ({"bool": {"must_not": [ADDED]}}, "2:0"),
    (_function(query=ADDED, functions=[{"filter": ADDED, "weight": 5}], boost=3), "0:9.63098 1:23.9149 3:505.544 4:9.63098")])
def test_es9_function_score(conn, rescored, query, scores):
    status, answer = _search(conn, rescored, {"query": query})
    assert status == 200, answer
    wanted = {id: float(score) for id, score in (hit.split(":") for hit in scores.split())}
    assert {hit["_id"]: hit["_score"] for hit in answer["hits"]["hits"]} == pytest.approx(wanted, rel=1e-5, abs=1e-9)
    assert _request(conn, "POST", f"/{rescored}/_count", {"query": query})[1]["count"] == len(wanted)


@pytest.mark.parametrize("query, reason", [
    (_function(field_value_factor={"field": "n"}), "Missing value for field [n]"),
    (_function(field_value_factor={"field": "n", "missing": 1, "factor": -1}), "must not produce negative scores"),
    (_function(field_value_factor={"field": "nope"}), "No 'missing' value defined"),
    (_function(field_value_factor={"factor": 2}), "required field 'field' missing"),
    (_function(field_value_factor={"field": "n", "zz": 2}), "does not support [zz]"),
    (_function(field_value_factor={"field": "n", "modifier": "zz"}), "zz"),
    (_function(weight=-1), "[weight] cannot be negative"),
    (_function(functions=[{"filter": {"match_all": {}}}]), "missing a function"),
    (_function(functions=[{"random_score": {}, "gauss": {"n": {"origin": 1, "scale": 1}}}]), "now encountering [gauss]"),
    (_function(weight=2, random_score={}), "already found"),
    (_function(functions=[], weight=2), "already found"),
    (_function(zz=1), "[zz] is not supported"),
    (_function(score_mode="zz", weight=1), "zz"),
    (_function(random_score={"zz": 1}), "does not support [zz]"),
    (_function(gauss={"nope": {"origin": 1, "scale": 1}}), "unknown field [nope]"),
    (_function(gauss={"n": {"scale": 1}}), "must be set"),
    (_function(gauss={"n": {"origin": 1, "scale": 0}}), "scale must be > 0.0"),
    (_function(gauss={"n": {"origin": 1, "scale": 1, "decay": 1}}), "decay must be in the range"),
    (_function(gauss={"n": {"origin": 1, "scale": 1, "offset": -1}}), "offset must be > 0.0"),
    (_function(gauss={"n": {"origin": 1, "scale": 1, "zz": 1}}), "[zz] not supported"),
    (_function(gauss={"d": {"origin": "2026-01-03", "scale": "2M"}}), "[2M]"),
    (_function(gauss={"d": {"origin": "2026-01-03", "scale": "1.5d"}}), "[1.5d]"),
    (_function(random_score={"field": "nope", "seed": 1}), "[nope] is not mapped"),
    (_function(script_score={"script": "1"}), "[script_score] is not supported yet"),
    (_function(min_score=1, weight=2), "[min_score] is not supported yet"),
    (_function(gauss={"u": {"origin": "2026-01-03", "scale": "1d"}}), "[date_nanos] is not supported yet"),
    (_function(gauss={"n": {"origin": 1, "scale": 1}, "multi_value_mode": "min"}), "[multi_value_mode] is not supported yet")])
def test_function_score_refused(conn, rescored, query, reason):
    status, answer = _search(conn, rescored, {"query": query})
    assert status == 400 and reason in answer["error"]["reason"] and "SELECT" not in str(answer), answer


def test_random_score(conn, rescored):
    def scores(**random):
        return _near_hits(conn, rescored, {"query": _function(random_score=random)})[1]

    assert all(0 <= score < 1 for score in scores().values()) and scores() != scores()
    assert scores(seed=5) == scores(seed=5) != scores(seed=6)
    assert scores(seed="x", field="n") != scores(seed="x")


def test_function_score_in_a_search(conn, client, rescored, fresh_indices):
    other = fresh_indices("rescored_other")
    client.indices.create(index=other, mappings={"properties": {"t": {"type": "text"}, "n": {"type": "integer"}}})
    client.index(index=other, id="9", document={"t": "quick thing", "n": 7}, refresh=True)
    replaced = _function(query=QUICK, field_value_factor={"field": "n", "missing": 1}, boost_mode="replace")
    assert _near_hits(conn, f"{rescored},{other}", {"query": replaced})[1] == {"0": 1, "1": 4, "3": 100, "4": 1, "9": 7}
    assert set(_near_hits(conn, rescored, {"query": ADDED, "min_score": 4})[1]) == {"1", "3"}
    answer = _near_hits(conn, rescored, {"query": ADDED, "size": 1, "aggs": {"a": {"avg": {"field": "n"}}}})[0]
    assert [hit["_id"] for hit in answer["hits"]["hits"]] == ["3"] and answer["aggregations"]["a"]["value"] == 35
    _refused(_search(conn, rescored, {"query": ADDED, "explain": True}), "[explain]")
    _refused(_request(conn, "POST", f"/{rescored}/_explain/1", {"query": ADDED}), "[explain]")


@pytest.fixture()
def letters(client, fresh_indices):
    """The field `l` has no terms for numbers."""
    name = fresh_indices("letters")
    client.indices.create(index=name, settings={"analysis": {"analyzer": {
        "letters": {"tokenizer": "letter", "filter": ["lowercase"]}}}}, mappings={"properties": {
            "s": {"type": "text"}, "l": {"type": "text", "analyzer": "letters"}}})
    for i, text in enumerate(["quick fox jumps", "quick brown", "jump 42", "jumping 42 fox",
                              "route 42", "fox"]):
        client.index(index=name, id=str(i), document={"s": text, "l": text})
    client.indices.refresh(index=name)
    return name


def _ids(client, index, query):
    hits = client.search(index=index, query=query)["hits"]["hits"]
    return "".join(sorted(hit["_id"] for hit in hits))


@pytest.mark.parametrize("field, text, ids", [
    ("s", "quick jump", "0123"), ("s", "quick jump ", "012"), ("s", "jump!", "2"), ("s", "jum. ", ""),
    ("s", "route 4", "234"), ("l", "jum 4", ""), ("l", "jum", "023"),
])
def test_bool_prefix_takes_a_completed_word_whole(client, letters, field, text, ids):
    assert _ids(client, letters, {"match_bool_prefix": {field: text}}) == ids
    assert _ids(client, letters, {"multi_match": {
        "query": text, "fields": [field], "type": "bool_prefix"}}) == ids


@pytest.mark.parametrize("field, text, ids", [
    ("s", "jum", "023"), ("l", "42 jum", "023"), ("s", "quick jum", "0"),
])
def test_bool_prefix_of_one_word_ignores_minimum_should_match(client, letters, field, text, ids):
    assert _ids(client, letters, {"match_bool_prefix": {
        field: {"query": text, "minimum_should_match": 2}}}) == ids


@pytest.mark.parametrize("fields", [["l", "s"], ["s", "l"]])
@pytest.mark.parametrize("kind, text, options, ids", [
    ("simple_query_string", "42 jump", {"default_operator": "and"}, "2"),
    ("simple_query_string", "42 brown", {}, "1234"),
    ("simple_query_string", '"42"', {}, "234"),
    ("simple_query_string", "4*", {"analyze_wildcard": True}, "234"),
    ("query_string", "42", {}, "234"),
    ("query_string", "+42 +jump", {}, "2"),
    ("query_string", '"42"', {}, "234"),
    ("query_string", "4*", {"analyze_wildcard": True}, "234"),
])
def test_query_string_words_of_some_fields(client, letters, fields, kind, text, options, ids):
    assert _ids(client, letters, {kind: {"query": text, "fields": fields, **options}}) == ids
