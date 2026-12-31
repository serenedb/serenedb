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


def test_a_mapping_names_a_field_once(conn):
    conn.request(
        "PUT",
        "/drv_es_twice",
        body='{"mappings":{"properties":'
             '{"a":{"type":"text"},"a":{"type":"long"}}}}',
        headers={"Content-Type": "application/json"},
    )
    response = conn.getresponse()
    body = json.loads(response.read())
    assert response.status == 400
    assert body["error"]["type"] == "mapper_parsing_exception"
    assert "duplicate key 'a'" in body["error"]["reason"]
    assert _request(conn, "GET", "/drv_es_twice/_mapping")[0] == 404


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


def test_an_index_name_with_a_quote_is_quoted_in_every_answer(conn):
    name = 'drv_es_a"b'
    path = "/drv_es_a%22b"
    with psycopg.connect(**conn_kwargs(), autocommit=True) as sql:
        sql.execute('CREATE TABLE es."drv_es_a""b" '
                    '("_id" text PRIMARY KEY, "_source" json, x int)')
        try:
            mapping = {"properties": {"x": {"type": "integer"}}}
            assert _request(conn, "GET", f"{path}/_mapping") == (
                200, {name: {"mappings": mapping}})
            status, body = _request(conn, "GET", path)
            assert status == 200
            assert body[name]["mappings"] == mapping
            assert body[name]["settings"]["index"]["provided_name"] == name
            status, body = _request(conn, "GET", "/_cat/indices?format=json")
            assert status == 200
            assert name in [row["index"] for row in body]
        finally:
            sql.execute('DROP TABLE es."drv_es_a""b"')


# --- write path: _bulk / _doc / _refresh / get / count ----------------------


def _bulk(conn, index, payload, refresh=False):
    path = f"/{index}/_bulk" + ("?refresh=true" if refresh else "")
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


def test_bulk_takes_a_number_as_id(conn, index):
    payload = (
        '{"index":{"_id":7}}\n{"title":"seven"}\n'
        '{"create":{"_id": 12345678901234567890123 }}\n{"title":"many"}\n'
        '{"index":{"_id":"8"}}\n{"title":"eight"}\n'
    )
    status, body = _bulk(conn, index, payload)
    assert status == 200, body
    assert [next(iter(item.values()))["_id"] for item in body["items"]] == [
        "7", "12345678901234567890123", "8"]
    status, body = _request(conn, "GET", f"/{index}/_doc/7")
    assert status == 200
    assert body["_source"] == {"title": "seven"}


def test_a_document_is_json_in_its_unmapped_fields_too(conn, index):
    for document in ('{"junk": undefined, "year": 1}',
                     '{"year": 1, "junk": {"a": [1,,2]}}',
                     '{"junk": [tru], "year": 1}',
                     '{"junk": NaN, "year": 1}',
                     '{"junk": [1,], "year": 1}'):
        conn.request("PUT", f"/{index}/_doc/x", body=document,
                     headers={"Content-Type": "application/json"})
        response = conn.getresponse()
        body = json.loads(response.read())
        assert response.status == 400, document
        assert body["error"]["type"] == "mapper_parsing_exception", document
        status, body = _bulk(conn, index, '{"index":{}}\n' + document + "\n")
        assert status == 400, document
    status, body = _request(conn, "GET", f"/{index}/_count")
    assert body["count"] == 0


def test_bulk_errors(conn, index):
    cases = [
        ('{"index":{"_id":[7]}}\n{"f":1}\n', "illegal_argument_exception"),
        ('{"index":{"_id":7x}}\n{"f":1}\n', "illegal_argument_exception"),
        ('{"delete":{"_id":"1"}}\n', "illegal_argument_exception"),
        ('{}\n{"f":1}\n', "illegal_argument_exception"),
        ('{"index":{"_index":"other"}}\n{"f":1}\n',
         "illegal_argument_exception"),
        ('{"index":{"_id":"9"}}\n', "illegal_argument_exception"),
        ('{"index":{"_id":""}}\n{"f":1}\n', "illegal_argument_exception"),
        ('{"index":{}}\n{"year":"not a number"}\n',
         "mapper_parsing_exception"),
        ('{"index":{}}\n[1,2]\n', "mapper_parsing_exception"),
    ]
    for payload, expected_type in cases:
        status, body = _bulk(conn, index, payload)
        assert status == 400, payload
        assert body["error"]["type"] == expected_type, payload
    # a failed bulk inserts nothing
    status, body = _request(conn, "GET", f"/{index}/_count")
    assert body["count"] == 0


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
    assert "line [720001]" in body["error"]["reason"], body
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
        assert "line [240001]" in body["error"]["reason"], body
    status, body = _request(conn, "GET", f"/{index}/_count")
    assert body["count"] == 0


def test_bulk_missing_index(conn):
    status, body = _bulk(conn, "drv_es_missing", '{"index":{}}\n{"f":1}\n')
    assert status == 404
    assert body["error"]["type"] == "index_not_found_exception"


def test_bulk_after_index_recreated(conn):
    name = "drv_es_recreated"
    _request(conn, "DELETE", f"/{name}")
    status, _ = _request(conn, "PUT", f"/{name}", MAPPINGS)
    assert status == 200
    try:
        status, body = _bulk(conn, name, '{"index":{"_id":"a"}}\n{"year":1}\n',
                             refresh=True)
        assert status == 200 and body["errors"] is False
        _request(conn, "DELETE", f"/{name}")
        status, _ = _request(conn, "PUT", f"/{name}", {
            "mappings": {"properties": {"code": {"type": "keyword"}}}})
        assert status == 200
        status, body = _bulk(conn, name, '{"index":{"_id":"b"}}\n{"code":"x"}\n',
                             refresh=True)
        assert status == 200, body
        assert body["items"][0]["index"]["_id"] == "b"
        status, body = _request(conn, "GET", f"/{name}/_count")
        assert body["count"] == 1
        _request(conn, "DELETE", f"/{name}")
        status, body = _bulk(conn, name, '{"index":{}}\n{"code":"y"}\n')
        assert status == 404
        assert body["error"]["type"] == "index_not_found_exception"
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
    conn.request("POST", "/_bulk", body=payload,
                 headers={"Content-Type": "application/x-ndjson"})
    response = conn.getresponse()
    body = json.loads(response.read())
    assert response.status == 200, body
    assert len(body["items"]) == 2

    conn.request("POST", "/_bulk", body='{"index":{}}\n{"f":1}\n')
    response = conn.getresponse()
    body = json.loads(response.read())
    assert response.status == 400
    assert body["error"]["type"] == "illegal_argument_exception"


@pytest.mark.parametrize("line", [
    "", "x", "[]", "{}", '{"index":5}', '{"index":{"_id":"1"}}',
    '{"index":{"_index":5}}', '{"index":{"_index":',
])
def test_a_bulk_request_without_an_index_is_refused(conn, line):
    conn.request("POST", "/_bulk", body=line + '\n{"f":1}\n')
    response = conn.getresponse()
    body = json.loads(response.read())
    assert response.status == 400
    assert body["error"]["reason"] == (
        "an index is required in the request URL or in the action metadata")


def test_invalid_utf8_in_path(conn, index):
    status, body = _request(conn, "GET", f"/{index}/_doc/%FF")
    assert status == 404
    assert body["found"] is False

    status, body = _request(conn, "GET", f"/{index}%FF/_doc/1")
    assert status == 404
    assert body["error"]["type"] == "index_not_found_exception"

    status, _ = _request(conn, "PUT", f"/{index}/_doc/a%C3%A9%FFb", {"title": "x"})
    assert status == 201
    status, body = _request(conn, "GET", f"/{index}/_doc/a%C3%A9%EF%BF%BDb")
    assert status == 200
    assert body["_id"] == "aé\ufffdb"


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
    status, body = _request(conn, "PUT", f"/{index}/_doc/dup", {"year": 2})
    assert status == 409
    assert body["error"]["type"] == "version_conflict_engine_exception"

    conn.request("POST", f"/{index}/_doc", body="")
    response = conn.getresponse()
    body = json.loads(response.read())
    assert response.status == 400
    assert body["error"]["type"] == "illegal_argument_exception"

    status, body = _request(conn, "PUT", "/drv_es_missing/_doc/1", {"a": 1})
    assert status == 404
    assert body["error"]["type"] == "index_not_found_exception"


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


PAGED = {
    "no sort": {},
    "one sort value for many": {"sort": [{"year": "asc"}]},
    "two sort fields": {"sort": [{"year": "desc"}, {"author": "asc"}]},
    "a filter": {"query": {"term": {"author": "a1"}}},
    "a match with a sort": {"query": {"match": {"title": "fox"}}, "sort": [{"year": "asc"}]},
    "a match by score": {"query": {"match": {"title": "fox"}}},
}


@pytest.mark.parametrize("name", PAGED)
def test_pages_hold_every_document_once(conn, index, name):
    docs = {f"d{i * 7919 % 1009:04}": {"title": f"fox {i}", "author": f"a{i % 3}", "year": i % 7}
            for i in range(1000)}
    lines = [json.dumps({"index": {"_id": key}}) + "\n" + json.dumps(doc) + "\n"
             for key, doc in docs.items()]
    for start in range(0, len(lines), 250):
        assert _bulk(conn, index, "".join(lines[start:start + 250]))[0] == 200
    body = PAGED[name]
    expected = [key for key, doc in docs.items() if name != "a filter" or doc["author"] == "a1"]
    seen = []
    while True:
        status, page = _search(conn, index, body | {
            "from": len(seen), "size": 100, "_source": False})
        assert status == 200, page
        assert page["hits"]["total"]["value"] == len(expected)
        if not page["hits"]["hits"]:
            break
        seen += [hit["_id"] for hit in page["hits"]["hits"]]
    assert sorted(seen) == sorted(expected)


def test_pages_of_an_index_with_a_field_named_rowid(conn, index):
    _request(conn, "DELETE", f"/{index}")
    status, body = _request(conn, "PUT", f"/{index}", {"mappings": {"properties": {
        "RowId": {"type": "keyword"}, "year": {"type": "integer"}}}})
    assert status == 200, body
    lines = "".join(json.dumps({"index": {"_id": f"d{i}"}}) + "\n"
                    + json.dumps({"RowId": "same", "year": i % 3}) + "\n" for i in range(500))
    assert _bulk(conn, index, lines)[0] == 200
    seen = []
    for start in range(0, 500, 50):
        status, page = _search(conn, index, {
            "sort": ["year"], "from": start, "size": 50, "_source": False})
        assert status == 200, page
        seen += [hit["_id"] for hit in page["hits"]["hits"]]
    assert len(seen) == 500 and len(set(seen)) == 500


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
    ("published", "now"), ("published", 1.5), ("published", ""),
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
        ({"query": {"bool": {"should": [FOX, VERNE],
                             "minimum_should_match": 0}}},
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
    integer fields, and an empty string is null for numbers and dates."""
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
    assert '"sum_i":{"value":null}' in raw
    assert '"min_t":{"value":null}' in raw


def test_date_metrics_are_epoch_milliseconds(conn, typed):
    payload = '{"index":{"_id":"3"}}\n{"t": 1577836800126}\n'
    status, body = _bulk(conn, typed, payload.encode(), refresh=True)
    assert status == 200 and not body["errors"], body
    status, raw = _raw_search(conn, typed, {"size": 0, "aggs": {
        "avg_t": {"avg": {"field": "t"}},
        "sum_t": {"sum": {"field": "t"}},
        "max_t": {"max": {"field": "t"}},
    }})
    assert status == 200, raw
    aggs = json.loads(raw)["aggregations"]
    assert aggs["avg_t"]["value"] == 1577836800124.5
    assert aggs["sum_t"]["value"] == 1577836800123 + 1577836800126
    assert aggs["max_t"]["value"] == 1577836800126


@pytest.mark.parametrize("body, error", [
    ({"query": {"range": {"t": {"gte": "soon"}}}}, "parsing_exception"),
    ({"query": {"range": {"t": {"gte": "2026-02-30"}}}}, "parsing_exception"),
    ({"query": {"term": {"t": "soon"}}}, "parsing_exception"),
    ({"query": {"term": {"i": "x"}}}, "mapper_parsing_exception"),
    ({"query": {"range": {"b": {"gte": "x"}}}}, "mapper_parsing_exception"),
    ({"aggs": {"a": {"sum": {"field": "k"}}}}, "query_shard_exception"),
    ({"aggs": {"a": {"avg": {"field": "b"}}}}, "query_shard_exception"),
    ({"aggs": {"a": {"date_histogram": {
        "field": "i", "calendar_interval": "day"}}}}, "query_shard_exception"),
    ({"aggs": {"a": {"max": {"field": "absent"}}}}, "query_shard_exception"),
])
def test_a_search_that_does_not_fit_the_field_is_a_bad_request(conn, typed, body, error):
    status, raw = _raw_search(conn, typed, {"size": 0, **body})
    assert status == 400, raw
    answer = json.loads(raw)
    assert (answer["status"], answer["error"]["type"]) == (400, error)
    assert "LINE 1" not in answer["error"]["reason"]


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

    for size in (0, -1):
        status, body = _search(conn, corpus, {"size": 0, "aggs": {
            "t": {"terms": {"field": "author", "size": size}}}})
        assert status == 400
        assert body["error"] == {
            "type": "illegal_argument_exception",
            "reason": f"[size] must be greater than 0. Found [{size}] in [t]"}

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

    for flag in ("rest_total_hits_as_int=true", "rest_total_hits_as_int"):
        status, body = _request(conn, "GET", f"/{corpus}/_search?scroll=10s&size=2&{flag}")
        assert body["hits"]["total"] == 3
        for total in (3, {"value": 3, "relation": "eq"}):
            status, body = _request(
                conn, "POST", "/_search/scroll" + (f"?{flag}" if total == 3 else ""),
                {"scroll_id": body["_scroll_id"]})
            assert status == 200
            assert body["hits"]["total"] == total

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

    missing = {"type": "index_not_found_exception", "reason": "no such index [drv_es_missing]"}
    status, body = _request(conn, "POST", "/drv_es_missing/_mget", {"ids": ["a"]})
    assert status == 200
    assert body["docs"] == [{"_index": "drv_es_missing", "_id": "a", "error": missing}]


def test_mget_entries(conn, index):
    other = f"{index}_other"
    _request(conn, "PUT", f"/{other}", MAPPINGS)
    try:
        for name, key, title in ((index, "1", "first"), (index, "2", "second"), (other, "1", "other")):
            _request(conn, "PUT", f"/{name}/_doc/{key}", {"title": title})

        def mget(path, body):
            status, answer = _request(conn, "POST", path, body)
            assert status == 200, answer
            return [(doc["_index"], doc["_id"], doc.get("_source", {}).get("title"))
                    for doc in answer["docs"]]

        everything = [(index, "1", "first"), (other, "1", "other"), (index, "2", "second"),
                      (index, "9", None)]
        entries = [{"_id": 1}, {"_index": other, "_id": "1"}, {"_id": "2", "routing": "x"}, {"_id": 9}]
        assert mget(f"/{index}/_mget", {"docs": entries}) == everything
        assert mget("/_mget", {"docs": [{"_index": index} | entry for entry in entries]}) == everything
        assert mget(f"/{index}/_mget", {"ids": [1, "2", True, 1.5, "1"]}) == [
            (index, "1", "first"), (index, "2", "second"), (index, "true", None), (index, "1.5", None),
            (index, "1", "first")]

        status, body = _request(conn, "POST", f"/{index}/_mget", {"docs": [
            {"_id": "1", "_source": False}, {"_index": "drv_es_missing", "_id": "1"}, {"_id": "2"}]})
        assert status == 200
        assert body["docs"][0]["found"] is True and "_source" not in body["docs"][0]
        assert body["docs"][1]["error"]["type"] == "index_not_found_exception"
        assert body["docs"][2]["_source"] == {"title": "second"}

        for path, request, kind, reason in (
                (f"/{index}/_mget", {"docs": [{"id": "1"}, {"_id": "2"}]}, "parse_exception",
                 "failed to parse multi get request. unknown field [id]"),
                (f"/{index}/_mget", {"docs": [{"_id": "2"}, {"_index": index}, {"_id": None}]},
                 "action_request_validation_exception",
                 "Validation Failed: 1: id is missing for doc 1;2: id is missing for doc 2;"),
                ("/_mget", {"ids": ["1"]}, "action_request_validation_exception",
                 "Validation Failed: 1: index is missing for doc 0;"),
                (f"/{index}/_mget", {"docs": []}, "action_request_validation_exception",
                 "Validation Failed: 1: no documents to get;"),
                ("/_mget", {}, "action_request_validation_exception",
                 "Validation Failed: 1: no documents to get;"),
                (f"/{index}/_mget", {"ids": [None]}, "illegal_argument_exception",
                 "ids array element should only contain ids"),
                (f"/{index}/_mget", {"docs": ["1"]}, "illegal_argument_exception",
                 "docs array element should include an object")):
            status, body = _request(conn, "POST", path, request)
            assert status == 400, request
            assert (body["error"]["type"], body["error"]["reason"]) == (kind, reason)
    finally:
        _request(conn, "DELETE", f"/{other}")


def test_index_names_match_in_their_case_only(conn, index):
    _request(conn, "PUT", f"/{index}/_doc/1", {"title": "first"})
    upper = index.upper()
    for method, path in (("GET", f"/{upper}/_doc/1"), ("GET", f"/{upper}/_source/1"),
                         ("GET", f"/{upper}/_search"), ("PUT", f"/{upper}/_doc/2")):
        status, body = _request(conn, method, path, {"title": "x"} if method == "PUT" else None)
        assert status == 404, path
        assert body["error"]["reason"] == f"no such index [{upper}]"
    conn.request("HEAD", f"/{upper}/_doc/1")
    response = conn.getresponse()
    response.read()
    assert response.status == 404
    status, body = _request(conn, "POST", f"/{upper}/_mget", {"ids": ["1"]})
    assert body["docs"][0]["error"]["reason"] == f"no such index [{upper}]"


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
        client.request("GET", f"/{index}/_mapping",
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
