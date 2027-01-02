"""An S3 endpoint in the test process, for the S3 client without a real store.

Path-style buckets that exist on first use, single and multipart uploads,
the x-amz-meta-* metadata a single upload sets, ranged reads, ListObjectsV2,
single and batched deletes, and copies of an object within the store.
Requests are not authenticated. It counts requests by kind, accepted
connections and the most part uploads in flight at once, in all and in one upload, a part
counting until its reply starts; `latency` delays every request, `trickle`
sends the bodies of reads at that many bytes a second, `hold_read` holds a read in the
middle of its body, the part numbers in `failing_parts` are refused with a 500, and while
`put_error` is set a single-request upload is refused with 403 and that error code. The next `throttle` requests are refused with 503 SlowDown, only
completions of multipart uploads while `throttle_kind` is COMPLETE_UPLOAD, and `throttled` is set when one is; the next
`drop[kind]` requests of a kind (PUT, COMPLETE_UPLOAD) take effect but get no response: the
connection closes, and their keys are listed in `dropped`. After `silence_after(kind, requests)`
and that many requests of a kind, every request goes unanswered: the connection closes, and the
request is listed in `unanswered`. A pair in `refused`, a kind (PUT, COMPLETE_UPLOAD, ABORT_UPLOAD,
DELETE, DELETE_BATCH) and a part of a key, refuses such requests with 403. `hold(kind, seconds)`
delays the answer to the next request that begins an upload (CREATE_UPLOAD), or the object of the next
that writes one (PUT, COMPLETE_UPLOAD), and sets `held` meanwhile. `stall(kind, key)` holds the next
request of a kind (PUT, PUT_PART, DELETE, POST) whose key contains `key` before it takes effect, sets
`stalled`, and after `release` is set closes the connection without applying it: a test kills the
server while the request is held. POST is any request with a body that is not S3's: that body is
appended to `posts`, and the answer is the object at its path, or 400. `missing` replaces the body
of the answer for an object that does not exist. While `session_tokens` is set, a request whose
X-Amz-Security-Token is not one of them is refused with 400 ExpiredToken, as a store refuses a
request signed with an expired session token. `signers` counts the requests by the access key ID
that signed them, an unsigned one as "".

A CRC32C checksum sent with an upload is checked as S3 checks it: the body of
a PUT or a part up to 1 MiB against its own checksum, and a
multipart upload created with the full-object type against the checksum its
completion sends, which the checksums of its parts combine to. A mismatch is
refused with BadDigest; CHECKSUM counts the checksums that matched.
An upload whose X-Amz-Content-Sha256 is a SHA-256 must match its body, or
it is refused with XAmzContentSHA256Mismatch; UNSIGNED_PAYLOAD counts the
uploads sent with UNSIGNED-PAYLOAD and SIGNED_PAYLOAD those with a body hash.

A request whose Host is storage.googleapis.com, which a client sends when the
fake is its HTTP proxy, is answered as Google Cloud Storage answers it: the
completion of a multipart upload whose parts carry a checksum element is
refused with 400 MalformedCompleteMultipartUploadRequest.

Run as a script, it serves until interrupted and answers on the `__admin`
bucket: GET /__admin/stats returns the counters as JSON, POST /__admin/reset
clears them, PUT /__admin/latency?seconds=S sets the latency, and after
PUT /__admin/log?enabled=1 each GET of an object is logged with its key, range
and start and end times, which GET /__admin/log returns and clears. While
`trace` is a list, each HEAD, listing and single-request upload is appended to
it with its method, its key (a listing's prefix) and start and end times.
With `weak_etags` every object's ETag is a weak one, which no request can be
conditioned on, and without `read_etags` a read gets no ETag. A request to the Google Cloud Storage host is answered with
the object's generation as well.
"""

from __future__ import annotations

import argparse
import base64
import collections
import contextlib
import hashlib
import json
import threading
import time
import urllib.parse
import uuid
import xml.etree.ElementTree as ET
from collections.abc import Callable, Iterator
from datetime import datetime, timezone
from xml.sax.saxutils import escape

from fake_store import FakeStore, Handler, byte_range, http_date, list_page

NS = "http://s3.amazonaws.com/doc/2006-03-01/"
CRC32C_POLY = 0x82F63B78
CHECKSUM_LIMIT = 1 << 20
GCS_HOST = "storage.googleapis.com"


def _crc32c_table() -> list[int]:
    table = []
    for i in range(256):
        crc = i
        for _ in range(8):
            crc = (crc >> 1) ^ CRC32C_POLY if crc & 1 else crc >> 1
        table.append(crc)
    return table


_CRC32C_TABLE = _crc32c_table()


def crc32c(data: bytes) -> int:
    crc = 0xFFFFFFFF
    table = _CRC32C_TABLE
    for byte in data:
        crc = table[(crc ^ byte) & 0xFF] ^ (crc >> 8)
    return crc ^ 0xFFFFFFFF


def _gf2_times(matrix: list[int], vector: int) -> int:
    result = 0
    row = 0
    while vector:
        if vector & 1:
            result ^= matrix[row]
        vector >>= 1
        row += 1
    return result


def _gf2_square(matrix: list[int]) -> list[int]:
    return [_gf2_times(matrix, matrix[row]) for row in range(32)]


def crc32c_combine(first: int, second: int, second_length: int) -> int:
    """The CRC32C of two byte strings joined, from their checksums."""
    if second_length == 0:
        return first
    odd = [CRC32C_POLY] + [1 << row for row in range(31)]
    even = _gf2_square(odd)
    odd = _gf2_square(even)
    while True:
        even = _gf2_square(odd)
        if second_length & 1:
            first = _gf2_times(even, first)
        second_length >>= 1
        if not second_length:
            break
        odd = _gf2_square(even)
        if second_length & 1:
            first = _gf2_times(odd, first)
        second_length >>= 1
        if not second_length:
            break
    return first ^ second


def _decode_crc32c(header: str) -> int | None:
    try:
        raw = base64.b64decode(header, validate=True)
    except ValueError:
        return None
    return int.from_bytes(raw, "big") if len(raw) == 4 else None


class _Upload:
    def __init__(self, full_object_crc32c: bool) -> None:
        self.full_object_crc32c = full_object_crc32c
        self.parts: dict[int, tuple[bytes, int | None]] = {}


class _Object:
    def __init__(self, data: bytes, metadata: dict[str, str] | None = None,
                 weak: bool = False) -> None:
        self.data = data
        self.metadata = metadata or {}
        self.etag = ("W/" if weak else "") + '"' + hashlib.md5(data).hexdigest() + '"'
        self.modified = time.time()


class FakeS3(FakeStore):
    def __init__(self, latency: float = 0.0, port: int = 0, weak_etags: bool = False,
                 read_etags: bool = True) -> None:
        super().__init__(_Handler, port)
        self.latency = latency
        self.weak_etags = weak_etags
        self.read_etags = read_etags
        self.objects: dict[tuple[str, str], _Object] = {}
        self.uploads: dict[str, _Upload] = {}
        self.parts_in_flight = 0
        self.max_parts_in_flight = 0
        self.upload_parts_in_flight: dict[str, int] = {}
        self.max_upload_parts_in_flight = 0
        self.failing_parts: set[int] = set()
        self.throttle = 0
        self.throttle_kind: str | None = None
        self.throttled = threading.Event()
        self.session_tokens: set[str] | None = None
        self.signers: collections.Counter[str] = collections.Counter()
        self.put_error: str | None = None
        self.missing: bytes | None = None
        self.posts: list[bytes] = []
        self.asks_part_checksums = False
        self.stalling: tuple[str, str] | None = None
        self.stalled = threading.Event()
        self.release = threading.Event()
        self.answers_stalled = False
        self.log: list[dict] | None = None
        self.trace: list[dict] | None = None
        self.keep_alive = True
        self.closing: tuple[str, int] | None = None
        self.silencing: tuple[str, int] | None = None
        self.silent = False
        self.unanswered: list[str] = []
        self.refused: set[tuple[str, str]] = set()
        self.holding: tuple[str, float] | None = None
        self.held = threading.Event()

    @property
    def endpoint(self) -> str:
        return f"127.0.0.1:{self.server.server_address[1]}"

    def close_after(self, kind: str, requests: int) -> None:
        with self.lock:
            self.closing = (kind, requests)

    def silence_after(self, kind: str, requests: int) -> None:
        with self.lock:
            self.silencing = (kind, requests)

    def hold(self, kind: str, seconds: float) -> None:
        with self.lock:
            self.holding = (kind, seconds)

    def count(self, kind: str) -> None:
        super().count(kind)
        with self.lock:
            if self.silencing is not None and self.silencing[0] == kind:
                answers = self.silencing[1] - 1
                self.silencing = (kind, answers) if answers else None
                self.silent = not answers
            if self.closing is None or self.closing[0] != kind:
                return
            left = self.closing[1] - 1
            self.closing = (kind, left) if left else None
        if not left:
            self.server.shutdown()
            self.server.server_close()

    def keys(self, bucket: str, prefix: str = "") -> list[str]:
        with self.lock:
            return sorted(key for b, key in self.objects
                          if b == bucket and key.startswith(prefix))

    def replace(self, bucket: str, key: str, data: bytes,
                metadata: dict[str, str] | None = None) -> None:
        with self.lock:
            self.objects[(bucket, key)] = _Object(data, metadata, weak=self.weak_etags)

    def delete(self, bucket: str, key: str) -> None:
        with self.lock:
            del self.objects[(bucket, key)]

    def stall(self, kind: str, key: str, answer: bool = False) -> None:
        self.stalled.clear()
        self.release.clear()
        with self.lock:
            self.stalling = (kind, key)
            self.answers_stalled = answer

    def stats(self) -> dict:
        with self.lock:
            return {"requests": dict(self.requests)}

    def reset(self) -> None:
        with self.lock:
            self.requests.clear()
            self.max_parts_in_flight = self.parts_in_flight
            self.max_upload_parts_in_flight = max(self.upload_parts_in_flight.values(),
                                                  default=0)


class _Handler(Handler):
    fake: FakeS3

    def setup(self) -> None:
        super().setup()
        self.fake.count("CONNECTION")

    def parse_request(self) -> bool:
        if not super().parse_request():
            return False
        signature = self.headers.get("Authorization", "").partition("Credential=")[2]
        with self.fake.lock:
            if not self.fake.silent:
                self.fake.signers[signature.partition("/")[0]] += 1
                return True
            self.fake.unanswered.append(f"{self.command} {self.path}")
        self.close_connection = True
        return False

    def _reply(self, status: int, body: bytes = b"",
               headers: dict[str, str] | None = None,
               content_length: int | None = None, trickle: bool = False,
               held: str | None = None) -> None:
        self.send_response(status)
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        if not self.fake.keep_alive:
            self.send_header("Connection", "close")
            self.close_connection = True
        self.send_header("Content-Length",
                         str(len(body) if content_length is None else content_length))
        self.end_headers()
        self._send_body(body, trickle, held)

    def _xml(self, status: int, body: str) -> None:
        self._reply(status, ('<?xml version="1.0" encoding="UTF-8"?>' + body).encode(),
                    {"Content-Type": "application/xml"})

    def _missing(self, key: str) -> None:
        if self.command == "HEAD":
            self._reply(404)
        elif self.fake.missing:
            self._reply(404, self.fake.missing)
        else:
            self._xml(404, f"<Error><Code>NoSuchKey</Code><Key>{escape(key)}</Key></Error>")

    def _wait(self) -> None:
        if self.fake.latency:
            time.sleep(self.fake.latency)

    def _traced(self, method: str, key: str, began: float) -> None:
        with self.fake.lock:
            if self.fake.trace is not None:
                self.fake.trace.append({"method": method, "key": key, "began": began,
                                        "ended": time.monotonic()})

    def _checksum(self, body: bytes) -> tuple[bool, int | None]:
        header = self.headers.get("x-amz-checksum-crc32c")
        if header is None:
            return True, None
        value = _decode_crc32c(header)
        if value is None:
            return False, None
        if len(body) <= CHECKSUM_LIMIT:
            if crc32c(body) != value:
                return False, value
            self.fake.count("CHECKSUM")
        return True, value

    def _bad_digest(self) -> None:
        self._xml(400, "<Error><Code>BadDigest</Code></Error>")

    def _payload_matches(self, body: bytes) -> bool:
        claimed = self.headers.get("x-amz-content-sha256", "")
        if claimed == "UNSIGNED-PAYLOAD":
            self.fake.count("UNSIGNED_PAYLOAD")
            return True
        if len(claimed) != 64:
            return True
        if body:
            self.fake.count("SIGNED_PAYLOAD")
        return claimed == hashlib.sha256(body).hexdigest()

    def _payload_mismatch(self) -> None:
        self._xml(400, "<Error><Code>XAmzContentSHA256Mismatch</Code></Error>")

    def _expired(self) -> bool:
        tokens = self.fake.session_tokens
        if tokens is None or self.headers.get("x-amz-security-token") in tokens:
            return False
        self.fake.count("EXPIRED")
        self._body()
        self._xml(400, "<Error><Code>ExpiredToken</Code><Message>The provided token has expired."
                       "</Message></Error>")
        return True

    def _throttled(self, kind: str | None = None) -> bool:
        with self.fake.lock:
            if self.fake.throttle == 0 or self.fake.throttle_kind != kind:
                return False
            self.fake.throttle -= 1
            self.fake.requests["THROTTLED"] += 1
        self._body()
        self._xml(503, "<Error><Code>SlowDown</Code><Message>Please reduce your request rate."
                       "</Message></Error>")
        self.fake.throttled.set()
        return True

    @contextlib.contextmanager
    def _hold(self, kind: str) -> Iterator[None]:
        with self.fake.lock:
            seconds = 0.0
            if self.fake.holding is not None and self.fake.holding[0] == kind:
                seconds = self.fake.holding[1]
                self.fake.holding = None
        if seconds:
            self.fake.held.set()
            time.sleep(seconds)
        yield
        self.fake.held.clear()

    def _refused(self, kind: str, key: str) -> bool:
        with self.fake.lock:
            if not any(kind == refused and part in key for refused, part in self.fake.refused):
                return False
        self._xml(403, "<Error><Code>AccessDenied</Code></Error>")
        return True

    def _stalled(self, kind: str, key: str) -> bool:
        with self.fake.lock:
            stalling = self.fake.stalling
            if stalling is None or stalling[0] != kind or stalling[1] not in key:
                return False
            self.fake.stalling = None
            answer = self.fake.answers_stalled
        self.fake.stalled.set()
        self.fake.release.wait(120)
        if answer:
            return False
        self.close_connection = True
        return True

    def _find(self, bucket: str, key: str) -> _Object | None:
        with self.fake.lock:
            return self.fake.objects.get((bucket, key))

    def _admin(self, bucket: str, key: str, query: dict[str, list[str]]) -> bool:
        if bucket != "__admin":
            return False
        self._body()
        if self.command == "GET" and key == "stats":
            self._reply(200, json.dumps(self.fake.stats()).encode(),
                        {"Content-Type": "application/json"})
        elif self.command == "POST" and key == "reset":
            self.fake.reset()
            self._reply(204)
        elif self.command == "PUT" and key == "latency":
            self.fake.latency = float(query.get("seconds", ["0"])[0])
            self._reply(204)
        elif self.command == "PUT" and key == "log":
            with self.fake.lock:
                self.fake.log = [] if query.get("enabled", ["1"])[0] == "1" else None
            self._reply(204)
        elif self.command == "GET" and key == "log":
            with self.fake.lock:
                entries = self.fake.log or []
                if self.fake.log is not None:
                    self.fake.log = []
            self._reply(200, json.dumps(entries).encode(),
                        {"Content-Type": "application/json"})
        else:
            self._reply(404)
        return True

    def do_HEAD(self) -> None:
        bucket, key, _ = self._target()
        if self._expired() or self._throttled():
            return
        self.fake.count("HEAD")
        began = time.monotonic()
        self._wait()
        obj = self._find(bucket, key)
        self._traced("HEAD", key, began)
        if obj is None:
            self._missing(key)
            return
        self._reply(200, headers=self._object_headers(obj),
                    content_length=len(obj.data))

    def _object_headers(self, obj: _Object) -> dict[str, str]:
        headers = {"ETag": obj.etag, "Accept-Ranges": "bytes",
                   "Last-Modified": http_date(obj.modified), **obj.metadata}
        if self.headers.get("Host", "").split(":")[0] == GCS_HOST:
            headers["x-goog-generation"] = str(int(obj.modified * 1e6))
        return headers

    def do_GET(self) -> None:
        bucket, key, query = self._target()
        if self._admin(bucket, key, query) or self._expired() or self._throttled():
            return
        if not key and "list-type" in query:
            self.fake.count("LIST")
            began = time.monotonic()
            self._wait()
            self._list(bucket, query)
            self._traced("LIST", query.get("prefix", [""])[0], began)
            return
        self.fake.count("GET")
        began = time.monotonic()
        self._wait()
        obj = self._find(bucket, key)
        if obj is None:
            self._missing(key)
            return
        if self.fake.log is not None:
            with self.fake.lock:
                if self.fake.log is not None:
                    self.fake.log.append({"key": key, "range": self.headers.get("Range"),
                                          "began": began, "ended": time.monotonic()})
        if_match = self.headers.get("If-Match")
        if if_match and if_match != obj.etag:
            self._xml(412, "<Error><Code>PreconditionFailed</Code></Error>")
            return
        headers = self._object_headers(obj)
        if not self.fake.read_etags:
            del headers["ETag"]
        ranged = self.headers.get("Range")
        if not ranged:
            self._reply(200, obj.data, headers, trickle=True, held=key)
            return
        part = byte_range(ranged, obj.data)
        if part is None:
            self._xml(416, "<Error><Code>InvalidRange</Code></Error>")
            return
        headers["Content-Range"] = part[1]
        self._reply(206, part[0], headers, trickle=True, held=key)

    def _list(self, bucket: str, query: dict[str, list[str]]) -> None:
        prefix = query.get("prefix", [""])[0]
        delimiter = query.get("delimiter", [""])[0]
        start_after = query.get("continuation-token", [""])[0]
        max_keys = int(query.get("max-keys", ["1000"])[0])
        entries, truncated = list_page(self.fake.keys(bucket, prefix), prefix, delimiter,
                                       start_after, max_keys)
        body =[f'<ListBucketResult xmlns="{NS}"><Name>{escape(bucket)}</Name>'
                f"<Prefix>{escape(prefix)}</Prefix><KeyCount>{len(entries)}</KeyCount>"
                f"<MaxKeys>{max_keys}</MaxKeys><IsTruncated>{str(truncated).lower()}</IsTruncated>"]
        if delimiter:
            body.append(f"<Delimiter>{escape(delimiter)}</Delimiter>")
        if truncated:
            body.append(f"<NextContinuationToken>{escape(entries[-1][0])}</NextContinuationToken>")
        for name, is_prefix in entries:
            if is_prefix:
                body.append(f"<CommonPrefixes><Prefix>{escape(name)}</Prefix></CommonPrefixes>")
                continue
            obj = self._find(bucket, name)
            if obj is None:
                continue
            modified = datetime.fromtimestamp(obj.modified, timezone.utc)
            body.append(f"<Contents><Key>{escape(name)}</Key>"
                        f"<LastModified>{modified.strftime('%Y-%m-%dT%H:%M:%S.000Z')}</LastModified>"
                        f"<ETag>{escape(obj.etag)}</ETag><Size>{len(obj.data)}</Size>"
                        "<StorageClass>STANDARD</StorageClass></Contents>")
        body.append("</ListBucketResult>")
        self._xml(200, "".join(body))

    def do_PUT(self) -> None:
        bucket, key, query = self._target()
        if self._admin(bucket, key, query) or self._expired() or self._throttled():
            return
        if "partNumber" in query and "uploadId" in query:
            if self._stalled("PUT_PART", key):
                return
            self._put_part(int(query["partNumber"][0]), query["uploadId"][0])
            return
        if self._stalled("PUT", key):
            return
        if "x-amz-copy-source" in self.headers:
            self._copy(bucket, key)
            return
        body = self._body()
        self.fake.count("PUT")
        began = time.monotonic()
        self._wait()
        with self.fake.lock:
            error = self.fake.put_error
        if error:
            self._xml(403, f"<Error><Code>{escape(error)}</Code>"
                           "<Message>The upload failed.</Message></Error>")
            return
        if self._refused("PUT", key):
            return
        matches, _ = self._checksum(body)
        if not matches:
            self._bad_digest()
            return
        if not self._payload_matches(body):
            self._payload_mismatch()
            return
        obj = _Object(body, {header.lower(): value for header, value in self.headers.items()
                             if header.lower().startswith("x-amz-meta-")},
                      self.fake.weak_etags)
        with self._hold("PUT"):
            stored = self._store(bucket, key, obj)
        if not stored:
            self._xml(412, "<Error><Code>PreconditionFailed</Code></Error>")
            return
        if self._dropped("PUT", key):
            return
        self._traced("PUT", key, began)
        self._reply(200, headers={"ETag": obj.etag})

    def _copy(self, bucket: str, key: str) -> None:
        self._body()
        self.fake.count("COPY")
        self._wait()
        source_bucket, _, source_key = urllib.parse.unquote(
            self.headers["x-amz-copy-source"]).lstrip("/").partition("/")
        source = self._find(source_bucket, source_key)
        if source is None:
            self._missing(source_key)
            return
        obj = _Object(source.data, dict(source.metadata), self.fake.weak_etags)
        if not self._store(bucket, key, obj):
            self._xml(412, "<Error><Code>PreconditionFailed</Code></Error>")
            return
        modified = datetime.fromtimestamp(obj.modified, timezone.utc)
        self._xml(200, f'<CopyObjectResult xmlns="{NS}"><ETag>{escape(obj.etag)}</ETag>'
                       f"<LastModified>{modified.strftime('%Y-%m-%dT%H:%M:%S.000Z')}"
                       "</LastModified></CopyObjectResult>")

    def _put_part(self, number: int, upload_id: str) -> None:
        with self.fake.lock:
            self.fake.requests["PUT_PART"] += 1
            self.fake.parts_in_flight += 1
            self.fake.max_parts_in_flight = max(self.fake.max_parts_in_flight,
                                                self.fake.parts_in_flight)
            in_upload = self.fake.upload_parts_in_flight.get(upload_id, 0) + 1
            self.fake.upload_parts_in_flight[upload_id] = in_upload
            self.fake.max_upload_parts_in_flight = max(self.fake.max_upload_parts_in_flight,
                                                       in_upload)
        try:
            reply = self._take_part(number, upload_id)
        finally:
            with self.fake.lock:
                self.fake.parts_in_flight -= 1
                self.fake.upload_parts_in_flight[upload_id] -= 1
        reply()

    def _take_part(self, number: int, upload_id: str) -> Callable[[], None]:
        body = self._body()
        self._wait()
        if number in self.fake.failing_parts:
            return lambda: self._xml(500, "<Error><Code>InternalError</Code></Error>")
        matches, checksum = self._checksum(body)
        if not matches:
            return self._bad_digest
        if not self._payload_matches(body):
            return self._payload_mismatch
        with self.fake.lock:
            upload = self.fake.uploads.get(upload_id)
            if upload is not None:
                upload.parts[number] = (body, checksum)
        if upload is None:
            return lambda: self._xml(404, "<Error><Code>NoSuchUpload</Code></Error>")
        if upload.full_object_crc32c and checksum is None:
            return lambda: self._xml(400, "<Error><Code>InvalidRequest</Code></Error>")
        etag = '"' + hashlib.md5(body).hexdigest() + '"'
        return lambda: self._reply(200, headers={"ETag": etag})

    def do_POST(self) -> None:
        bucket, key, query = self._target()
        if (self._admin(bucket, key, query) or self._expired() or self._throttled() or
                ("uploadId" in query and self._throttled("COMPLETE_UPLOAD"))):
            return
        body = self._body()
        if "uploads" in query:
            self.fake.count("CREATE_UPLOAD")
            self._wait()
            upload_id = uuid.uuid4().hex
            full_object = (self.headers.get("x-amz-checksum-algorithm", "").upper() == "CRC32C" and
                           self.headers.get("x-amz-checksum-type", "").upper() == "FULL_OBJECT")
            with self.fake.lock:
                self.fake.uploads[upload_id] = _Upload(full_object)
            with self._hold("CREATE_UPLOAD"):
                pass
            self._xml(200, f'<InitiateMultipartUploadResult xmlns="{NS}"><Bucket>{escape(bucket)}</Bucket>'
                           f"<Key>{escape(key)}</Key><UploadId>{upload_id}</UploadId>"
                           "</InitiateMultipartUploadResult>")
            return
        if "uploadId" in query:
            self.fake.count("COMPLETE_UPLOAD")
            self._wait()
            if self._refused("COMPLETE_UPLOAD", key):
                return
            self._complete(bucket, key, query["uploadId"][0], body)
            return
        if "delete" in query:
            self.fake.count("DELETE_BATCH")
            self._wait()
            if self._refused("DELETE_BATCH", key):
                return
            root = ET.fromstring(body)
            names = [element.text or "" for element in root.iter() if element.tag.endswith("Key")]
            with self.fake.lock:
                for name in names:
                    self.fake.objects.pop((bucket, name), None)
            deleted = "".join(f"<Deleted><Key>{escape(name)}</Key></Deleted>" for name in names)
            self._xml(200, f'<DeleteResult xmlns="{NS}">{deleted}</DeleteResult>')
            return
        with self.fake.lock:
            self.fake.posts.append(body)
        if self._stalled("POST", key):
            return
        answer = self._find(bucket, key)
        if answer is None:
            self._xml(400, "<Error><Code>InvalidRequest</Code></Error>")
            return
        self._reply(200, answer.data, answer.metadata)

    def _complete(self, bucket: str, key: str, upload_id: str, body: bytes) -> None:
        root = ET.fromstring(body)
        if (self.headers.get("Host", "").split(":")[0] == GCS_HOST and
                any("Checksum" in element.tag for element in root.iter())):
            self._xml(400, "<Error><Code>MalformedCompleteMultipartUploadRequest</Code><Message>"
                           "The complete multipart upload request XML you provided was not well-formed "
                           "or did not validate against our published schema.</Message></Error>")
            return
        numbers = [int(element.text or "0") for element in root.iter() if element.tag.endswith("PartNumber")]
        checksums = [_decode_crc32c(element.text or "") for element in root.iter()
                     if element.tag.endswith("ChecksumCRC32C")]
        with self.fake.lock:
            upload = self.fake.uploads.get(upload_id)
            refused = upload is None or any(number not in upload.parts for number in numbers) or (
                self.fake.asks_part_checksums and upload.full_object_crc32c and
                checksums != [upload.parts[number][1] for number in numbers])
            if not refused:
                del self.fake.uploads[upload_id]
        if refused:
            self._xml(400, "<Error><Code>InvalidPart</Code></Error>")
            return
        parts = [upload.parts[number] for number in numbers]
        data = b"".join(part for part, _ in parts)
        if upload.full_object_crc32c:
            expected = _decode_crc32c(self.headers.get("x-amz-checksum-crc32c", ""))
            combined = 0
            for part, part_checksum in parts:
                combined = crc32c_combine(combined, part_checksum, len(part))
            if expected is None or combined != expected or (
                    len(data) <= CHECKSUM_LIMIT and crc32c(data) != expected):
                self._bad_digest()
                return
            self.fake.count("CHECKSUM")
        obj = _Object(data, weak=self.fake.weak_etags)
        with self._hold("COMPLETE_UPLOAD"):
            stored = self._store(bucket, key, obj)
        if not stored:
            self._xml(412, "<Error><Code>PreconditionFailed</Code></Error>")
            return
        if self._dropped("COMPLETE_UPLOAD", key):
            return
        self._xml(200, f'<CompleteMultipartUploadResult xmlns="{NS}"><Bucket>{escape(bucket)}</Bucket>'
                       f"<Key>{escape(key)}</Key><ETag>{escape(obj.etag)}</ETag>"
                       "</CompleteMultipartUploadResult>")

    def _store(self, bucket: str, key: str, obj: _Object) -> bool:
        with self.fake.lock:
            if self.headers.get("If-None-Match") == "*" and (bucket, key) in self.fake.objects:
                return False
            self.fake.objects[(bucket, key)] = obj
        return True

    def do_DELETE(self) -> None:
        bucket, key, query = self._target()
        if self._expired() or self._throttled():
            return
        if "uploadId" in query:
            self.fake.count("ABORT_UPLOAD")
            self._wait()
            if self._refused("ABORT_UPLOAD", key):
                return
            with self.fake.lock:
                self.fake.uploads.pop(query["uploadId"][0], None)
            self._reply(204)
            return
        if self._stalled("DELETE", key):
            return
        self.fake.count("DELETE")
        self._wait()
        if self._refused("DELETE", key):
            return
        with self.fake.lock:
            self.fake.objects.pop((bucket, key), None)
        self._reply(204)


def main() -> None:
    parser = argparse.ArgumentParser(description="Serve a fake S3 endpoint until interrupted")
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument("--latency", type=float, default=0.0,
                        help="seconds added to every request")
    args = parser.parse_args()
    with FakeS3(args.latency, args.port) as fake:
        print(fake.endpoint, flush=True)
        try:
            threading.Event().wait()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
