import gzip
import http.server
import io
import re
import threading
from contextlib import contextmanager

import pytest

from test_shell_copy import _run_shell, pytestmark


@contextmanager
def signed_url(target, query):
    name = target.name
    ranges = []

    class SignedFile(http.server.SimpleHTTPRequestHandler):
        def send_head(self):
            if self.path != f"/{name}?{query}":
                self.send_error(403)
                return None
            byte_range = self.headers.get("Range")
            if byte_range and self.command == "GET":
                match = re.fullmatch(r"bytes=(\d+)-(\d*)", byte_range)
                data = target.read_bytes()
                if not match or int(match[1]) >= len(data):
                    self.send_error(416)
                    return None
                first = int(match[1])
                last = min(int(match[2]) if match[2] else len(data) - 1, len(data) - 1)
                ranges.append((first, last))
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {first}-{last}/{len(data)}")
                self.send_header("Content-Length", str(last - first + 1))
                self.end_headers()
                return io.BytesIO(data[first:last + 1])
            return super().send_head()

    def handler(*args):
        return SignedFile(*args, directory=target.parent)

    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}/{name}?{query}", ranges
        finally:
            server.shutdown()
            thread.join()


@pytest.mark.parametrize(("name", "query", "fmt"), [
    ("rows.PARQUET", "sig=a.csv", "parquet"),
    ("rows.CsV.GZ", "sig=a.parquet", "csv"),
])
def test_copy_signed_url(tmp_path, name, query, fmt):
    target = tmp_path / name
    if fmt == "csv":
        target.write_bytes(gzip.compress(b"42\n"))
    else:
        result = _run_shell(f"COPY (SELECT 42 AS id) TO '{target}' (FORMAT parquet);")
        assert result.returncode == 0, result.stderr

    with signed_url(target, query) as (url, ranges):
        result = _run_shell(
            f"CREATE TEMP TABLE imported(id INT);\n"
            f"COPY imported FROM '{url}' (FORMAT {fmt});\n"
            f"COPY imported FROM '{url}';\n"
            f"SET VARIABLE source = '{url}';\n"
            "COPY imported FROM (getvariable('source'));\n"
            f"INSERT INTO imported SELECT * FROM '{url}';\n"
            "SELECT sum(id) FROM imported;\n",
            extra_args=["-A", "-t", "--bail"],
        )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip().splitlines()[-1] == "168"
    if fmt == "parquet":
        assert ranges


@pytest.mark.parametrize("scan, order", [
    ("read_json({files}, columns={id:'INT', label:'VARCHAR'})", "id"),
    ("read_json_objects({files})", "filename"),
])
def test_fixed_json_lookup(tmp_path, scan, order):
    a, b = tmp_path / "a.json", tmp_path / "b.json"
    for path in (a, b):
        path.write_text('{"id":1,"label":"one"}\n' * 20000)
    with signed_url(a, "sig=x") as (one, _), signed_url(b, "sig=y") as (two, _):
        source = scan.replace("{files}", f"['{one}', '{two}']")
        result = _run_shell(
            f"EXPLAIN SELECT * FROM {source} ORDER BY {order} DESC LIMIT 3;",
            extra_args=["-A", "-t", "--bail"],
        )
    assert result.returncode == 0, result.stderr
    assert "LOOKUP_JOIN" in result.stdout and "TOP_N" in result.stdout, result.stdout


def test_geojson_signed_url(tmp_path):
    target = tmp_path / "rows.GeoJSONL.GZ"
    target.write_bytes(gzip.compress(b'{"type":"Feature","properties":{"label":"hello"},"geometry":null}\n'))
    with signed_url(target, "sig=batch.csv") as (url, _):
        result = _run_shell(f"SELECT label FROM read_json('{url}');", extra_args=["-A", "-t", "--bail"])
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "hello"
