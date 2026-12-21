# The _azure tests supply Azurite but no proxy on ports 3128 or 3129.
# Only the test proxy can reach the private CSV through the .invalid hostnames.
# The rows alias gives both schemes the same column label for the 60,175-row check.
system async ok
cd '$__TEST_DIR__' && python3 - <<'PY'
from base64 import b64encode
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from os import environ
from pathlib import Path
from time import monotonic
from urllib.parse import urlsplit
endpoint = urlsplit(environ['AZURITE_CONNECTION_STRING'].split('BlobEndpoint=')[1].split(';')[0])
auth = {'azurite.invalid': None, 'auth.azurite.invalid': 'Basic ' + b64encode(b'john:doe').decode()}
class Proxy(BaseHTTPRequestHandler):
    def do_GET(self):
        target = urlsplit(self.path)
        if target.netloc not in auth or self.headers.get('Proxy-Authorization') != auth[target.netloc]:
            self.send_error(407)
            return
        headers = {k: v for k, v in self.headers.items() if k.lower() not in ('host', 'proxy-authorization')}
        connection = HTTPConnection(endpoint.netloc, timeout=10)
        try:
            connection.request(self.command, target._replace(scheme='', netloc='').geturl(), headers=headers)
            response = connection.getresponse()
            self.send_response_only(response.status)
            for name, value in response.getheaders():
                if name.lower() not in ('connection', 'transfer-encoding'):
                    self.send_header(name, value)
            self.end_headers()
            self.wfile.write(response.read())
        finally:
            connection.close()
    do_HEAD = do_GET
with ThreadingHTTPServer(('127.0.0.1', 0), Proxy) as proxy:
    url = Path('proxy.url')
    url.write_text(f'http://127.0.0.1:{proxy.server_port}')
    proxy.timeout = 0.1
    deadline = monotonic() + 30 * float(environ['SDB_SLOWDOWN'])
    while url.exists() and monotonic() < deadline:
        proxy.handle_request()
PY

system ok retry 40 backoff 250ms
test -s '$__TEST_DIR__/proxy.url'

statement ok
SET VARIABLE proxy_url = (SELECT content FROM read_text('${__TEST_DIR__}/proxy.url'));
