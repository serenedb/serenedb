import os
import signal
import subprocess
import sys
import time
from pathlib import Path

from elasticsearch import Elasticsearch, helpers
sys.path.insert(0, str(Path.cwd() / 'scripts/perf'))
import es_ingest as bench

root = Path(__file__).parent
count = 32000
def sends(client, action):
    def items():
        for i in range(count):
            op = {'_op_type': action, '_index': bench.INDEX, '_id': f'v-{i}'}
            if action == 'index':
                op['_source'] = {'size': i}
            yield op
    expected_status = 201 if action == 'index' else 200
    expected_result = 'created' if action == 'index' else 'deleted'
    seen = 0
    for ok, row in helpers.parallel_bulk(client, items(), thread_count=8, chunk_size=500):
        assert ok
        payload = row[action]
        assert payload['_id'] == f'v-{seen}'
        assert payload['status'] == expected_status, payload
        assert payload['result'] == expected_result, payload
        seen += 1
    assert seen == count, seen

for build in sys.argv[1:]:
    path = root / 'profiles' / f'deletes-{build}'
    def load(when):
        with open(f'{path}.{when}', 'w') as log:
            subprocess.run(['top','-b','-n','2','-d','1','-o','%CPU'], stdout=log, check=True)
    load('before')
    server = bench.Server(str(root / f'{build}-bin' / 'serened'))
    try:
        with Elasticsearch(f'http://127.0.0.1:{server.http_port}', basic_auth=('postgres',''),
                           max_retries=0, request_timeout=30) as client:
            sends(client, 'index')
            assert server.count() == count
            pid = server.proc.pid
            proc = subprocess.Popen(['perf','record','-c','500009','-e','cycles:u',
                                    '--call-graph','fp','--no-buildid','-p',str(pid),
                                    '-o',f'{path}.data'])
            try:
                time.sleep(.1)
                load('profile')
                cpu = bench.cpu_ms(pid)
                start = time.perf_counter()
                sends(client,'delete')
                elapsed = time.perf_counter()-start
                cpu = bench.cpu_ms(pid)-cpu
            finally:
                proc.send_signal(signal.SIGINT)
                proc.wait(timeout=10)
            assert server.count() == 0
            print(f'{build}: {count} deleted, {elapsed:.3f}s, {count/elapsed:.0f} deletes/s, {cpu:.0f}ms server CPU, zero rows',flush=True)
    finally:
        server.stop()
    load('after')
