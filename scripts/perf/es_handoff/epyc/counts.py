import csv
import json
import os
from pathlib import Path
import shutil
import subprocess

import es_ingest


root=Path(__file__).parent
out=root/'results'
def inspect(tag,name):
    log=out/f'{tag}-{name}.server'
    if not log.exists():
        server=es_ingest.Server(str(root/f'{tag}-count-bin/serened'))
        try:
            if name in ('32m','96m'):
                data=root/'harness/larger'
                subprocess.run([str(root/'harness/wire'),str(server.http_port),str(data/name),
                                '/bench/_bulk','16','8','1','0'],timeout=95,check=True,stdout=subprocess.DEVNULL)
                assert server.count()==int((data/f'{name}.stats').read_text().split()[0])
            else:
                for n in (31,32,33,500,2048,2049,5003):
                    for kind in ('index','delete','groupgen','mixed','replace'):
                        actions=[]
                        for k in range(n):
                            op=(('delete','index','create')[k%3] if kind=='mixed' else
                                'delete' if kind=='groupgen' and k==0 else
                                'index' if kind in ('groupgen','replace') else kind)
                            key=f'virtual-group-{n}-{kind}-{k}'
                            meta={} if kind=='groupgen' and k else {'_id':key}
                            actions.append({op:meta})
                            if op!='delete':actions.append({'size':k})
                        payload=''.join(json.dumps(a,separators=(',',':'))+'\n' for a in actions).encode()
                        for i in range(2 if kind=='replace' else 1):
                            result=subprocess.check_output(['curl','-fsS','-u','postgres:',
                                '-H','Content-Type: application/x-ndjson','--data-binary','@-',
                                f'http://127.0.0.1:{server.http_port}/bench/_bulk'],input=payload)
                            body=json.loads(result)
                            assert not body['errors'] and len(body['items'])==n
            shutil.copyfile(server.log.name,log)
        finally:
            server.stop()
    events=[]
    for line in log.read_text().splitlines():
        if line.startswith('SDB_'):
            kind,*values=line.split()
            events.append((kind,tuple(map(int,values))))
    if name=='vectors':
        with (out/'vectors.csv').open('w') as stream:
            writer=csv.writer(stream)
            writer.writerow(('n','kind','actions','slots','bytes_per_action','insert','insert_cap','create','create_cap','delete','delete_cap','ids','set_capacity','retry_bytes'))
            retry=0
            rows=0
            for kind,values in events:
                if kind=='SDB_RETRY':retry=values[1]
                if kind=='SDB_BATCH':batch=values
                if kind=='SDB_GROUP':
                    writer.writerow((batch[0],['delete','groupgen','mixed','replace'][rows%4],*batch,*values,retry))
                    rows+=1
                    retry=0
            assert rows==28,rows
    else:
        replies=[v for k,v in events if k=='SDB_REPLY']
        assert len(replies)==16
        docs=sum(v[1] for v in replies)
        slots=sum(v[2] for v in replies)
        checks,probes,outside=map(sum,zip(*(v for k,v in events if k=='SDB_PROBES')))
        print(tag,name,docs,checks,probes,outside,round(100*outside/probes,2),
              round((probes-outside)/docs,2),slots,round(slots/docs,2),flush=True)


if __name__=='__main__':
    print('tag size docs checks probes outside outside_pct in_range_per_doc slots capacity_ratio')
    for tag in ('mark','worker'):
        for size in ('32m','96m'):
            inspect(tag,size)
    inspect('mark','vectors')
