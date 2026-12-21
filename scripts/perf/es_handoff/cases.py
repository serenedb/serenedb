import concurrent.futures
import csv
import importlib.util
import json
import os
from pathlib import Path
import random
import select
import shutil
import signal
import statistics
import subprocess as sp
import sys
import time

here = Path(__file__).parent
root = here.parent
spec = importlib.util.spec_from_file_location('compare',root / 'bulk-compare.py')
compare = importlib.util.module_from_spec(spec)
spec.loader.exec_module(compare)
bench = compare.bench
data = compare.data

def check_idle():
    if (root/'es-regress-running').exists():
        raise SystemExit(75)
    def readcpu():
        return list(map(int,Path('/proc/stat').read_text().splitlines()[0].split()[1:9]))
    start=readcpu()
    time.sleep(.35)
    end=readcpu()
    idle=100*(end[3]-start[3])/(sum(end)-sum(start))
    if idle<95 or compare.busy():
        print('Host busy',round(idle,2),compare.busy()[:4],flush=True)
        raise SystemExit(75)
    return round(idle,2)

def sched(pid):
    metrics={}
    for task in Path(f'/proc/{pid}/task').iterdir():
        try:
            values=list(map(int,(task/'schedstat').read_text().split()))
            metrics[task.name]=[(task/'comm').read_text().strip()]+values
        except FileNotFoundError:
            pass
    return metrics

def curl(n,port,route,size):
    start=time.monotonic_ns()
    text=sp.check_output(['curl','-sS','-o','/dev/null','-w',
        '%{http_code} %{time_connect} %{time_starttransfer} %{time_total} %{size_download}',
        '-u','postgres:',*bench.CurlPath.headers,'--data-binary',f'@{data}/{size}-{n}',
        f'http://127.0.0.1:{port}{route}'])
    stop=time.monotonic_ns()
    status,connect,first,total,download=text.decode().split()
    if status!='200': raise RuntimeError(status)
    return dict(n=n,begin=start,end=stop,transfer_ms=float(total)*1e3,
                connect_ms=float(connect)*1e3,first_ms=float(first)*1e3,bytes=int(download))

def run(folder,build,size,compaction,mode,label,profile=False,extra=None,seed=None):
    target=here/folder
    target.mkdir(exist_ok=True)
    name=f'{size}-{mode}-{compaction}-{label}-{build}'
    path=target/name
    if Path(f'{path}.json').exists():return
    count,bytecount=map(int,(data/f'{size}.stats').read_text().split())
    requests=compare.sizes.get(size,64)
    route='/bench/_bulk' if size in ('2.7m','8m','19m','32m','64m','96m') else '/_bulk'
    idle1=check_idle()
    sp.run(['bash', str(root/'idle-server'), str(path),'before'],check=True)
    server=bench.Server(str(root / f'{build}-bin' / 'serened'))
    overlap=[]
    try:
        pid=server.proc.pid
        with server.connect() as control, control.cursor() as cur:
            if compaction=='off':
                cur.execute('ALTER TABLE es.bench SET (compaction_interval = 0)')
            elif compaction!='default':
                cur.execute(f'SET GLOBAL compaction_threads = {int(compaction)}')
            cur.execute("SELECT current_setting('threads'), current_setting('compaction_threads')")
            config=cur.fetchone()
        expected=seed(server,size,count) if seed else count
        prefix=['perf','stat','-x',';','--no-big-num','-e','cycles:u,instructions:u,context-switches,cpu-migrations,task-clock','-o',f'{path}.stat']
        readctl,writectl=os.pipe()
        readack,writeack=os.pipe()
        fds=(readctl,writeack)
        if profile:
            period='1000003' if profile=='short' else '8000003'
            prefix=['perf','record','-q','--clockid','mono','--switch-events','--sample-cpu','-c',period,'-e','cycles:u','--call-graph','fp','--no-buildid','-o',f'{path}.data']
        elif Path(f'{path}.stat').exists():
            Path(f'{path}.stat').replace(f'{path}.prior')
        prefix.extend(['-D','-1',f'--control=fd:{readctl},{writeack}'])
        with open(f'{path}.perf.log','w') as err:
            counter=sp.Popen([*prefix,'-p',str(pid)],stderr=err,pass_fds=fds)
            try:
                os.close(readctl)
                os.close(writeack)
                os.write(writectl,b'enable\n')
                if not select.select([readack],[],[],5)[0] or b'ack' not in os.read(readack,16):
                    raise RuntimeError(f'counter not ready {path}.perf.log')
                if counter.poll() is not None: raise RuntimeError(f'counter failed {path}.perf.log')
                overlap.extend(compare.busy(pid))
                s0=sched(pid)
                t0=time.monotonic_ns()
                if mode=='curl':
                    with concurrent.futures.ThreadPoolExecutor(8) as pool:
                        futures=[pool.submit(curl,n,server.http_port,route,size) for n in range(requests)]
                        rows=[f.result() for f in futures]
                else:
                    output=sp.check_output([str(here / 'wire'),str(server.http_port),str(data / size),route,str(requests),'1' if mode=='solo' else '8',str(int(mode!='fresh')),str(int(mode=='waves'))],timeout=48 if size in ('32m','64m','96m') else 10)
                    rows=[{k:int(v) for k,v in row.items()} for row in csv.DictReader(output.decode().splitlines())]
                t1=time.monotonic_ns()
                s1=sched(pid)
                overlap.extend(compare.busy(pid))
            finally:
                counter.send_signal(signal.SIGINT)
                counter.wait(timeout=10)
                os.close(writectl)
                os.close(readack)
            if counter.returncode not in (0,-signal.SIGINT,130): raise RuntimeError(f'counter failed {counter.returncode} {path}.perf.log')
            if profile and Path(f'{path}.data').stat().st_size<16384: raise RuntimeError('missing profile')
        assert len(rows)==requests
        end=max(r['end'] for r in rows)
        start=min(r['begin'] for r in rows)
        wall_ms=(end-start)/1e6
        latency=[(r['end']-r['begin'])/1e6 for r in rows]
        state={}
        with control.cursor() as cur:
            cur.execute("select metric, value from sdb_metrics where relation_id = 'es.bench'::regclass")
            state=dict(cur.fetchall())
        control.close()
        observed=server.count()
        if observed!=expected: raise RuntimeError(f'row count {observed}!={expected}')
        counters={}
        if not profile:
            assert Path(f'{path}.stat').stat().st_mtime_ns >= Path(f'{path}.before.ticks').stat().st_mtime_ns
            for line in Path(f'{path}.stat').read_text().splitlines():
                parts=line.split(';')
                if len(parts)>2:
                    counters[parts[2]]=float(parts[0])
            assert counters['instructions:u']>0 and counters['cycles:u']>0
        deltas=[(v[0],*[x-y for x,y in zip(v[1:],s0.get(k,('',0,0,0))[1:])]) for k,v in s1.items()]
        cpu=sum(v[1] for v in deltas)/1e6
        queued=sum(v[2] for v in deltas)/1e6
        result=dict(build=build,size=size,mode=mode,compaction=compaction,block=label,
                    profile=profile,settings=config,documents=count,requests=requests,
                    wall_ms=wall_ms,mibs=bytecount/2**20*1000/wall_ms,
                    mean=statistics.mean(latency),median=statistics.median(latency),
                    p90=bench.percentile(latency,.90),p95=bench.percentile(latency,.95),
                    p99=bench.percentile(latency,.99),cpu_ms=cpu,sched_wait_ms=queued,
                    start=start,end=end,t0=t0,t1=t1,state=state,counters=counters,
                    rows=rows,s0=s0,s1=s1)
    finally:
        if folder=='diag':
            shutil.copyfile(server.log.name, f'{path}.server')
        server.stop()
    idle2=check_idle()
    if sp.run(['bash', str(root/'idle-server'), str(path),'after']).returncode:
        raise SystemExit(75)
    if overlap:
        print('busy',overlap[:4],flush=True)
        raise SystemExit(75)
    result.update(idle1=idle1,idle2=idle2)
    Path(f'{path}.json').write_text(json.dumps(result))
    print(name,config, 'wall/median/p99/cpu/runqueue ms', *(round(result[k],2) for k in ('wall_ms','median','p99','cpu_ms','sched_wait_ms')),state.get('num_segments'), 'segs',flush=True)

if __name__=='__main__':
    if sys.argv[1]=='trace':
        for s in ('explicit','2.7m'):
            for j,c in enumerate(('default','off')):
                for b in ['base2','fast6'][::1 if (s=='explicit')^bool(j) else -1]:
                    run('trace',b,s,c,'keep',0,True)
    else:
        run(*sys.argv[1:])
