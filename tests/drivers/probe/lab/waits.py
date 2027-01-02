"""waits.py <data dir> <statements.tsv> <threads> <runs> <side[:VAR=value,...]>...: what do the threads wait for in the first run that divides, and what do they do? For each statement and side a fresh server; one of its runs after the other (2 to <runs>) is recorded with perf:
waits: every switch of a thread with its call chain and how long it was away (context-switches with --switch-events, no root needed); then the sum of the time away per place, outside of parking
work: in a second server the same runs with the cycles of user and kernel, the functions that take most
ONLY=<regex> picks statements. Prints only"""
import collections, os, subprocess, sys, statistics as St
here = os.path.dirname(os.path.abspath(__file__)); src = open(here + '/why.py').read()
data_, tsv, threads, runs_ = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
sides = [(a.partition(':')[0], dict(p.split('=', 1) for p in a.partition(':')[2].split(',') if p)) for a in sys.argv[5:]]
sys.argv = ['why.py', data_, str(threads), '1', '1', 'none']; exec(src[:src.index('def layouts(')])
PROGRAMS['probe'] = os.path.realpath(os.environ.get('PROBE', here + '/builds/probe/bin/serenedb'))
P = [l.rstrip('\n').split('\t')[:2] for l in open(tsv) if l.strip() and l[0] != '#']
if os.environ.get('ONLY'): P = [p for p in P if re.search(os.environ['ONLY'], p[0])]
DULL = re.compile(r'__schedule|^schedule|schedule_|preempt|finish_task|rwsem_read_trylock|asm_|entry_SYSCALL|do_syscall|^\[unknown\]|exc_|irqentry|syscall_')
def record(srv, q, args):
    file = f'{WORK}/perf.data'; run = subprocess.Popen(['perf', 'record', '-q', *args, '-p', str(srv.pid), '-o', file, '--', 'sleep', '1000'], stderr=subprocess.DEVNULL); time.sleep(1.2)
    a = srv.usage(); x = srv.conn.ask(q); b = srv.usage(); subprocess.run(['pkill', '-INT', '-P', str(run.pid)]); run.send_signal(2); run.wait(); return file, x, [v - u for u, v in zip(a, b)]
def name(l): return re.sub(r'\(.*', '', l.strip().split(' ', 1)[1].split('+0x')[0])[:60] if ' ' in l.strip() else ''
for what, q in P:
    for s, env in sides:
        srv = Server('probe', threads, f'0-{threads - 1}' if PIN and threads <= os.cpu_count() else None, env); srv.conn.ask(q)
        for i in range(2, runs_ + 1):
            file, x, u = record(srv, q, ['-e', 'context-switches', '-c', '1', '--call-graph', 'fp', '--switch-events'])
            text = subprocess.run(['perf', 'script', '-i', file, '--show-switch-events', '-F', 'comm,tid,time,event,ip,sym'], capture_output=True, text=True).stdout; os.remove(file); chain, away, lost, times = {}, {}, collections.Counter(), collections.Counter()
            for part in re.split(r'\n(?=\S.*\d+\.\d+:)', text):
                head, *rest = part.split('\n'); m = re.search(r'(\d+)\s+(\d+\.\d+):', head)
                if not m: continue
                tid, at = int(m[1]), float(m[2])
                if 'PERF_RECORD_SWITCH' in head:
                    if 'OUT' in head: away[tid] = at
                    elif tid in away: d = (at - away.pop(tid)) * 1e3; c = chain.pop(tid, '?'); lost[c] += d; times[c] += 1
                else: f = [n for n in map(name, rest) if n and not DULL.search(n)]; chain[tid] = ' < '.join(f[:6]) or '?'
            kept = [(c, d) for c, d in lost.most_common() if not re.search('Park|WorkerLoop|ep_poll|epoll|background_thread|hrtimer', c)]; total = sum(d for _, d in kept)
            say(f'waits | {what} | {s} | run {i}: {x:.1f} ms, faults {u[2]:.0f}, processor {u[0]:.0f} ms | away outside of parking {total:.0f} ms of all threads together')
            for c, d in kept[:7]: print(f'   {d:8.1f} ms {times[c]:6d} times  {c[:300]}', flush=True)
        srv.stop(); srv = Server('probe', threads, f'0-{threads - 1}' if PIN and threads <= os.cpu_count() else None, env); srv.conn.ask(q)
        for i in range(2, runs_ + 1):
            file, x, u = record(srv, q, ['-e', 'cycles', '-F', '4999', '--call-graph', 'fp'])
            text = subprocess.run(['perf', 'report', '-i', file, '--no-children', '--percent-limit', '1.2', '--stdio', '-g', 'caller,0.5,callee,function,percent', '--max-stack', '1', '-F', 'overhead,sym'], capture_output=True, text=True).stdout; os.remove(file)
            top = [re.sub(r'\s+', ' ', l.strip()) for l in text.split('\n') if re.match(r'\s+\d+\.\d+%\s+\[', l)][:14]; say(f'work  | {what} | {s} | run {i}: {x:.1f} ms, processor {u[0]:.0f} ms, system {u[1]:.0f} ms'); print('   ' + ' | '.join(t[:80] for t in top), flush=True)
        srv.stop()
