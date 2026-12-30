"""uniform-data.py <binary>: run/uniform-data with 20M rows of a random number, for keys that are all equally frequent"""
import sys; from lib import *
os.environ.setdefault('MEMORY', '6000MB'); s = Server(os.path.abspath(sys.argv[1]), 16, {}, data=None, name='uni'); s.c.q('CREATE TABLE u (r BIGINT NOT NULL, v INTEGER NOT NULL)'); s.c.q('INSERT INTO u SELECT hash(i)::UBIGINT >> 2, i % 1000 FROM range(20000000) t(i)'); time.sleep(2); s.p.terminate(); s.p.wait()
shutil.rmtree('run/uniform-data', ignore_errors=True); shutil.move(s.dir, 'run/uniform-data'); open('run/uniform-data/no-hits', 'w').close()
