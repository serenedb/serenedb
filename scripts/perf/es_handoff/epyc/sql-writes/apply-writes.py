import cases
import csv
import edge
import groupcontrol
import itertools
import pending
import random
import results
import sys

tag, series = sys.argv[1:3]
phase = series.rstrip('12')
profile = phase.endswith('profile')
builds = ['fields',tag]
names = ['single', 'cycle','present','missing','partial','replace','conflict','groupgen',
         'feeder','g500','mix500','spaced','rotated','random500','mix16k','2.7m','19m',
         '96m','e256','tiny64k','tiny8m']
if phase == 'explicitprofile':
    names = ['feeder', 'spaced', 'e256']
elif phase == 'singleprofile':
    names = ['random500', '2.7m']
elif phase == 'groupedprofile':
    names = ['groupgen', 'rotated']
elif phase == 'boundscheck':
    names = ['e256', 'mix16k', '19m', '96m']
    builds = ['fields', 'sourceview', tag]
elif phase == 'cost':
    names = ['feeder', 'spaced', 'e256', 'mix500', 'random500', '2.7m', 'g500', 'cycle']
    builds = ['fields', 'hitbound', tag]
elif phase == 'equalcheck':
    names = ['random500', 'feeder', 'cycle', 'mix500', 'mix16k', 'tiny64k', 'g500']
    builds = ['jsonmagic', 'twin', tag]
elif phase == 'enumnames':
    names = ['present', 'missing', 'cycle', 'groupgen', 'replace', 'conflict', 'single', 'feeder']
    builds = ['rawkey', tag]
elif phase == 'feedprofile':
    names = ['feeder', 'conflict', 'present', 'missing']
    builds = ['apply7', tag]
elif phase == 'matching':
    names = ['present', 'partial', 'missing', 'cycle', 'groupgen', 'replace', 'conflict', 'random500', 'feeder']
    builds = ['apply7', tag]
elif phase == 'keycheck':
    names = ['random500', 'feeder', 'cycle', 'mix16k', 'replace', 'mix500']
    builds = ['apply7', tag]
elif phase == 'profile':
    names = ['single','cycle','partial','replace','mix500','missing']
elif phase == 'largeprofile':
    names = ['2.7m','19m','rotated','random500']
elif phase == 'control':
    names = ['2.7m','g500']
elif phase == 'focus':
    names = ['cycle','single','partial','replace','missing','mix500','feeder','groupgen']
elif phase == 'short':
    names = ['cycle','replace','missing']
    builds.insert(0,'worker')
elif phase in ('idsa', 'idsb'):
    builds.insert(0, 'worker')
    names = ['mix500', 'random500']
elif phase == 'matrix':
    builds.insert(0,'worker')
else:
    raise ValueError(phase)
if series != phase:
    with (results.out / (tag + phase + '-pairs.csv')).open() as stream:
        slower = {r['size'] for r in csv.DictReader(stream)
                  if r['trial'] == tag and float(r['median']) < 0}
    names = [name for name in names if name in slower]
    if not names:
        print('No lower medians.')
        sys.exit(0)
if sys.argv[3:]:
    names = sys.argv[3:]
cases.compare.sizes.update({'feeder':1024, 'rotated':1024, 'spaced':1024, 'g500':1024,
                           'mix500':1024,'random500':512, '19m':16, 'e256':16, '96m':16,
                           'tiny64k':1024,'tiny8m':24})
mapping = cases.bench.MAPPING
small = {'mappings':{'properties':{'title':{'type':'keyword'},'year':{'type':'integer'}}}}
orders = list(itertools.permutations(builds))
rng = random.Random(3951 + (0 if phase == series else int(series[-1])))
if phase in ('idsa', 'idsb'):
    rng = random.Random(3952 if phase == 'idsa' else 3953)
    rng.shuffle(orders)
for block in range(4 if phase in ('explicitprofile', 'groupedprofile') else 2 if profile else 6):
    indices = list(range(len(names)))
    rng.shuffle(indices)
    for idx in indices:
        size = names[idx]
        opts = {}
        cases.bench.MAPPING = mapping
        if phase == 'short':
            cases.compare.sizes[size] = 64
            cases.data = edge.data if size == 'cycle' else pending.data
            opts = dict(seed=(lambda server, name, n: n//3) if size=='cycle' else pending.seed)
        elif size == 'single':
            cases.data = edge.data
            opts = dict(wire='wire-edge',url='/bench/_doc')
        elif size in groupcontrol.names:
            cases.data = groupcontrol.data
            opts = dict(wire='wire-edge', seed=groupcontrol.seed)
        elif size in ('96m','e256'):
            cases.data = cases.here / 'larger'
        elif size in ('2.7m','19m'):
            cases.data = cases.compare.data
        elif size in ('tiny64k','tiny8m'):
            cases.bench.MAPPING = small
            cases.data = cases.here / 'scan-inputs'
        else:
            cases.data = cases.here / 'longer'
        if profile:
            opts['profile'] = 'short'
        for build in orders[(block+idx)%len(orders)]:
            compaction = 'off' if phase == 'control' or (phase == 'singleprofile' and size == '2.7m') else 'default'
            mode = 'solo' if phase == 'singleprofile' and size == 'random500' else 'keep'
            cases.run(tag+series,build,size,compaction,mode,block,**opts)
if not profile:
    results.http(tag+series, builds, names)
if phase == 'control':
    cases.data = cases.here / 'longer'
    for block in range(6):
        for build in orders[block % len(orders)]:
            cases.run(tag+'serial',build,'random500','default','solo',block)
    results.http(tag+'serial', builds, ['random500'], clients=1)
