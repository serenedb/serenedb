import cases
import edge
import pending


cases.compare.sizes.update({'e256': 16, 'e32': 128, '32m': 16, 'spaced': 128, 'g500': 128})
for k, size in enumerate(['e256', 'e32', 'feeder', 'spaced', 'g500', 'explicit', 'mix16k',
                          'groupgen', 'conflict', 'single', 'partial', 'present', '32m']):
    args = {}
    if size in edge.sizes:
        cases.data = edge.data
        args = dict(wire='wire-edge', seed=edge.seed, url='/bench/_doc' if size == 'single' else None)
    elif size in pending.sizes:
        cases.data = pending.data
        args = dict(seed=pending.seed)
    elif size in ('spaced', 'g500'):
        cases.data = cases.here / 'inputs'
    elif size in ('e256', 'e32', '32m'):
        cases.data = cases.here / 'larger'
    else:
        cases.data = cases.compare.data
    builds = ['mark', 'worker', 'combined']
    if size in ('groupgen', 'conflict', 'single', 'partial', 'present'):
        builds.append('pending')
    if k % 2:
        builds.reverse()
    period = True if size in ('32m', 'e256', 'e32', 'explicit') else 'short'
    for build in builds:
        cases.run('focus', build, size, 'default', 'keep', 0, period, **args)
