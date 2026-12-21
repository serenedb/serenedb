import cases


cases.data = cases.here / 'larger'
cases.compare.sizes['e256'] = 16
for i in range(6):
    builds = ['mark', 'worker'][::1 if i % 2 == 0 else -1]
    builds.insert(i // 2, 'combined')
    for build in builds:
        cases.run('nocompact', build, 'e256', 'off', 'keep', i)
