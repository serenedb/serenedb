import csv
import random
import sys
import time
from pathlib import Path
from statistics import median

import cases
import es_ingest


def run(cursor, name, stored, width, block):
    rng = random.Random(3951 + block)
    keys = rng.sample(range(1 << 60), stored + width)

    def values(start, end):
        return ",".join(f"('prefix99-{k:015x}')" for k in keys[start:end])

    cursor.execute("CREATE TABLE dst (id VARCHAR PRIMARY KEY)")
    cursor.execute("CREATE TABLE src (id VARCHAR)")
    cursor.execute("INSERT INTO src VALUES " + values(stored, stored + width))
    for start in range(0, stored, 512):
        cursor.execute("INSERT INTO dst VALUES " + values(start, min(start + 512, stored)))
    cursor.execute("PREPARE probe AS INSERT INTO dst SELECT id FROM src")
    times = []
    for _ in range(55):
        cursor.execute("BEGIN")
        before = time.monotonic_ns()
        cursor.execute("EXECUTE probe")
        times.append(time.monotonic_ns() - before)
        if len(times) == 1:
            cursor.execute("SELECT COUNT(*) FROM dst")
            assert cursor.fetchone() == (stored + width,)
        cursor.execute("ROLLBACK")
    cursor.execute("SELECT COUNT(*) FROM dst")
    assert cursor.fetchone() == (stored,)
    cursor.execute("DEALLOCATE probe")
    cursor.execute("DROP TABLE dst")
    cursor.execute("DROP TABLE src")
    return dict(name=name, stored=stored, width=width, median_ns=median(times[5:]),
                samples_ns=" ".join(map(str, times)))


def sample(build, block):
    first = cases.check_idle()
    server = es_ingest.Server(str(Path(build + "-bin/serened").absolute()))
    try:
        connection = server.connect()
        with connection.cursor() as cursor:
            data = [run(cursor, name, stored, width, block) for name, stored, width in (
                ("sparse", 16, 500), ("interleaved", 8192, 500), ("large", 8192, 2048))]
        connection.close()
    finally:
        server.stop()
    last = cases.check_idle()
    return [dict(block=block, build=build, idle_before=first, idle_after=last, **item) for item in data]


def measure(tag):
    rows = []
    for block in range(6):
        order = ["apply7", tag]
        if block % 2:
            order.reverse()
        for build in order:
            while True:
                try:
                    data = sample(build, block)
                    break
                except SystemExit as exc:
                    if exc.code != 75:
                        raise
                    time.sleep(5)
            rows.extend(data)
            for item in data:
                print(block, build, item["name"], item["median_ns"], flush=True)
    with Path(tag + "-keys.csv").open("w") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


if __name__ == "__main__":
    measure(sys.argv[1])
