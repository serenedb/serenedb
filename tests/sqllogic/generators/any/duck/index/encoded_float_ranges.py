import bisect
import struct
import sys

from sqllogic_gen import Test

t = Test("Inclusive index ranges agree with the sorted floating-point keys.", seed=3001)


def key(value, fmt):
    bits = int.from_bytes(struct.pack(fmt, value), "big")
    sign = 1 << (8 * struct.calcsize(fmt) - 1)
    encoded = bits ^ (2 * sign - 1 if bits & sign else sign)
    return encoded - (1 << 64) if encoded >= 1 << 63 else encoded


for fmt, maximum in ((">f", float.fromhex("0x1.fffffep127")), (">d", sys.float_info.max)):
    for size in (100, 10000):
        t.part()
        keys = []
        intervals = []
        for lo, hi, count in ((0, 1, size // 10), (-50, 50, 4 * size // 10), (0, maximum, size // 2)):
            keys.extend(key(t.rng.uniform(lo, hi), fmt) for _ in range(count))
            for _ in range(size // 20):
                intervals.append(sorted(key(t.rng.uniform(lo, hi), fmt) for _ in range(2)))
        t.table("numbers", "i BIGINT")
        t.statement("BEGIN")
        t.insert("numbers", (f"({value})" for value in keys), chunk=1000)
        t.statement("COMMIT")
        t.statement("CREATE INDEX i_index ON numbers(i)")
        keys.sort()
        for lo, hi in intervals:
            expected = bisect.bisect_right(keys, hi) - bisect.bisect_left(keys, lo)
            t.expect(f"SELECT count(i) AS n FROM numbers WHERE i >= {lo} AND i <= {hi}",
                     ["n"], [(expected,)])
t.write()
