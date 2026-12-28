from itertools import product

from sqllogic_gen import RECORDED, Test

t = Test("Conditions on texts that an index stores, checked on the rows its "
         "other condition finds: a few rows of a window of 2,048, a third of "
         "them and most of them, over every way to store a text, with the "
         "texts returned and without, against the same condition on a "
         "copy of the table without an index. A text that doesn't convert is "
         "only on rows the other condition doesn't find, so it raises no "
         "error.", seed=59)

CODECS = ["auto", "dict_fsst", "dict_lz4", "dict_zstd", "fsst", "lz4", "zstd",
          "uncompressed"]
FOUND = ["kind = 'rare'", "kind = 'third'", "kind IN ('rare', 'third')",
         "kind = 'rare' AND id BETWEEN 3990 AND 4210"]
CONDITIONS = [
    "body LIKE '%7%'", "body LIKE '%7%x'", "body LIKE '%absent%'",
    "body LIKE 'body-%'", "body NOT LIKE '%7%'", "body ILIKE '%BODY-1%'",
    "body >= 'body-5'", "body = 'body-0'", "body IS NULL",
    "body IS NOT NULL", "word LIKE '%o%'", "word > 'm'", "word IS NULL",
    "price::INTEGER < 100", "price::INTEGER BETWEEN 5 AND 300",
    "price::INTEGER < 100 OR price IS NULL", "price::INTEGER <> 7",
    "body LIKE '%7%' AND price::INTEGER >= 500",
    "word = 'two' AND body LIKE '%7%'",
    "length(body) > 30 AND price::INTEGER % 2 = 0",
]
TEXTS = ("md5(string_agg(coalesce(body, '-') || coalesce(word, '-') || "
         "coalesce(price, '-'), ',' ORDER BY id))")

for table in ("frt", "frt_plain"):
    t.statement(f"CREATE TABLE {table} (id INTEGER PRIMARY KEY, kind VARCHAR, "
                "body VARCHAR, word VARCHAR, price VARCHAR) "
                "WITH (row_group_size = 4096)")
t.statement("""INSERT INTO frt_plain
SELECT i,
       CASE WHEN i % 100 = 0 THEN 'rare' WHEN i % 3 = 0 THEN 'third' ELSE 'common' END,
       CASE WHEN i % 11 = 0 THEN NULL ELSE 'body-' || (i * 7919 % 12500) || repeat('x', i % 50) END,
       CASE WHEN i % 7 = 0 THEN NULL ELSE ['one', 'two', 'three', 'four'][i % 4 + 1] END,
       CASE WHEN i % 13 = 0 THEN NULL WHEN i % 3 = 1 AND i % 100 <> 0 THEN 'n/a' ELSE (i % 977)::VARCHAR END
FROM generate_series(0, 12499) t(i)""")
t.statement("INSERT INTO frt SELECT * FROM frt_plain ORDER BY id")
for codec in CODECS:
    stored = ", ".join(f"{column} included (compression = '{codec}')"
                       for column in ("body", "word", "price"))
    t.index(f"frt_{codec}", "frt", "id, kind", stored)


def check():
    for found, condition in product(FOUND, CONDITIONS):
        where = f"{found} AND ({condition})"
        on_table = where.replace("price::INTEGER", "TRY_CAST(price AS INTEGER)")
        differences = " + ".join(
            f"(matches <> (SELECT count(*) FROM frt_{codec} "
            f"WHERE {where}))::INTEGER + "
            f"(texts IS DISTINCT FROM (SELECT {TEXTS} FROM frt_{codec} "
            f"WHERE {where}))::INTEGER" for codec in CODECS)
        t.query(f"SELECT matches, {differences} AS differences "
                f"FROM (SELECT count(*) AS matches, {TEXTS} AS texts "
                f"FROM frt_plain WHERE {on_table})",
                ["matches", "differences"], [[RECORDED, 0]])


check()
t.section("After changes of a few rows.")
for table in ("frt", "frt_plain"):
    t.statement(f"DELETE FROM {table} WHERE id % 700 = 0")
    t.statement(f"UPDATE {table} SET body = 'patched-7', price = '7' "
                "WHERE id % 600 = 0")
for codec in CODECS:
    t.statement(f"VACUUM (FLUSH_INDEX) frt_{codec}")
check()
t.write()
