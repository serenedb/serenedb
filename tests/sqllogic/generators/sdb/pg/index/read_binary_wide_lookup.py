from sqllogic_gen import Test

ROWS = 1000
FILLERS = 1100

t = Test("An inverted index on a view of a wide read_binary file looks up every "
         "hit of a batch under a filter on a file column, and pairs each file "
         "row with its own hit, whichever of the batch's decoding walks keep "
         "rows.")
t.control("substitution on")
fillers = ", ".join(f"0::BIGINT AS c{i}" for i in range(FILLERS))
t.statement("CREATE TEXT SEARCH DICTIONARY rbw_en AS split_text() | "
            "normalize_tokens('en_US.UTF-8', accent := false) "
            "WITH (frequency, position)")
t.statement(f"CREATE TABLE rbw_src AS SELECT i::BIGINT AS id, 'pudge row' AS body, "
            f"i::DOUBLE AS d, {fillers} FROM range({ROWS}) r(i)")
t.statement("COPY rbw_src TO '${__TEST_DIR__}/rbw.bin' (FORMAT binary)")
columns = ", ".join(["'id': 'BIGINT'", "'body': 'TEXT'", "'d': 'DOUBLE'"] +
                    [f"'c{i}': 'BIGINT'" for i in range(FILLERS)])
t.statement("CREATE VIEW rbw_v AS SELECT * FROM "
            f"read_binary('${{__TEST_DIR__}}/rbw.bin', columns := {{{columns}}})")
t.index("rbw_idx", "rbw_v", "id, body rbw_en")
t.statement("VACUUM (COMPACT_INDEX) rbw_idx")
CASES = [
    ("d >= 600", lambda d: d >= 600),
    ("d >= 980", lambda d: d >= 980),
    ("d < 10", lambda d: d < 10),
]
for condition, keeps in CASES:
    ids = [i for i in range(ROWS) if keeps(i)]
    t.expect("SELECT count(*) AS n, sum(id) AS ids, "
             "count(*) FILTER (WHERE id::DOUBLE <> d) AS mispaired "
             f"FROM rbw_idx WHERE body @@ ts_phrase('pudge') AND {condition}",
             ["n", "ids", "mispaired"], [[len(ids), sum(ids), 0]])
t.write()
