from sqllogic_gen import Test

ROWS = 1000
FILLERS = 1100
BAD_ROW = 900
BODY = "'pudge row ' || lpad({}::TEXT, 4, '0') || ' of the wide file'"
BODY_BYTES = len("pudge row 0000 of the wide file")
ROW_BYTES = 2 + (4 + 8) + (4 + BODY_BYTES) + (4 + 8) + FILLERS * (4 + 8)
BAD_BYTE = 19 + BAD_ROW * ROW_BYTES + 2 + (4 + 8) + 4

t = Test("An inverted index on a view of a wide read_binary file looks up every "
         "hit of a batch under a filter on a file column, and pairs each file "
         "row with its own hit, whichever of the batch's decoding walks keep "
         "rows.")
t.control("substitution on")
fillers = ", ".join(f"0::BIGINT AS c{i}" for i in range(FILLERS))
t.statement("CREATE TEXT SEARCH DICTIONARY rbw_en AS split_text() | "
            "normalize_tokens('en_US.UTF-8', accent := false) "
            "WITH (frequency, position)")
t.statement(f"CREATE TABLE rbw_src AS SELECT i::BIGINT AS id, {BODY.format('i')} "
            f"AS body, i::DOUBLE AS d, {fillers} FROM range({ROWS}) r(i)")
t.statement("COPY (SELECT * FROM rbw_src ORDER BY id) TO "
            "'${__TEST_DIR__}/rbw.bin' (FORMAT binary)")
columns = ", ".join(["'id': 'BIGINT'", "'body': 'TEXT'", "'d': 'DOUBLE'"] +
                    [f"'c{i}': 'BIGINT'" for i in range(FILLERS)])
t.statement("CREATE VIEW rbw_v AS SELECT * FROM "
            f"read_binary('${{__TEST_DIR__}}/rbw.bin', columns := {{{columns}}})")
t.index("rbw_idx", "rbw_v", "id, body rbw_en", include="id")
t.statement("VACUUM (COMPACT_INDEX) rbw_idx")
CASES = [
    ("d >= 600", lambda d: d >= 600),
    ("d >= 980", lambda d: d >= 980),
    ("d < 10", lambda d: d < 10),
    ("d < 0", lambda d: d < 0),
]
for condition, keeps in CASES:
    ids = [i for i in range(ROWS) if keeps(i)]
    t.expect("SELECT count(*) AS n, sum(id) AS ids, count(*) FILTER (WHERE "
             f"id::DOUBLE <> d OR body <> {BODY.format('id')}) AS mispaired "
             f"FROM rbw_idx WHERE body @@ ts_phrase('pudge') AND {condition}",
             ["n", "ids", "mispaired"],
             [[len(ids), sum(ids) if ids else "NULL", 0]])
t.statement(f"COPY (SELECT substring(content, 1, {BAD_BYTE}) || '\\xFF'::BLOB || "
            f"substring(content, {BAD_BYTE + 2}) FROM "
            "read_blob('${__TEST_DIR__}/rbw.bin')) TO "
            "'${__TEST_DIR__}/rbw_bad.bin' (FORMAT blob)")
t.statement("COPY (SELECT content FROM read_blob('${__TEST_DIR__}/rbw_bad.bin')) "
            "TO '${__TEST_DIR__}/rbw.bin' (FORMAT blob)")
t.error("SELECT id, body FROM rbw_idx WHERE body @@ ts_phrase('pudge') "
        "AND d >= 600", 'invalid byte sequence for encoding "UTF8": 0xff')
t.write()
