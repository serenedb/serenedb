from sqllogic_gen import Test

t = Test("External gzip and zstd on file readers and COPY FROM.")
t.control("substitution on")
root = "${__TEST_DIR__}/outer"
t.statement("CREATE TABLE imported(id INTEGER)")

for fmt, reader in (("csv", "read_csv"), ("json", "read_json"),
                    ("avro", "read_avro"), ("arrows", "read_arrow"),
                    ("parquet", "read_parquet")):
    raw = f"{root}.{fmt}"
    encoding = {"parquet": ", COMPRESSION zstd", "avro": ", COMPRESSION deflate"}.get(fmt, "")
    t.statement(f"COPY (SELECT 42 AS id) TO '{raw}' (FORMAT {fmt}{encoding})")
    if fmt == "parquet":
        t.expect(f"SELECT sum(id) AS total FROM read_parquet('{raw}', compression='zstd', "
                 "file_compression='none')", ["total"], [[42]])
    for codec, suffix in (("gzip", "gz"), ("zstd", "zst")):
        packed = f"{raw}.{suffix}"
        forced = f"{raw}.{codec}.data"
        for path in (packed, forced):
            t.statement(f"COPY (SELECT content FROM read_blob('{raw}')) TO '{path}' "
                        f"(FORMAT blob, COMPRESSION {codec})")
        if codec == "gzip" and fmt in ("csv", "json", "parquet"):
            t.expect(f"SELECT count(*) AS n FROM {reader}('${{__TEST_DIR__}}')",
                     ["n"], [[1 if fmt == "parquet" else 2]])
        if fmt != "parquet":
            single = f"read_single_{reader.removeprefix('read_')}_file"
            t.expect(f"SELECT sum(id) AS total FROM {single}('{forced}', file_compression='{codec}') AS r(id)",
                     ["total"], [[42]])
        for path, mode in ((packed, "auto"), (forced, codec), (raw, "none")):
            scan = f"{reader}('{path}', file_compression='{mode}')"
            copy = f"COPY imported FROM '{path}' (FORMAT {fmt}, FILE_COMPRESSION '{mode}')"
            if fmt == "parquet" and mode != "none":
                t.error(f"SELECT * FROM {scan}", "seekable")
                t.error(copy, "seekable")
            else:
                t.expect(f"SELECT sum(id) AS total FROM {scan} AS r(id)", ["total"], [[42]])
                t.statement(copy)
                t.expect("SELECT sum(id) AS total FROM imported", ["total"], [[42]])
                t.statement("DELETE FROM imported")
        t.expect(f"SELECT decoded.content = raw.content AS same, "
                 f"decoded.size = physical.size AND physical.size = octet_length(physical.content) AS size_ok "
                 f"FROM read_blob('{packed}') decoded, read_blob('{raw}') raw, "
                 f"read_blob('{packed}', file_compression='none') physical", ["same", "size_ok"], [["t", "t"]])
        t.expect(f"SELECT size = (SELECT octet_length(content) FROM read_blob('{packed}', "
                 f"file_compression='none')) AS same FROM read_blob('{packed}')", ["same"], [["t"]])
        t.expect(f"SELECT a.content = b.content AS same FROM read_blob('{forced}', "
                 f"file_compression='{codec}') a, read_blob('{raw}') b", ["same"], [["t"]])
        t.expect(f"SELECT a.last_modified = b.last_modified AND octet_length(a.content) > 0 AS same "
                 f"FROM read_blob('{packed}') a, read_blob('{packed}', file_compression='none') b",
                 ["same"], [["t"]])
        other = "gzip" if codec == "zstd" else "zstd"
        t.statement(f"SELECT * FROM {reader}('{packed}', file_compression='{other}')", "statement error")
        if fmt in ("csv", "json"):
            t.expect(f"SELECT a.content = b.content AS same FROM read_text('{forced}', "
                     f"file_compression='{codec}') a, read_text('{raw}') b", ["same"], [["t"]])
            t.expect(f"SELECT a.content = b.content AS same FROM read_text('{packed}') a, "
                     f"read_text('{raw}') b", ["same"], [["t"]])
            t.expect(f"SELECT count(*) AS n FROM {reader}('{packed}', compression='{codec}', "
                     f"file_compression='{codec}')", ["n"], [[1]])
            t.expect(f"SELECT count(*) AS n FROM {reader}('{packed}', compression='auto', "
                     "file_compression='auto_detect')", ["n"], [[1]])
            t.expect(f"SELECT a.size = b.size AS same FROM read_text('{packed}') a, "
                     f"read_blob('{packed}', file_compression='none') b", ["same"], [["t"]])
            t.expect(f"SELECT a.size = b.size AND a.content = r.content AS same FROM read_text('{packed}') a, "
                     f"read_blob('{packed}', file_compression='none') b, read_text('{raw}') r", ["same"], [["t"]])
            t.error(f"SELECT * FROM {reader}('{packed}', compression='none', file_compression='{codec}')",
                    "same codec")
            t.expect(f"SELECT count(*) AS n FROM {reader}(['{raw}', '{packed}'])", ["n"], [[2]])
            for idx, data in enumerate((raw, packed)):
                t.statement(f"COPY (SELECT content FROM read_blob('{data}', file_compression='none')) "
                            f"TO '{root}_mixed_{codec}_{idx}.{fmt}.{suffix}' (FORMAT blob, COMPRESSION none)")
            t.expect(f"SELECT count(*) AS n FROM {reader}('{root}_mixed_{codec}_*.{fmt}.{suffix}')", ["n"], [[2]])

for fmt in ("text", "binary"):
    raw = f"{root}.{fmt}"
    t.statement(f"COPY (SELECT 42::INTEGER) TO '{raw}' (FORMAT {fmt})")
    for codec in ("gzip", "zstd"):
        forced = f"{raw}.{codec}.data"
        t.statement(f"COPY (SELECT content FROM read_blob('{raw}')) TO '{forced}' "
                    f"(FORMAT blob, COMPRESSION {codec})")
        t.statement(f"COPY imported FROM '{forced}' (FORMAT {fmt}, FILE_COMPRESSION {codec})")
        t.expect("SELECT id FROM imported", ["id"], [[42]])
        t.statement("DELETE FROM imported")
        if fmt == "binary":
            t.expect(f"SELECT id FROM read_binary('{forced}', columns={{id: 'INTEGER'}}, "
                     f"file_compression='{codec}')", ["id"], [[42]])

for name, data in (("empty", ""), ("short", "1f"), ("plain", "616263")):
    path = f"{root}_{name}.gz"
    t.statement(f"COPY (SELECT unhex('{data}')) TO '{path}' (FORMAT blob, COMPRESSION none)")
    t.expect(f"SELECT content = unhex('{data}') AS same FROM read_blob('{path}')", ["same"], [["t"]])

t.statement(f"COPY (SELECT unhex('ff')) TO '{root}_invalid.txt.gz' (FORMAT blob, COMPRESSION gzip)")
t.error(f"SELECT content FROM read_text('{root}_invalid.txt.gz')", "UTF-8")
t.expect(f"SELECT hex(content) AS hex FROM read_blob('{root}_invalid.txt.gz')", ["hex"], [["FF"]])
t.error(f"SELECT * FROM read_blob('{root}.csv', file_compression='bad_codec')", "file_compression")
t.error(f"SELECT * FROM read_blob('{root}.csv', file_compression=NULL)", "non-NULL codec")
t.statement(f"PREPARE reread AS SELECT sum(id) AS total FROM read_csv('{root}.csv.gzip.data', "
            "file_compression='gzip') AS r(id)")
for _ in range(2):
    t.expect("EXECUTE reread", ["total"], [[42]])

feature = '{"type":"Feature","properties":{"label":"hello"},"geometry":null}'
collection = '{"type":"FeatureCollection","features":[' + feature + ']}'
for ext, payload in (("geojson", collection), ("geojsonl", feature)):
    for suffix, codec in (("", "none"), (".gz", "gzip"), (".zst", "zstd")):
        path = f"{root}.{ext}{suffix}"
        t.statement(f"COPY (SELECT '{payload}'::BLOB) TO '{path}' (FORMAT blob, COMPRESSION {codec})")
        t.expect(f"SELECT label FROM read_json('{path}')", ["label"], [["hello"]])
        t.expect(f"SELECT type FROM read_json('{path}', geojson=false)", ["type"],
                 [["FeatureCollection" if ext == "geojson" else "Feature"]])

for codec, suffix in (("gzip", "gz"), ("zstd", "zst")):
    packed = f"{root}.md.{suffix}"
    forced = f"{root}.{codec}.md"
    for path in (packed, forced):
        t.statement(f"COPY (SELECT '# Heading'::BLOB) TO '{path}' (FORMAT blob, COMPRESSION {codec})")
    t.expect(f"SELECT content::VARCHAR AS v FROM read_single_markdown_file('{forced}', "
             f"file_compression='{codec}')", ["v"], [["# Heading"]])
    for reader, column, expected in (("read_markdown", "content::VARCHAR", "# Heading"),
                                     ("read_markdown_sections", "section_id", "heading"),
                                     ("read_markdown_blocks", "element_type", "heading")):
        for path, mode in ((packed, "auto"), (forced, codec)):
            t.expect(f"SELECT {column} AS v FROM {reader}('{path}', file_compression='{mode}')",
                     ["v"], [[expected]])
        t.error(f"SELECT * FROM {reader}('{packed}', file_compression='none')", "Invalid unicode")
        t.error(f"SELECT * FROM {reader}('{packed}', file_compression='bad_codec')", "file_compression")

raw = f"{root}.pgbin"
t.statement(f"COPY (SELECT i::INTEGER AS id FROM range(4097) t(i)) TO '{raw}' (FORMAT binary)")
columns = "columns={id: 'INTEGER'}"
expected = [[4097, sum(range(4097))]]
for codec, suffix in (("gzip", "gz"), ("zstd", "zst")):
    packed = f"{raw}.{suffix}"
    forced = f"{raw}.{codec}.data"
    for path in (packed, forced):
        t.statement(f"COPY (SELECT content FROM read_blob('{raw}')) TO '{path}' "
                    f"(FORMAT blob, COMPRESSION {codec})")
    for path, mode in ((packed, "auto"), (forced, codec)):
        t.expect(f"SELECT count(*) AS n, sum(id) AS total FROM read_binary('{path}', "
                 f"{columns}, file_compression='{mode}')",
                 ["n", "total"], expected)
        t.statement(f"COPY imported FROM '{path}' (FORMAT binary, FILE_COMPRESSION '{mode}')")
        t.expect("SELECT count(*) AS n, sum(id) AS total FROM imported", ["n", "total"], expected)
        t.statement("DELETE FROM imported")
    t.expect(f"SELECT count(*) AS n FROM read_binary('{packed}', {columns})", ["n"], [[4097]])
    t.error(f"SELECT * FROM read_binary('{packed}', {columns}, file_compression='none')",
            "COPY file signature not recognized")
t.expect(f"SELECT count(*) AS n, sum(id) AS total FROM read_binary('{raw}', "
         f"{columns}, file_compression='none')", ["n", "total"], expected)
t.statement(f"PREPARE reread_pg AS SELECT count(*) AS n, sum(id) AS total FROM "
            f"read_binary('{raw}.gzip.data', {columns}, file_compression='gzip')")
t.expect("EXECUTE reread_pg", ["n", "total"], expected)
t.error(f"SELECT * FROM read_binary('{raw}', {columns}, file_compression=NULL)", "non-NULL codec")
t.error(f"COPY imported FROM '{raw}' (FORMAT binary, FILE_COMPRESSION 'bad_codec')", "file_compression")

ambiguous = f"{root}.csv#v2.parquet"
t.statement(f"COPY (SELECT 42 AS id) TO '{ambiguous}' (FORMAT parquet)")
t.expect(f"SELECT id FROM '{ambiguous}'", ["id"], [[42]])
t.statement(f"COPY imported FROM '{ambiguous}'")
t.expect("SELECT id FROM imported", ["id"], [[42]])

t.write()
