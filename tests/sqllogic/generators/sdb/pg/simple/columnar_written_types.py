from sqllogic_gen import Test

TYPES = {
    "bit(3)": "'101'",
    "varbit": "'0110'",
    "tid": "'(1,2)'",
    "pg_lsn": "'16/B374D848'",
    "inet": "'10.1.2.3/8'",
    "cidr": "'10.0.0.0/8'",
    "macaddr": "'08:00:2b:01:02:03'",
    "macaddr8": "'08:00:2b:01:02:03:04:05'",
    "regproc": "'now'",
    "regprocedure": "'now()'",
    "regoper": "0",
    "regoperator": "0",
    "regclass": "'pg_class'",
    "regtype": "'int4'",
    "regrole": "'postgres'",
    "regnamespace": "'public'",
    "regconfig": "0",
    "regdictionary": "0",
    "regcollation": "'\"C\"'",
    "int4range": "'[1,5)'",
    "int8range": "'(,10]'",
    "numrange": "'[1.5,2.5]'",
    "daterange": "'[2024-01-01,2024-02-01)'",
    "tsrange": "'[2024-01-01 00:00,)'",
    "tstzrange": "'empty'",
    "int4multirange": "'{[1,3), [5,7)}'",
    "int8multirange": "'{}'",
    "nummultirange": "'{[1.5,2.5]}'",
    "datemultirange": "'{[2024-01-01,2024-02-01)}'",
    "tsmultirange": "'{[2024-01-01 00:00,)}'",
    "tstzmultirange": "'{}'",
    "point": "'(1,2)'",
    "line": "'{1,2,3}'",
    "lseg": "'[(1,2),(3,4)]'",
    "box": "'(3,4),(1,2)'",
    "path": "'[(1,2),(3,4)]'",
    "polygon": "'((0,0),(1,0),(1,1))'",
    "circle": "'<(1,2),3>'",
}

ARROW_TYPES = {"timetz": "'12:00:00+05:30'", "cwt_mood": "'sad'"}

SHAPES = {
    "plain": ("{v}::{t}", {"arrow": "VARCHAR", "parquet": "VARCHAR"}),
    "list": ("[{v}::{t}, NULL]", {"arrow": "VARCHAR[]", "parquet": "VARCHAR[]"}),
    "sized": ("[{v}::{t}, NULL]::{t}[2]", {"arrow": "VARCHAR[2]", "parquet": "VARCHAR[]"}),
    "field": ("{{'a': {v}::{t}, 'b': 1}}", {"arrow": "STRUCT(a VARCHAR, b INTEGER)", "parquet": "STRUCT(a VARCHAR, b INTEGER)"}),
    "map": ("MAP {{'k': {v}::{t}}}", {"arrow": "MAP(VARCHAR, VARCHAR)", "parquet": "MAP(VARCHAR, VARCHAR)"}),
}

MEMBER = {"arrow": "UNION(n VARCHAR)", "parquet": "STRUCT(element1 UTINYINT, n VARCHAR)"}

t = Test("Arrow and Parquet files hold the text of a PostgreSQL type they have no type for, also inside lists, "
         "fixed-size arrays, records, maps and unions, and COPY FROM loads it back.")
t.control("substitution on")
t.statement("CREATE TYPE cwt_mood AS ENUM ('happy', 'sad')")
for name, value in {**TYPES, **ARROW_TYPES}.items():
    t.section(f"{name}.")
    columns = ", ".join(f"{expression.format(t=name, v=value)} AS {shape}" for shape, (expression, _) in SHAPES.items())
    t.statement(f"CREATE TABLE cwt AS SELECT {columns}")
    for fmt in ("arrow", "parquet") if name in TYPES else ("arrow",):
        path = f"${{__TEST_DIR__}}/cwt.{fmt}"
        t.statement(f"COPY cwt TO '{path}'")
        t.expect(f"SELECT {', '.join(f'typeof({shape}) AS {shape}' for shape in SHAPES)} FROM '{path}'",
                 list(SHAPES), [[written[fmt] for _, written in SHAPES.values()]])
        t.expect(f"SELECT f.plain = t.plain::TEXT AS plain, f.sized[1] = t.plain::TEXT AS sized, "
                 f"f.map['k'] = t.plain::TEXT AS map FROM '{path}' f, cwt t",
                 ["plain", "sized", "map"], [["t"] * 3])
        t.statement("CREATE TABLE cwt_back AS SELECT * FROM cwt LIMIT 0")
        t.statement(f"COPY cwt_back FROM '{path}'")
        t.expect(f"SELECT {', '.join(f'b.{shape}::TEXT = t.{shape}::TEXT AS {shape}' for shape in SHAPES)} "
                 f"FROM cwt_back b, cwt t", list(SHAPES), [["t"] * len(SHAPES)])
        t.statement("DROP TABLE cwt_back")
        path = f"${{__TEST_DIR__}}/cwt_member.{fmt}"
        t.statement(f"COPY (SELECT union_value(n := {value}::{name}) AS member) TO '{path}'")
        t.expect(f"SELECT typeof(member) AS member FROM '{path}'", ["member"], [[MEMBER[fmt]]])
    t.statement("DROP TABLE cwt")
t.statement("DROP TYPE cwt_mood")
t.write()
