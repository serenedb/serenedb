# fmt: off
from shell_harness import ShellTest, shell  # noqa: F401


def test_temp_directory(shell):
    test = (
        ShellTest(shell)
        .statement(".mode csv")
        .statement("CREATE SEQUENCE id_seq;")
        .statement("""
            CREATE TABLE my_table (
            id INTEGER DEFAULT nextval('id_seq'),
            a INTEGER
        );""")
        .statement("CREATE DATABASE s1;")
        .statement("CREATE TABLE s1.public.tbl AS FROM range(2000000);")
        .statement("INSERT INTO my_table (a) SELECT * FROM s1.public.tbl;")
        .statement("INSERT INTO my_table (a) SELECT * FROM s1.public.tbl;")
        .statement("INSERT INTO my_table (a) SELECT * FROM s1.public.tbl;")
        .statement("INSERT INTO my_table (a) SELECT * FROM s1.public.tbl;")
        .statement("INSERT INTO my_table (a) SELECT * FROM s1.public.tbl;")
        .statement("INSERT INTO my_table (a) SELECT * FROM s1.public.tbl;")
        .statement("INSERT INTO my_table (a) SELECT * FROM s1.public.tbl;")
        .statement("INSERT INTO my_table (a) SELECT * FROM s1.public.tbl;")
        .statement("INSERT INTO my_table (a) SELECT * FROM s1.public.tbl;")
        .statement("INSERT INTO my_table (a) SELECT * FROM s1.public.tbl;")
    )
    test = test.statement("select count(*) from my_table")
    result = test.run()
    result.check_stdout("20000000")

# fmt: on
