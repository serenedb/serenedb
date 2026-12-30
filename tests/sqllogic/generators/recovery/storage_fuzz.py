from sqllogic_gen import Test

t = Test("A failed WAL append rolls back a bulk insert. Recovery keeps the "
         "last committed checksum through writes, updates, deletes, table "
         "replacement and checkpoints.",
         seed=2988)
COUNT = "SELECT count(*) AS n FROM t;"
CHECKSUM = "SELECT count(*) AS n, bit_xor(hash(i)) AS checksum FROM t"
LARGE = 1_000_000


def restart():
    t.statement("SET GLOBAL sdb_faults = 'crash_on_packet';")
    t.error("SELECT 1;", "^connection closed$")
    t.statement("SELECT 1;", kind="statement ok retry $RETRY_ATTEMPTS "
                "backoff $BACKOFF_DURATION")


def insert(offset, count):
    t.statement(f"INSERT INTO t SELECT * FROM range({offset}, {offset + count});")


def fail_insert(offset):
    t.statement("SET GLOBAL sdb_faults = 'catalog_append_fails';")
    t.statement("BEGIN;")
    insert(offset, LARGE)
    t.error("COMMIT;", "^db error: ERROR: catalog WAL: could not append "
            "the transaction$")
    t.statement("SET GLOBAL sdb_faults = '-catalog_append_fails';")


def check():
    t.expect(f"SELECT count(*) AS mismatches FROM ({CHECKSUM} EXCEPT "
             "SELECT * FROM committed) AS difference;", ["mismatches"], [[0]])


t.control("substitution on")
t.statement("CREATE TABLE t(i INTEGER);")
insert(0, 1000)
insert(0, LARGE)
t.expect(COUNT, ["n"], [[1001000]])
fail_insert(0)
t.expect(COUNT, ["n"], [[1001000]])
restart()
t.expect(COUNT, ["n"], [[1001000]])

offset = 0
checkpoint = False
actions = [t.rng.randrange(100) for _ in range(60)]
for step, action in enumerate(actions):
    if step in (0, 30):
        t.statement("CREATE OR REPLACE TABLE t(i INTEGER);")
        t.statement(f"CREATE OR REPLACE TABLE committed AS {CHECKSUM};")
        restart()
        check()
    if action <= 10:
        checkpoint = not checkpoint
    elif action <= 50:
        count = LARGE if action <= 30 else 100
        insert(offset, count)
        offset += count
    elif action <= 85 and offset:
        begin = t.rng.randrange(offset)
        end = begin + t.rng.randrange(offset - begin)
        command = "UPDATE t SET i = i * 2" if action <= 70 else "DELETE FROM t"
        t.statement(f"{command} WHERE i > {begin} AND i < {end};")
    else:
        fail_insert(offset)
        check()
        restart()
        check()
        continue

    t.statement(f"CREATE OR REPLACE TABLE committed AS {CHECKSUM};")
    if checkpoint:
        t.statement("CHECKPOINT;")
    if action <= 10 or step % 5 == 4:
        restart()
        check()

t.write()
