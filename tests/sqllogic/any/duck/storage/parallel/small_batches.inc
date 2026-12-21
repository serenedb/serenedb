# Both suites use the same Parquet row groups, predicates and aggregate checks.
statement ok
COPY (FROM range(1000000) tbl(i)) TO '${__TEST_DIR__}/small_batches.parquet' (ROW_GROUP_SIZE ${row_group_size})

statement ok
drop view if exists v2;

statement ok
drop view if exists v3;

statement ok
CREATE VIEW v1 AS SELECT * FROM '${__TEST_DIR__}/small_batches.parquet'

statement ok
CREATE VIEW v2 AS FROM v1 WHERE (i//10000)%2=0;

statement ok
CREATE VIEW v3 AS FROM v1 WHERE (i//10000)%2=0 OR (i>200000 AND i < 400000) OR (i>600000 AND i < 800000);

query
CREATE TABLE integers AS FROM v1;
----

query
SELECT SUM(i), MIN(i), MAX(i), COUNT(i), COUNT(*) FROM v1
----
499999500000	0	999999	1000000	1000000

query
SELECT SUM(i), MIN(i), MAX(i), COUNT(i), COUNT(*) FROM integers
----
499999500000	0	999999	1000000	1000000

query
SELECT * FROM (select i, lag(i) over () from v1) t(i, lag) WHERE i <= lag
----

query rowsort
SELECT * FROM v1 LIMIT 5 OFFSET 99998
----
100000
100001
100002
99998
99999

# now do the same, but filter out half of the values
query
CREATE TABLE integers2 AS FROM v2;
----

query
SELECT SUM(i), MIN(i), MAX(i), COUNT(i), COUNT(*) FROM v2;
----
247499750000	0	989999	500000	500000

query
SELECT SUM(i), MIN(i), MAX(i), COUNT(i), COUNT(*) FROM integers2
----
247499750000	0	989999	500000	500000

query
SELECT * FROM (select i, lag(i) over () from v2) t(i, lag) WHERE i <= lag
----

query rowsort
SELECT * FROM v2 LIMIT 5 OFFSET 99998
----
189998
189999
200000
200001
200002

# do it again, but this time only filter out SOME small batches
query
CREATE TABLE integers3 AS FROM v3
----

query rowsort full_match3
SELECT SUM(i), MIN(i), MAX(i), COUNT(i), COUNT(*) FROM v3
----

query rowsort full_match3
SELECT SUM(i), MIN(i), MAX(i), COUNT(i), COUNT(*) FROM integers3
----

query rowsort
SELECT * FROM v3 LIMIT 5 OFFSET 9999
----
20000
20001
20002
20003
9999
