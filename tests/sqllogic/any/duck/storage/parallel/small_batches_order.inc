# Compare table order with the Parquet view checks for all three filters.
query
SELECT * FROM (select i, lag(i) over () from integers) t(i, lag) WHERE i <= lag
----

query rowsort
SELECT * FROM integers LIMIT 5 OFFSET 99998
----
100000
100001
100002
99998
99999

query
SELECT * FROM (select i, lag(i) over () from integers2) t(i, lag) WHERE i <= lag
----

query rowsort
SELECT * FROM integers2 LIMIT 5 OFFSET 99998
----
189998
189999
200000
200001
200002

query rowsort
SELECT * FROM integers3 LIMIT 5 OFFSET 9999
----
20000
20001
20002
20003
9999
