# The null rows must keep their original positions in both windows.
query rowsort
SELECT * FROM integers2 LIMIT 5
----
1
3
NULL
NULL
NULL

query rowsort
SELECT * FROM integers2 LIMIT 5 OFFSET 777778
----
777779
777781
NULL
NULL
NULL
