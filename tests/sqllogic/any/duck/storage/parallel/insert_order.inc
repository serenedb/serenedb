# Both windows must follow the input range after two parallel writes.
query rowsort
SELECT * FROM integers2 LIMIT 5
----
0
1
2
3
4

query rowsort
SELECT * FROM integers2 LIMIT 5 OFFSET 777778
----
777778
777779
777780
777781
777782
