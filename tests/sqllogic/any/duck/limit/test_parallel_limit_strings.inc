query rowsort
SELECT k FROM integers LIMIT 5
----
quackquack0
quackquack1
quackquack2
quackquack3
quackquack4

query rowsort
SELECT k FROM integers WHERE i>1978321 OR i=334 LIMIT 5
----
quackquack1978322
quackquack1978323
quackquack1978324
quackquack1978325
quackquack334

query rowsort
SELECT k FROM integers WHERE i>1978321 LIMIT 5
----
quackquack1978322
quackquack1978323
quackquack1978324
quackquack1978325
quackquack1978326

query rowsort
SELECT k FROM integers WHERE i>4978321 LIMIT 5
----
quackquack4978322
quackquack4978323
quackquack4978324
quackquack4978325
quackquack4978326

# large offset
query rowsort
SELECT k FROM integers WHERE i>4978321 LIMIT 5 OFFSET 100000;
----
quackquack5078322
quackquack5078323
quackquack5078324
quackquack5078325
quackquack5078326

query rowsort
SELECT k FROM integers WHERE i>4978321 LIMIT 5 OFFSET 1000000;
----
quackquack5978322
quackquack5978323
quackquack5978324
quackquack5978325
quackquack5978326

query rowsort
(SELECT k FROM integers WHERE i>1978321 LIMIT 5) UNION ALL (SELECT k FROM integers WHERE i>4978321 LIMIT 5)
----
quackquack1978322
quackquack1978323
quackquack1978324
quackquack1978325
quackquack1978326
quackquack4978322
quackquack4978323
quackquack4978324
quackquack4978325
quackquack4978326
