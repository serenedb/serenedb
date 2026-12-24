add_library_unity(
  duckdb_sort
  OBJECT
  clustered_sort.cpp
  full_sort.cpp
  hash_grouping.cpp
  hashed_sort.cpp
  natural_sort.cpp
  partition_key_tracker.cpp
  partitioned_sort.cpp
  presorted_merge.cpp
  row_order_check.cpp
  row_sort.cpp
  scalar_sort_key.cpp
  sort.cpp
  sort_key_boundary.cpp
  sort_strategy.cpp
  sorted_run.cpp
  sorted_run_merger.cpp)

set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_sort>
    PARENT_SCOPE)
