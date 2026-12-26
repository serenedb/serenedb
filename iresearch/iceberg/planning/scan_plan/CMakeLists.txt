add_library(
  iceberg_planning_scan_plan OBJECT
  iceberg_client_scan_plan_provider.cpp
  iceberg_expression.cpp
  iceberg_scan_plan_provider.cpp
  iceberg_scan_planning.cpp
  iceberg_manifest_store.cpp
  iceberg_scan_plan_state.cpp
  iceberg_scan_planner.cpp
  iceberg_scan_statistics.cpp
  iceberg_server_scan_plan_provider.cpp)
target_compile_options(iceberg_planning_scan_plan
                       PRIVATE -Wno-thread-safety-analysis)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_planning_scan_plan>
    PARENT_SCOPE)
