include_directories(
  include
  ${CMAKE_SOURCE_DIR}/third_party/dbgen-cmake/include
  ${CMAKE_BINARY_DIR}/third_party/dbgen/include
)

add_library(dbgen OBJECT
  dbgen.cpp
  dbgen_gunk.cpp
  bm_utils.cpp
  build.cpp
  permute.cpp
  rnd.cpp
  rng64.cpp
  speed_seed.cpp
  text.cpp)
set(DBGEN_OBJECT_FILES
   ${DBGEN_OBJECT_FILES} $<TARGET_OBJECTS:dbgen>
   PARENT_SCOPE)

target_link_libraries(dbgen PRIVATE iresearch)
add_dependencies(dbgen server_codegen)
target_compile_options(dbgen PRIVATE -w)
target_compile_options(dbgen PRIVATE ${SDB_NO_COVERAGE_FLAGS})
