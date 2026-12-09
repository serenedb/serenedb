link_libraries(roaring::roaring roaring-headers roaring-headers-cpp)

add_subdirectory(catalog)
add_subdirectory(common)
add_subdirectory(core)
add_subdirectory(execution)
add_subdirectory(function)
add_subdirectory(maintenance)
add_subdirectory(planning)
add_subdirectory(rest_catalog)
add_subdirectory(storage)

build_extension_library(
  iceberg ${ALL_OBJECT_FILES} iceberg_attach.cpp iceberg_extension.cpp
  iceberg_logging.cpp iceberg_options.cpp)
target_link_libraries(iceberg_extension PRIVATE OpenSSL::Crypto)
