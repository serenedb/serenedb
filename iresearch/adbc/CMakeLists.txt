build_extension_library(adbc_scanner adbc_extension.cpp adbc_driver.cpp)
target_include_directories(
    adbc_scanner_extension
    SYSTEM
    PUBLIC ${CMAKE_SOURCE_DIR}/third_party/adbc
)
