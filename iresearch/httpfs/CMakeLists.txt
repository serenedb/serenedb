add_compile_definitions(OVERRIDE_ENCRYPTION_UTILS=1)
set_extension_version_sources(httpfs httpfs_extension.cpp)

build_extension_library(httpfs create_secret_functions.cpp crypto.cpp hffs.cpp
                        httpfs_extension.cpp)
target_link_libraries(httpfs_extension PRIVATE CURL::libcurl OpenSSL::SSL
                                               OpenSSL::Crypto)
add_subdirectory(http)
add_subdirectory(s3)
