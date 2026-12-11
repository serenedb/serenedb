add_compile_definitions(OVERRIDE_ENCRYPTION_UTILS=1)

build_extension_library(
  httpfs
  crypto.cpp
  extension.cpp
  file_system.cpp
  glob.cpp
  http_file_system.cpp
  secrets.cpp
  settings.cpp
  store.cpp
  upload.cpp
)
target_link_libraries(httpfs_extension PRIVATE OpenSSL::SSL OpenSSL::Crypto)
add_subdirectory(azure)
add_subdirectory(s3)
