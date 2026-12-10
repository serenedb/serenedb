add_library(iceberg_catalog_rest_storage_authorization OBJECT
            google.cpp none.cpp oauth2.cpp sigv4.cpp)
target_link_libraries(iceberg_catalog_rest_storage_authorization
                      PRIVATE OpenSSL::Crypto)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES}
    $<TARGET_OBJECTS:iceberg_catalog_rest_storage_authorization>
    PARENT_SCOPE)
