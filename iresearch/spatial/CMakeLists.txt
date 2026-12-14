add_compile_definitions(DUCKDB_SPATIAL_EXTENSION=1 SPATIAL_USE_BOOST=1)

add_subdirectory(util)
add_subdirectory(modules)
add_subdirectory(geometry)
add_subdirectory(operators)
add_subdirectory(sgl)

build_extension_library(spatial ${EXTENSION_SOURCES} spatial_extension.cpp
                        spatial_types.cpp spatial_settings.cpp)
target_link_libraries(spatial_extension PRIVATE boost_boost geographiclib
                                                shapelib)
