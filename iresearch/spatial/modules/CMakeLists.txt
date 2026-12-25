add_subdirectory(main)
add_subdirectory(geodesic)
add_subdirectory(boost)
add_subdirectory(osm)
add_subdirectory(shapefile)
add_subdirectory(mvt)
add_subdirectory(wkb)

set(EXTENSION_SOURCES
    ${EXTENSION_SOURCES}
    PARENT_SCOPE)
