add_library(shapelib STATIC shpopen.c dbfopen.c shptree.c sbnsearch.c)
target_include_directories(shapelib PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
