cmake_minimum_required(VERSION 3.28)
project(iresearch_library_example CXX)

find_package(iresearch REQUIRED)

add_executable(iresearch_library_example main.cpp)
target_link_libraries(iresearch_library_example PRIVATE iresearch::iresearch)
