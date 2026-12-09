set_extension_version_sources(core_functions core_functions_extension.cpp)

add_subdirectory(aggregate)
add_subdirectory(scalar)

set(CORE_FUNCTION_FILES ${CORE_FUNCTION_FILES} core_functions_extension.cpp
                        function_list.cpp lambda_functions.cpp)

build_extension_library(core_functions ${CORE_FUNCTION_FILES})
