if(NOT CMAKE_SYSTEM_NAME STREQUAL "Linux")
    message(FATAL_ERROR "SDB_IVF_BUILD_CUDA requires Linux")
endif()

if(SDB_STATIC)
    message(
        FATAL_ERROR
        "SDB_IVF_BUILD_CUDA needs SDB_STATIC=Off: the CUDA driver is loaded with dlopen"
    )
endif()

find_package(CUDAToolkit 13.5 REQUIRED)

if(NOT DEFINED CMAKE_CUDA_ARCHITECTURES)
    message(
        FATAL_ERROR
        "SDB_IVF_BUILD_CUDA needs CMAKE_CUDA_ARCHITECTURES, e.g. 86 for A10"
    )
endif()

set(CMAKE_CUDA_COMPILER "${CMAKE_CXX_COMPILER}")
set(CMAKE_CUDA_STANDARD 26)
set(CMAKE_CUDA_STANDARD_REQUIRED ON)
set(CMAKE_CUDA_EXTENSIONS OFF)
set(CMAKE_CUDA_VISIBILITY_PRESET hidden)

execute_process(
    COMMAND ${CMAKE_CXX_COMPILER} -print-resource-dir
    OUTPUT_VARIABLE SDB_CLANG_RESOURCE_DIR
    OUTPUT_STRIP_TRAILING_WHITESPACE
)

string(
    APPEND CMAKE_CUDA_FLAGS
    " --cuda-path=${CUDAToolkit_LIBRARY_ROOT}"
    " --no-offload-new-driver"
    " -D_ALLOW_UNSUPPORTED_LIBCPP"
)

set(sdb_cuda_flags "${CMAKE_CUDA_FLAGS}")

foreach(arch IN LISTS CMAKE_CUDA_ARCHITECTURES)
    string(REGEX REPLACE "-.*$" "" arch "${arch}")
    string(APPEND CMAKE_CUDA_FLAGS " --offload-arch=sm_${arch}")
endforeach()

set(sdb_cuda_check_includes
    "${SDB_CLANG_RESOURCE_DIR}/include/cuda_wrappers"
    "${CMAKE_BINARY_DIR}/third_party/llvm-project/runtimes/include/c++/v1"
    "${CMAKE_SOURCE_DIR}/third_party/llvm-project/libcxx/include"
)

string(APPEND CMAKE_CUDA_FLAGS " ${CMAKE_EXE_LINKER_FLAGS} -nostdinc++")

foreach(dir IN LISTS sdb_cuda_check_includes)
    string(APPEND CMAKE_CUDA_FLAGS " -isystem ${dir}")
endforeach()

enable_language(CUDA)
separate_arguments(sdb_cuda_host_flags NATIVE_COMMAND "${CMAKE_CXX_FLAGS}")
list(TRANSFORM sdb_cuda_host_flags PREPEND "-Xarch_host ")
list(JOIN sdb_cuda_host_flags " " sdb_cuda_host_flags)
set(CMAKE_CUDA_FLAGS
    "${sdb_cuda_flags} ${sdb_cuda_host_flags} -Wno-unknown-cuda-version"
)

foreach(config DEBUG RELWITHDEBINFO RELEASE)
    string(
        REGEX REPLACE "(-glldb|-gsplit-dwarf)"
        "-Xarch_host \\1"
        CMAKE_CUDA_FLAGS_${config}
        "${CMAKE_CXX_FLAGS_${config}}"
    )
endforeach()

list(
    REMOVE_ITEM CMAKE_CUDA_IMPLICIT_INCLUDE_DIRECTORIES
    ${sdb_cuda_check_includes}
)
