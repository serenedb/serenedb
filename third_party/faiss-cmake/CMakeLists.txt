set(FAISS_OPT_LEVEL "dd")
set(FAISS_ENABLE_GPU ${SDB_IVF_BUILD_CUDA} CACHE BOOL "" FORCE)
set(FAISS_ENABLE_CUVS OFF CACHE BOOL "" FORCE)
set(FAISS_ENABLE_ROCM OFF CACHE BOOL "" FORCE)
set(FAISS_GPU_STATIC ON CACHE BOOL "" FORCE)
set(FAISS_ENABLE_PYTHON OFF CACHE BOOL "" FORCE)
set(FAISS_ENABLE_EXTRAS OFF CACHE BOOL "" FORCE)

add_subdirectory(${CMAKE_CURRENT_SOURCE_DIR}/../faiss faiss)

set_property(TARGET faiss PROPERTY INTERFACE_COMPILE_OPTIONS "")

target_link_libraries(faiss PUBLIC pcg)

if(SDB_IVF_BUILD_CUDA)
    target_include_directories(
        faiss_gpu_objs
        SYSTEM
        BEFORE
        PRIVATE
            "$<$<COMPILE_LANGUAGE:CUDA>:${SDB_CLANG_RESOURCE_DIR}/include/cuda_wrappers>"
    )
    target_include_directories(
        faiss_gpu_objs
        SYSTEM
        PRIVATE "${CUDAToolkit_LIBRARY_ROOT}/include/cccl"
    )
endif()
