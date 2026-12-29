if(SDB_STATIC)
    message(
        FATAL_ERROR
        "SDB_IVF_BUILD_CUDA needs SDB_STATIC=Off: the CUDA driver is loaded with dlopen"
    )
endif()

find_package(CUDAToolkit 13.5 REQUIRED)

set(SDB_CUDA_FLAGS
    -xcuda
    --cuda-path=${CUDAToolkit_LIBRARY_ROOT}
    # Turing, the oldest architecture CUDA 13.5 supports
    --offload-arch=sm_75
    # newer GPUs run the PTX: their driver compiles it
    --cuda-include-ptx=all
    # undoes our -falign-loops=64: ptxas rejects its .p2align
    -falign-loops=0
    # undoes -faddrsig of LTO builds: ptxas rejects its .addrsig
    -fno-addrsig
    # Clang 23 knows CUDA only up to 13.2
    -Wno-unknown-cuda-version
    # GPU code supports neither -glldb nor -gsplit-dwarf
    -Wno-unsupported-target-opt
)
