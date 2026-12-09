////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/formats/ivf/cuda/kernels/gather.hpp"

#include <cstddef>

namespace irs::cuda {
namespace {

constexpr int kGatherThreads = 256;

__global__ void GatherRowsKernel(const float* __restrict__ rows,
                                 const uint32_t* __restrict__ order, int32_t d,
                                 float* __restrict__ out) {
  const float* in = rows + static_cast<size_t>(order[blockIdx.x]) * d;
  float* row = out + static_cast<size_t>(blockIdx.x) * d;
  for (int32_t i = threadIdx.x; i < d; i += blockDim.x) {
    row[i] = in[i];
  }
}

}  // namespace

void GatherRows(const float* rows, const uint32_t* order, int32_t count,
                int32_t d, float* out, cudaStream_t stream) {
  GatherRowsKernel<<<count, kGatherThreads, 0, stream>>>(rows, order, d, out);
}

}  // namespace irs::cuda
