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

#include "iresearch/formats/ivf/cuda/kernels/descend_tree.hpp"

#include <cstddef>

namespace irs::cuda {
namespace {

constexpr uint32_t kWarpSize = 32;
constexpr uint32_t kRowsPerBlock = 8;
constexpr uint32_t kFullMask = 0xFFFFFFFFU;

__device__ float WarpDot(const float* a, const float* b, uint32_t d,
                         uint32_t lane) {
  float sum = 0.f;
  for (uint32_t i = lane; i < d; i += kWarpSize) {
    sum += a[i] * b[i];
  }
  for (uint32_t offset = kWarpSize / 2; offset > 0; offset /= 2) {
    sum += __shfl_down_sync(kFullMask, sum, offset);
  }
  return __shfl_sync(kFullMask, sum, 0);
}

__global__ void DescendTreeKernel(const float* __restrict__ rows,
                                  uint32_t count, uint32_t d,
                                  const float* __restrict__ centroids,
                                  uint32_t first_cluster,
                                  const TreeBranch* __restrict__ branches,
                                  uint32_t* __restrict__ clusters) {
  const uint32_t lane = threadIdx.x % kWarpSize;
  const uint32_t row = blockIdx.x * kRowsPerBlock + threadIdx.x / kWarpSize;
  if (row >= count) {
    return;
  }
  const float* values = rows + size_t{row} * d;
  const uint32_t root = clusters[row];
  uint32_t cluster = root;
  for (TreeBranch branch = branches[root]; branch.count != 0;
       branch = branches[cluster]) {
    const float* centroid =
      centroids + size_t{branch.first - first_cluster} * d;
    float best = -__builtin_huge_valf();
    cluster = branch.first;
    for (uint32_t c = 0; c < branch.count; ++c, centroid += d) {
      const float score = WarpDot(values, centroid, d, lane);
      if (score > best) {
        best = score;
        cluster = branch.first + c;
      }
    }
  }
  if (lane == 0 && cluster != root) {
    clusters[row] = cluster;
  }
}

}  // namespace

////////////////////////////////////////////////////////////////////////////////

void DescendTree(const float* rows, uint32_t count, uint32_t d,
                 const float* centroids, uint32_t first_cluster,
                 const TreeBranch* branches, uint32_t* clusters,
                 cudaStream_t stream) {
  const uint32_t blocks = (count + kRowsPerBlock - 1) / kRowsPerBlock;
  DescendTreeKernel<<<blocks, kRowsPerBlock * kWarpSize, 0, stream>>>(
    rows, count, d, centroids, first_cluster, branches, clusters);
}

}  // namespace irs::cuda
