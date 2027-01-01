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

#pragma once

#include <cuda_runtime_api.h>

#include <cstdint>

namespace irs::cuda {

struct TreeBranch {
  uint32_t first;
  uint32_t count;
};

void DescendTree(const float* rows, uint32_t count, uint32_t d,
                 const float* centroids, uint32_t first_cluster,
                 const TreeBranch* branches, uint32_t* clusters,
                 cudaStream_t stream);

}  // namespace irs::cuda
