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

#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

#include "iresearch/formats/ivf/centroids.hpp"
#include "iresearch/formats/ivf/cuda/flat_search.hpp"
#include "iresearch/formats/ivf/cuda/kernels/descend_tree.hpp"
#include "iresearch/formats/ivf/cuda/runtime.hpp"

namespace irs::cuda {

class TreeSearch {
 public:
  TreeSearch(std::span<const CentroidsBuilder::Node> nodes, uint32_t d);

  void Assign(const float* rows, size_t n, float* cached,
              std::vector<uint32_t>& out);

 private:
  void LoadBranches(std::span<const CentroidsBuilder::Node> nodes);

  uint32_t _d;
  uint32_t _root_size;
  Context _context;
  FlatSearch _root;
  DeviceBuffer<float> _centroids;
  DeviceBuffer<TreeBranch> _branches;
  GrowingBuffer<float> _rows;
};

}  // namespace irs::cuda
