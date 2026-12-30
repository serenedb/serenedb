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

#include "iresearch/formats/ivf/cuda/tree_search.hpp"

#include <absl/cleanup/cleanup.h>

#include <utility>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"

namespace irs::cuda {

TreeSearch::TreeSearch(std::span<const CentroidsBuilder::Node> nodes,
                       uint32_t d)
  : _d{d},
    _root_size{static_cast<uint32_t>(nodes[0].Rows(d))},
    _context{CUBLAS_DEFAULT_MATH},
    _root{_context, d} {
  _root.LoadCentroids(nodes[0].centroids.data(), _root_size);
  if (nodes.size() > 1) {
    LoadBranches(nodes);
  }
}

void TreeSearch::Assign(const float* rows, size_t n, float* cached,
                        std::vector<uint32_t>& out) {
  absl::Cleanup wait = [&] noexcept {
    cudaStreamSynchronize(_context.Stream());
  };
  float* batch = cached ? cached : _rows.Reserve(n * _d, "allocating vectors");
  CheckCuda(cudaMemcpyAsync(batch, rows, n * _d * sizeof(float),
                            cudaMemcpyHostToDevice, _context.Stream()),
            "uploading vectors");
  uint32_t* clusters = _root.AssignOnDevice(batch, n);
  if (_branches) {
    DescendTree(batch, static_cast<uint32_t>(n), _d, _centroids.get(),
                _root_size, _branches.get(), clusters, _context.Stream());
    CheckCuda(cudaGetLastError(), "descending the centroid tree");
  }
  out.resize(n);
  CheckCuda(cudaMemcpyAsync(out.data(), clusters, n * sizeof(uint32_t),
                            cudaMemcpyDeviceToHost, _context.Stream()),
            "downloading clusters");
  SDB_IF_FAILURE("irs::cuda::TreeSearch::Assign") {
    throw CudaException{"assigning vectors: intentional debug error"};
  }
  std::move(wait).Cancel();
  _context.Synchronize("assigning vectors");
}

////////////////////////////////////////////////////////////////////////////////

void TreeSearch::LoadBranches(std::span<const CentroidsBuilder::Node> nodes) {
  std::vector<uint32_t> first(nodes.size());
  uint32_t clusters = 0;
  for (size_t j = 0; j < nodes.size(); ++j) {
    first[j] = clusters;
    clusters += static_cast<uint32_t>(nodes[j].Rows(_d));
  }
  std::vector<TreeBranch> branches;
  branches.reserve(clusters);
  for (const auto& node : nodes) {
    for (const size_t child : node.children) {
      branches.emplace_back(
        first[child],
        child == 0 ? 0 : static_cast<uint32_t>(nodes[child].Rows(_d)));
    }
  }
  SDB_ASSERT(branches.size() == clusters);
  _centroids = AllocateDevice<float>(size_t{clusters - _root_size} * _d,
                                     "allocating the centroid tree");
  _branches =
    AllocateDevice<TreeBranch>(clusters, "allocating the centroid tree");
  for (size_t j = 1; j < nodes.size(); ++j) {
    CheckCuda(
      cudaMemcpyAsync(_centroids.get() + size_t{first[j] - _root_size} * _d,
                      nodes[j].centroids.data(),
                      nodes[j].centroids.size() * sizeof(float),
                      cudaMemcpyHostToDevice, _context.Stream()),
      "uploading the centroid tree");
  }
  CheckCuda(cudaMemcpyAsync(_branches.get(), branches.data(),
                            branches.size() * sizeof(TreeBranch),
                            cudaMemcpyHostToDevice, _context.Stream()),
            "uploading the centroid tree");
  _context.Synchronize("uploading the centroid tree");
}

}  // namespace irs::cuda
