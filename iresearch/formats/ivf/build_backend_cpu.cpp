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

#include "iresearch/formats/ivf/build_backend_cpu.hpp"

#include <faiss/IndexFlat.h>

#include "iresearch/formats/ivf/clustering.hpp"

namespace irs {

void CpuIvfBuildBackend::TrainKMeans(faiss::Clustering& clustering, size_t n,
                                     const float* rows) {
  const auto d = static_cast<faiss::idx_t>(clustering.d);
  if (clustering.spherical) {
    faiss::IndexFlatIP index{d};
    clustering.train(static_cast<faiss::idx_t>(n), rows, index);
  } else {
    faiss::IndexFlatL2 index{d};
    clustering.train(static_cast<faiss::idx_t>(n), rows, index);
  }
}

void CpuIvfBuildBackend::FindNearestCentroids(VectorMetric metric,
                                              std::span<const float> centroids,
                                              size_t d,
                                              std::span<const float> rows,
                                              std::vector<uint32_t>& out) {
  out.clear();
  AssignNearestRows(metric, rows.data(), rows.size() / d, centroids.data(),
                    static_cast<uint32_t>(centroids.size() / d),
                    static_cast<uint32_t>(d), out);
}

}  // namespace irs
