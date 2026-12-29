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

#include <absl/algorithm/container.h>
#include <absl/random/distributions.h>
#include <absl/random/internal/pcg_engine.h>

#include <algorithm>
#include <limits>
#include <span>
#include <vector>

#include "iresearch/formats/ivf/centroids.hpp"
#include "iresearch/formats/ivf/clustering.hpp"

namespace tests {

class MemoryCentroidsSource final : public irs::CentroidsSource {
 public:
  MemoryCentroidsSource(std::span<const float> rows, uint32_t d, bool normalize)
    : _rows{rows}, _d{d}, _normalize{normalize} {}

  void Scan(std::span<const irs::TrainingRange> ranges, ScanSink sink) final {
    std::vector<irs::doc_id_t> docs;
    std::vector<float> rows;
    for (const auto [first, count] : ranges) {
      for (size_t pos = first; pos < first + count; pos += kBatch) {
        const size_t m = std::min(kBatch, first + count - pos);
        docs.resize(m);
        absl::c_iota(docs, static_cast<irs::doc_id_t>(pos));
        const auto batch = _rows.subspan(pos * _d, m * _d);
        if (_normalize) {
          rows.assign_range(batch);
          Normalize(rows);
          sink(docs, rows);
        } else {
          sink(docs, batch);
        }
      }
    }
  }

  void Gather(std::span<const irs::doc_id_t> docs,
              std::span<float> rows) final {
    for (size_t i = 0; i < docs.size(); ++i) {
      const size_t row = docs[i];
      std::copy_n(_rows.begin() + row * _d, _d, rows.begin() + i * _d);
    }
    Normalize(rows);
  }

  size_t Sample(std::span<float> rows) final {
    const size_t n = _rows.size() / _d;
    const size_t m = std::min(n, rows.size() / _d);
    std::vector<size_t> pick(n);
    absl::c_iota(pick, size_t{0});
    absl::random_internal::pcg32_oneseq_engine rng{kSeed};
    for (size_t i = 0; i < m; ++i) {
      std::swap(pick[i], pick[absl::Uniform<size_t>(rng, i, n)]);
    }
    absl::c_sort(std::span{pick}.first(m));
    for (size_t i = 0; i < m; ++i) {
      std::copy_n(_rows.begin() + pick[i] * _d, _d, rows.begin() + i * _d);
    }
    Normalize(rows.first(m * _d));
    return m;
  }

 private:
  static constexpr size_t kBatch = 2048;
  static constexpr uint64_t kSeed = 42;

  void Normalize(std::span<float> rows) const {
    if (_normalize) {
      irs::NormalizeRows(rows.data(), rows.size() / _d, _d);
    }
  }

  std::span<const float> _rows;
  uint32_t _d;
  bool _normalize;
};

struct BuiltCentroids {
  irs::CentroidsBuilder builder;
  std::vector<size_t> cluster;
  size_t max_cell = 0;
};

inline BuiltCentroids BuildCentroids(irs::CentroidsSource& source, size_t n,
                                     uint32_t d, irs::VectorMetric metric,
                                     const irs::CentroidsBuildParams& params,
                                     duckdb::BufferManager* buffers) {
  struct Leaf {
    irs::CentroidsLeafRows rows;
    std::vector<irs::doc_id_t> docs;
  };
  std::vector<Leaf> leaves;
  BuiltCentroids built;
  built.builder = irs::CentroidsBuilder::Create(
    source, n, metric, d, params, buffers,
    [&](const irs::CentroidsBuilder&, std::span<const float>,
        std::span<const irs::doc_id_t> docs,
        std::span<const irs::CentroidsLeafRows> cell) {
      built.max_cell = std::max(built.max_cell, docs.size());
      for (const auto& leaf : cell) {
        leaves.push_back(
          {.rows = leaf,
           .docs = {
             docs.begin() + static_cast<ptrdiff_t>(leaf.first),
             docs.begin() + static_cast<ptrdiff_t>(leaf.first + leaf.count)}});
      }
    });
  built.cluster.assign(n, std::numeric_limits<size_t>::max());
  for (const auto& leaf : leaves) {
    const size_t id = built.builder.ClusterId(leaf.rows.node, leaf.rows.slot);
    for (const auto doc : leaf.docs) {
      built.cluster[doc] = id;
    }
  }
  return built;
}

inline BuiltCentroids BuildCentroids(std::span<const float> rows, uint32_t d,
                                     irs::VectorMetric metric,
                                     const irs::CentroidsBuildParams& params) {
  MemoryCentroidsSource source{rows, d, metric == irs::VectorMetric::Cosine};
  return BuildCentroids(source, rows.size() / d, d, metric, params, nullptr);
}

}  // namespace tests
