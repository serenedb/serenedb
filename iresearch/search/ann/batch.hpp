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

#include <absl/functional/function_ref.h>

#include <cstdint>
#include <deque>
#include <span>
#include <vector>

#include "iresearch/formats/ann_entries.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/ann/collector.hpp"
#include "iresearch/search/bitset/storage.hpp"
#include "iresearch/search/filters/vector_options.hpp"

namespace irs::ann {

struct TokenRows {
  const AnnEntries& entries;
  const uint64_t* admitted;
};

inline bool Admitted(const uint64_t* words, uint32_t id) noexcept {
  constexpr auto kBits = detail::BitsetStorage::kBits;
  return CheckBit(words[id / kBits], id % kBits);
}

struct QueryBatch {
  std::span<const float> vectors;
  uint32_t d = 0;
  const TokenRows* tokens = nullptr;

  uint32_t Size() const noexcept {
    return static_cast<uint32_t>(vectors.size() / d);
  }

  std::span<const float> Query(uint32_t i) const noexcept {
    return vectors.subspan(size_t{i} * d, d);
  }
};

struct BatchCollectors {
  std::deque<SharedFloor> floors;
  std::vector<Collector> collectors;

  std::span<Collector> Reset(uint32_t count, uint32_t k, score_t seed);
};

uint32_t BatchRows(uint32_t d) noexcept;

void NormalizeQuery(std::span<const float> query,
                    std::span<float> out) noexcept;

inline bool HasIndex(const SegmentView& segment, field_id ann) {
  return segment.Hnsw(ann) || segment.Centroids(ann);
}

void SearchBatch(
  const SegmentView& segment, const PrepareContext& ctx,
  const VectorFilterOptions& opts, const QueryBatch& batch, uint32_t effort,
  std::span<Collector> collectors,
  absl::FunctionRef<bool(uint64_t scored, uint32_t record_size)> proceed =
    [](uint64_t, uint32_t) { return true; });

}  // namespace irs::ann
