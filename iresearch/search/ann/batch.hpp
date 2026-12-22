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

#include <cstdint>
#include <deque>
#include <span>
#include <vector>

#include "iresearch/formats/ann_entries.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/ann/collector.hpp"
#include "iresearch/search/detail/lazy_bitset.hpp"
#include "iresearch/search/detail/vector_filter_options.hpp"

namespace irs::ann {

struct TokenRows {
  const AnnEntries& entries;
  detail::LazyBitset* admitted;

  bool Matches(uint32_t token) const {
    if (!admitted) {
      return true;
    }
    for (const auto doc : entries.RowsOf(token)) {
      if (admitted->Contains(doc)) {
        return true;
      }
    }
    return false;
  }
};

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

const AnnEntries* Entries(const SegmentView& segment, field_id ann,
                          field_id column);

void SearchBatch(const SegmentView& segment, const PrepareContext& ctx,
                 const VectorFilterOptions& opts, const QueryBatch& batch,
                 uint32_t effort, std::span<Collector> collectors);

}  // namespace irs::ann
