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
#include <span>
#include <vector>

#include "iresearch/formats/ann_entries.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/ann/batch.hpp"
#include "iresearch/search/bitset/lazy.hpp"
#include "iresearch/search/filters/vector_options.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::ann {

struct MaxSimBound {
  doc_id_t doc;
  score_t upper;
  bool exact;
};

std::vector<doc_id_t> NullVectors(const AnnEntries& entries,
                                  std::span<const doc_id_t> docs,
                                  const score_t* scores);

class MaxSimCandidates {
 public:
  void Search(uint32_t d, const SegmentView& segment, const PrepareContext& ctx,
              const VectorFilterOptions& opts, uint32_t effort,
              std::span<const float> vectors,
              std::span<const uint32_t> group_ends);

  std::span<const MaxSimBound> Group(size_t group) const noexcept {
    return std::span<const MaxSimBound>{_bounds}.subspan(
      _group_first[group], _group_first[group + 1] - _group_first[group]);
  }

  std::span<const doc_id_t> NullVectors() const noexcept {
    return _null_vectors;
  }

 private:
  struct Reached {
    score_t excess = 0;
    uint32_t found = 0;
    uint32_t incomplete = 0;
  };

  void ScoreRows(uint32_t d, const SegmentView& segment,
                 const AnnEntries& entries, detail::LazyBitset& admitted,
                 size_t rows, std::span<const float> vectors,
                 std::span<const uint32_t> group_ends);

  BatchCollectors _tokens;
  irs::containers::FlatHashMap<doc_id_t, score_t> _best;
  irs::containers::FlatHashMap<doc_id_t, Reached> _reached;
  irs::ScratchVector<MaxSimBound> _bounds;
  std::vector<size_t> _group_first;
  std::vector<doc_id_t> _null_vectors;
};

}  // namespace irs::ann
