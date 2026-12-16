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

#include <absl/cleanup/cleanup.h>

#include <span>
#include <utility>

#include "iresearch/formats/column/norm_reader.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/scorers/score_function.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/query_memory.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

class ColumnArgsFetcher {
 public:
  explicit ColumnArgsFetcher(TrackedAllocator<> alloc)
    : _columns{alloc}, _index{alloc} {}

  const uint32_t* AddNorms(PlanMemory& memory, const SegmentView& segment,
                           field_id field) {
    auto [it, emplaced] = _index.try_emplace(field, nullptr);
    if (!emplaced) {
      return it->second;
    }
    absl::Cleanup forget = [&] { _index.erase(it); };
    auto reader = segment.Norms(memory, field);
    if (!reader) {
      std::move(forget).Cancel();
      return nullptr;
    }
    auto* norms = memory.Allocate<uint32_t>(kPostingBlock);
    _columns.emplace_back(std::move(reader), norms);
    std::move(forget).Cancel();
    it->second = norms;
    return norms;
  }

  void Clear() noexcept {
    _columns.clear();
    _index.clear();
  }

  void Fetch(const doc_id_t* docs, scores_size_t n) {
    SDB_ASSERT(n <= kPostingBlock);
    for (auto& entry : _columns) {
      entry.reader->Get(std::span<const doc_id_t>{docs, n},
                        std::span<uint32_t>{entry.norms, kPostingBlock});
    }
  }

  void FetchBlock(const doc_id_t* docs) {
    for (auto& entry : _columns) {
      entry.reader->GetScoreBlock(
        std::span<const doc_id_t, kScoreBlock>{docs, kScoreBlock},
        std::span<uint32_t, kScoreBlock>{entry.norms, kScoreBlock});
    }
  }

  void Hint(doc_id_t first, doc_id_t last) noexcept {
    for (auto& entry : _columns) {
      entry.reader->Hint(first, last);
    }
  }

  void FetchPostingBlock(const doc_id_t* docs, doc_id_t next_last) {
    for (auto& entry : _columns) {
      entry.reader->GetPostingBlock(
        std::span<const doc_id_t, kPostingBlock>{docs, kPostingBlock},
        std::span<uint32_t, kPostingBlock>{entry.norms, kPostingBlock},
        next_last);
    }
  }

  void Fetch(doc_id_t doc) {
    for (auto& entry : _columns) {
      entry.norms[0] = entry.reader->Get(doc);
    }
  }

 private:
  struct Entry {
    NormReader::ptr reader = nullptr;
    uint32_t* norms = nullptr;
  };

  TrackedVector<Entry> _columns;
  containers::TrackedFlatHashMap<field_id, uint32_t*> _index;
};

inline IRS_FORCE_INLINE void FetchAndScore(ColumnArgsFetcher& fetcher,
                                           const ScoreFunction& score,
                                           const doc_id_t* docs,
                                           score_t* scores, auto n) {
  fetcher.Fetch(docs, static_cast<scores_size_t>(n));
  score.Score(scores, static_cast<scores_size_t>(n));
}

inline IRS_FORCE_INLINE void FetchAndScoreBlock(ColumnArgsFetcher& fetcher,
                                                const ScoreFunction& score,
                                                const doc_id_t* docs,
                                                score_t* scores) {
  fetcher.FetchBlock(docs);
  score.ScoreBlock(scores);
}

inline IRS_FORCE_INLINE void FetchAndScorePostingBlock(
  ColumnArgsFetcher& fetcher, const ScoreFunction& score, const doc_id_t* docs,
  score_t* scores, doc_id_t next_last) {
  fetcher.FetchPostingBlock(docs, next_last);
  score.ScorePostingBlock(scores);
}

}  // namespace irs
