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

#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/formats/column/norm_reader.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/scorers/score_args.hpp"
#include "iresearch/search/scorers/score_function.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace irs {

class NormColumn {
 public:
  explicit NormColumn(NormReader::ptr reader) noexcept
    : _reader{std::move(reader)} {}

  NormColumn(NormColumn&&) = delete;
  NormColumn& operator=(NormColumn&&) = delete;

  const uint32_t* Values() const noexcept { return _norms; }

  void Fetch(const doc_id_t* docs, scores_size_t n) {
    SDB_ASSERT(n <= kPostingBlock);
    _reader->Get(std::span<const doc_id_t>{docs, n},
                 std::span<uint32_t>{_norms, kPostingBlock});
  }

  void FetchBlock(const doc_id_t* docs) {
    _reader->GetScoreBlock(
      std::span<const doc_id_t, kScoreBlock>{docs, kScoreBlock},
      std::span<uint32_t, kScoreBlock>{_norms, kScoreBlock});
  }

  void FetchPostingBlock(const doc_id_t* docs, doc_id_t next_last,
                         PostingBits bits) {
    _reader->GetPostingBlock(
      std::span<const doc_id_t, kPostingBlock>{docs, kPostingBlock},
      PostingNorms{_norms}, next_last, bits);
  }

  void Fetch(doc_id_t doc) { _norms[0] = _reader->Get(doc); }

  void Hint(doc_id_t first, doc_id_t last) noexcept {
    _reader->Hint(first, last);
  }

 private:
  NormReader::ptr _reader;
  uint32_t _norms[PostingNorms::extent];
};

class ColumnArgsFetcher {
 public:
  const uint32_t* AddNorms(const SegmentView& segment, field_id field) {
    const auto [it, added] = _index.try_emplace(field, nullptr);
    if (added) {
      if (auto reader = segment.Norms(field)) {
        it->second =
          _columns.emplace_back(std::make_unique<NormColumn>(std::move(reader)))
            .get();
      }
    }
    return it->second ? it->second->Values() : nullptr;
  }

  NormColumn* Find(field_id field) const noexcept {
    const auto it = _index.find(field);
    return it != _index.end() ? it->second : nullptr;
  }

  void Clear() noexcept {
    _columns.clear();
    _index.clear();
  }

  void Fetch(const doc_id_t* docs, scores_size_t n) {
    for (const auto& column : _columns) {
      column->Fetch(docs, n);
    }
  }

  void FetchBlock(const doc_id_t* docs) {
    for (const auto& column : _columns) {
      column->FetchBlock(docs);
    }
  }

  void Hint(doc_id_t first, doc_id_t last) noexcept {
    for (const auto& column : _columns) {
      column->Hint(first, last);
    }
  }

  void Fetch(doc_id_t doc) {
    for (const auto& column : _columns) {
      column->Fetch(doc);
    }
  }

 private:
  std::vector<std::unique_ptr<NormColumn>> _columns;
  irs::containers::FlatHashMap<field_id, NormColumn*> _index;
};

struct FieldScore {
  void Score(const doc_id_t* docs, score_t* scores, scores_size_t n) const {
    if (norms) {
      norms->Fetch(docs, n);
    }
    score.Score(scores, n);
  }

  void ScoreBlock(const doc_id_t* docs, score_t* scores) const {
    if (norms) {
      norms->FetchBlock(docs);
    }
    score.ScoreBlock(scores);
  }

  void ScorePostingBlock(const doc_id_t* docs, score_t* scores,
                         doc_id_t next_last, PostingBits bits) const {
    if (norms) {
      norms->FetchPostingBlock(docs, next_last, bits);
    }
    score.ScorePostingBlock(scores);
  }

  NormColumn* norms = nullptr;
  ScoreFunction score;
};

inline FieldScore PrepareFieldScore(const detail::ScoreArgs& args,
                                    const SegmentView& segment,
                                    const FieldProperties& field,
                                    const AttributeProvider& attrs) {
  auto score = detail::PrepareScore(args, segment, field, attrs);
  return {.norms = args.fetcher->Find(field.norm), .score = std::move(score)};
}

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

}  // namespace irs
