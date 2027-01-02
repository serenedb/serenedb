////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2014-2023 ArangoDB GmbH, Cologne, Germany
/// Copyright 2004-2014 triAGENS GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <memory>
#include <span>
#include <utility>

#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/bitset/fold_reach.hpp"
#include "iresearch/search/filters/geo.hpp"
#include "iresearch/search/match/verified_batch.hpp"
#include "iresearch/search/queries/builder_impl.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace irs {

class GeoVerifier {
 public:
  GeoVerifier(const GeoCheck& check, const SegmentView& segment,
              const ColumnReader* shapes, const DoubtfulDocs& doubtful,
              detail::SegmentFolds* folds)
    : _stored_rows{shapes ? shapes->RowCount() : 0},
      _matches_null{check.MatchesNull()} {
    if (_stored_rows != 0) {
      _stored = check.Start({segment, *shapes, doubtful, folds});
    }
  }

  void Check(std::span<const doc_id_t> docs, auto& matched) {
    std::array<doc_id_t, detail::kMostVerified> passed;
    SDB_ASSERT(docs.size() <= passed.size());
    const auto stored = docs.first(static_cast<size_t>(
      absl::c_partition_point(docs,
                              [&](doc_id_t doc) {
                                return static_cast<uint32_t>(doc) <
                                       _stored_rows;
                              }) -
      docs.begin()));
    absl::c_copy(stored, passed.begin());
    const auto kept = stored.empty()
                        ? 0
                        : _stored->Keep(std::span{passed}.first(stored.size()));
    for (size_t i = 0, next = 0; i != stored.size(); ++i) {
      const bool matches = next != kept && passed[next] == docs[i];
      matched[i] = matches;
      next += matches;
    }
    for (auto i = stored.size(); i != docs.size(); ++i) {
      matched[i] = _matches_null;
    }
  }

 private:
  std::unique_ptr<GeoCheck::Worker> _stored;
  uint64_t _stored_rows;
  bool _matches_null;
};

class GeoQuery : public QueryBuilderImpl<GeoQuery> {
 public:
  GeoQuery(const SegmentView& segment, QueryBuilder::ptr&& candidates,
           DoubtfulDocs&& doubtful, field_id store_field_id,
           std::shared_ptr<const GeoCheck> check, score_t boost) noexcept
    : QueryBuilderImpl{segment},
      _candidates{std::move(candidates)},
      _doubtful{std::move(doubtful)},
      _check{std::move(check)},
      _boost{boost},
      _store_field_id{store_field_id} {
    SDB_ASSERT(_candidates && _candidates->Kind() != QueryKind::Empty);
    SDB_ASSERT(irs::field_limits::valid(_store_field_id));
    _estimate_max = _candidates->EstimateMax();
    _estimate_matches = _candidates->EstimateMatches();
  }

  struct Recipe {
    const SegmentView* segment = nullptr;
    const GeoCheck* check = nullptr;
    const DoubtfulDocs* doubtful = nullptr;
    detail::SegmentFolds* folds = nullptr;
    field_id shapes = field_limits::invalid();

    GeoVerifier Make() const {
      return {*check, *segment, segment->Column(shapes), *doubtful, folds};
    }
  };

  const QueryBuilder& Candidates() const noexcept { return *_candidates; }

  Recipe MakeRecipe() const {
    return {&_segment, _check.get(), &_doubtful, detail::gFoldReach.folds,
            _store_field_id};
  }

  void Visit(PreparedStateVisitor&, score_t) const final {}

  score_t Boost() const noexcept final { return _boost; }

 private:
  QueryBuilder::ptr _candidates;
  DoubtfulDocs _doubtful;
  std::shared_ptr<const GeoCheck> _check;
  score_t _boost;
  field_id _store_field_id;
};

extern template class QueryBuilderImpl<GeoQuery>;

}  // namespace irs
