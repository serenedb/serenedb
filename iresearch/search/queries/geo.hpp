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

#include <absl/container/inlined_vector.h>

#include <array>
#include <memory>
#include <optional>
#include <span>
#include <utility>

#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/filters/geo.hpp"
#include "iresearch/search/match/verified_batch.hpp"
#include "iresearch/search/queries/builder_impl.hpp"

namespace irs {

class GeoVerifier {
 public:
  GeoVerifier(const ColumnReader* stored, const SegmentReader& reader,
              const GeoCheck& check)
    : _worker{check.Start()} {
    if (stored) {
      _cursor.emplace(reader, *stored);
    }
  }

  bool Check(doc_id_t doc) {
    const auto shape = _cursor ? _cursor->FetchDoc(doc) : bytes_view{};
    bool matches = false;
    _worker->Check({&shape, 1}, &matches);
    return matches;
  }

  void Check(std::span<const doc_id_t> docs, auto& matched) {
    _shapes.assign(docs.size(), {});
    if (_cursor) {
      _cursor->FetchDocs(docs);
      for (size_t i = 0; i != docs.size(); ++i) {
        _shapes[i] = _cursor->Fetched(i);
      }
    }
    std::array<bool, kBatch> matches;
    SDB_ASSERT(docs.size() <= kBatch);
    _worker->Check(_shapes, matches.data());
    for (size_t i = 0; i != docs.size(); ++i) {
      matched[i] = matches[i];
    }
  }

 private:
  static constexpr size_t kBatch = 128;

  std::optional<ColumnReader::BlobPointReader> _cursor;
  std::unique_ptr<GeoCheck::Worker> _worker;
  absl::InlinedVector<bytes_view, kBatch> _shapes;
};

class GeoQuery : public QueryBuilderImpl<GeoQuery> {
 public:
  GeoQuery(const SegmentView& segment, QueryBuilder::ptr&& candidates,
           field_id store_field_id, std::shared_ptr<const GeoCheck> check,
           score_t boost) noexcept
    : QueryBuilderImpl{segment},
      _candidates{std::move(candidates)},
      _check{std::move(check)},
      _boost{boost},
      _store_field_id{store_field_id} {
    SDB_ASSERT(_candidates && _candidates->Kind() != QueryKind::Empty);
    SDB_ASSERT(irs::field_limits::valid(_store_field_id));
    _estimate_max = _candidates->EstimateMax();
    _estimate_matches = _candidates->EstimateMatches();
  }

  struct Recipe {
    const ColumnReader* stored = nullptr;
    const SegmentReader* reader = nullptr;
    const GeoCheck* check = nullptr;

    GeoVerifier Make() const { return {stored, *reader, *check}; }
  };

  const QueryBuilder& Candidates() const noexcept { return *_candidates; }

  Recipe MakeRecipe() const {
    return {_segment.Column(_store_field_id), &_segment.Base().Reader(),
            _check.get()};
  }

  void Visit(PreparedStateVisitor&, score_t) const final {}

  score_t Boost() const noexcept final { return _boost; }

 private:
  QueryBuilder::ptr _candidates;
  std::shared_ptr<const GeoCheck> _check;
  score_t _boost;
  field_id _store_field_id;
};

extern template class QueryBuilderImpl<GeoQuery>;

}  // namespace irs
