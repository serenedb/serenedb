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
#include "iresearch/search/bitset/doubtful.hpp"
#include "iresearch/search/filters/geo.hpp"
#include "iresearch/search/match/verified_batch.hpp"
#include "iresearch/search/queries/builder_impl.hpp"
#include "iresearch/utils/bits/words.hpp"

namespace irs {

class GeoVerifier {
 public:
  GeoVerifier(const ColumnReader* stored, const SegmentReader& reader,
              const GeoCheck& check, const DoubtfulDocs& doubtful,
              doc_id_t docs_count, detail::SegmentFolds* folds)
    : _worker{check.Start()} {
    if (stored) {
      _cursor.emplace(reader, *stored);
    }
    if (doubtful.docs) {
      _doubtful.emplace(doubtful, docs_count, folds);
    }
  }

  bool Check(doc_id_t doc) {
    if (const auto* doubtful = DoubtfulAmong({&doc, 1});
        doubtful && !IsIn(doubtful, doc)) {
      return true;
    }
    const auto shape = _cursor ? _cursor->FetchDoc(doc) : bytes_view{};
    bool matches = false;
    _worker->Check({&shape, 1}, &matches);
    return matches;
  }

  void Check(std::span<const doc_id_t> docs, auto& matched) {
    SDB_ASSERT(docs.size() <= kBatch);
    const auto* doubtful = DoubtfulAmong(docs);
    if (!doubtful) {
      CheckAll(docs, [&](size_t i, bool matches) { matched[i] = matches; });
      return;
    }
    std::array<doc_id_t, kBatch> asked;
    std::array<uint8_t, kBatch> places;
    size_t count = 0;
    for (size_t i = 0; i != docs.size(); ++i) {
      asked[count] = docs[i];
      places[count] = static_cast<uint8_t>(i);
      count += IsIn(doubtful, docs[i]);
      matched[i] = true;
    }
    CheckAll(std::span{asked}.first(count),
             [&](size_t i, bool matches) { matched[places[i]] = matches; });
  }

 private:
  static constexpr size_t kBatch = 128;

  static bool IsIn(const uint64_t* words, doc_id_t doc) noexcept {
    constexpr auto kBits = detail::LazyBitset::kBits;
    return CheckBit(words[doc / kBits], doc % kBits);
  }

  const uint64_t* DoubtfulAmong(std::span<const doc_id_t> docs) {
    return _doubtful && !docs.empty()
             ? _doubtful->IfWorthListing(docs.front(), docs.back() + 1,
                                         [&] { return docs.size(); })
             : nullptr;
  }

  template<typename Take>
  void CheckAll(std::span<const doc_id_t> docs, Take&& take) {
    if (docs.empty()) {
      return;
    }
    _shapes.assign(docs.size(), {});
    if (_cursor) {
      _cursor->FetchDocs(docs);
      for (size_t i = 0; i != docs.size(); ++i) {
        _shapes[i] = _cursor->Fetched(i);
      }
    }
    std::array<bool, kBatch> matches;
    _worker->Check(_shapes, matches.data());
    for (size_t i = 0; i != docs.size(); ++i) {
      take(i, matches[i]);
    }
  }

  std::optional<ColumnReader::BlobPointReader> _cursor;
  std::unique_ptr<GeoCheck::Worker> _worker;
  absl::InlinedVector<bytes_view, kBatch> _shapes;
  std::optional<detail::DoubtfulRows> _doubtful;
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
    const ColumnReader* stored = nullptr;
    const SegmentReader* reader = nullptr;
    const GeoCheck* check = nullptr;
    const DoubtfulDocs* doubtful = nullptr;
    detail::SegmentFolds* folds = nullptr;
    doc_id_t docs_count = 0;

    GeoVerifier Make() const {
      return {stored, *reader, *check, *doubtful, docs_count, folds};
    }
  };

  const QueryBuilder& Candidates() const noexcept { return *_candidates; }

  Recipe MakeRecipe() const {
    return {_segment.Column(_store_field_id),
            &_segment.Base().Reader(),
            _check.get(),
            &_doubtful,
            detail::gFoldReach.folds,
            static_cast<doc_id_t>(_segment.Docs())};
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
