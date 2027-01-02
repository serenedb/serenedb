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

#include <algorithm>
#include <cstdint>
#include <optional>
#include <span>

#include "iresearch/search/bitset/fold_reach.hpp"
#include "iresearch/search/bitset/lazy.hpp"
#include "iresearch/search/bitset/storage.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/search/queries/multiterm.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::detail {

class DoubtfulRows {
 public:
  DoubtfulRows(const DoubtfulDocs& docs, doc_id_t docs_count,
               SegmentFolds* folds)
    : _docs{&docs},
      _folds{folds},
      _watched{WatchMarks()},
      _docs_count{docs_count} {}

  template<typename CountRows>
  const uint64_t* IfWorthListing(doc_id_t begin, doc_id_t end,
                                 CountRows&& rows_to_check) {
    constexpr double kCostOfMeeting = 1 << 17;
    if (!_set && HasMarks()) {
      return _marked->Marked()->Words();
    }
    const auto& query = *_docs->docs;
    const bool goes_back = _set && begin < _listed_from;
    const bool starts = !_set || goes_back;
    const doc_id_t listed_to = !starts     ? std::max(begin, _set->Filled())
                               : goes_back ? doc_limits::kMin
                                           : begin;
    const double share =
      end > listed_to ? static_cast<double>(end - listed_to) / _docs_count : 0;
    const auto postings = static_cast<double>(query.Postings());
    const double threads = _folds ? _folds->Threads() : 1;
    const double alone = postings + _docs->cost_to_open;
    const double together = kCostOfMeeting + 2 * alone / threads;
    const bool join = together < alone;
    const double cost =
      join ? (starts ? together : 0)
           : share * postings + (starts ? _docs->cost_to_open : 0);
    const doc_id_t passed = end - (begin < _asked_to ? begin : _asked_to);
    _asked_to = end;
    _saved += std::min(static_cast<double>(rows_to_check()) *
                         (_docs->cost_of_fetch + _docs->cost_of_check),
                       static_cast<double>(passed) * _docs->cost_of_check);
    if (cost > _saved) {
      return nullptr;
    }
    _saved -= cost;
    if (starts) {
      const FoldReachScope of_segment{{0, join ? _folds : nullptr}};
      _set.emplace(MakeDocSet(&query, _docs_count));
      _listed_from = doc_limits::kMin;
      _lists_everything = goes_back;
    }
    if (!_lists_everything && begin > _set->Filled()) {
      _set->SkipTo(begin);
      _listed_from = BitsetStorage::WindowMin(begin);
    }
    _set->Reach(end);
    return _set->Words();
  }

  const uint64_t* Until(doc_id_t end) {
    if (!_set) {
      return _marked->Marked()->Words();
    }
    _set->Reach(end);
    return _set->Words();
  }

 private:
  const Lazy<FoldPtr>* WatchMarks() const {
    if (!_folds || !_docs->marked_in ||
        _docs->marked_in->Kind() != QueryKind::Terms) {
      return nullptr;
    }
    const std::span<const MultiTermState::Entry> lists{
      utils::downCast<MultiTermQuery>(*_docs->marked_in).State().Terms()};
    return &_folds->Watch({.terms = lists.data(), .term_count = lists.size()});
  }

  bool HasMarks() {
    if (!_marked && _watched && _watched->Done()) {
      _marked = _watched->Value();
      _watched = nullptr;
    }
    return _marked && _marked->Marked();
  }

  const DoubtfulDocs* _docs;
  SegmentFolds* _folds;
  const Lazy<FoldPtr>* _watched;
  FoldPtr _marked;
  std::optional<LazyBitset> _set;
  double _saved = 0;
  doc_id_t _docs_count;
  doc_id_t _asked_to = doc_limits::kMin;
  doc_id_t _listed_from = doc_limits::kMin;
  bool _lists_everything = false;
};

}  // namespace irs::detail
