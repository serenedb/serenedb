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
#include <memory>
#include <vector>

#include "iresearch/search/count/term_counts.hpp"
#include "iresearch/search/detail/bitset_build.hpp"
#include "iresearch/search/detail/lazy_bitset.hpp"
#include "iresearch/search/detail/posting_fill.hpp"
#include "iresearch/search/detail/posting_probe.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs::count {

template<typename Input>
class TermCountsOf : public TermCounts {
 public:
  TermCountsOf(detail::LazyBitset& set, const duckdb::InputFile* doc,
               IndexFeatures layout, bool bounds) noexcept
    : _set{set}, _reader{doc}, _doc{doc}, _layout{layout}, _bounds{bounds} {}

  uint64_t Count(const PostingMeta& term, doc_id_t min, doc_id_t max) final {
    SDB_ASSERT(term.docs_count != 0);
    if (term.docs_count != 1 &&
        (min != doc_limits::min() || !doc_limits::eof(max))) {
      return CountRange(term, min, max);
    }
    detail::CountAgainst sink{_set, min, max};
    if (term.docs_count == 1) {
      sink.Doc(doc_limits::min() + term.doc_delta);
    } else {
      _reader.Read(term, _bounds, FeaturesHaveFreq(_layout), sink);
    }
    return sink.Total();
  }

  bool Any(uint32_t ordinal, const PostingMeta& term, doc_id_t min,
           doc_id_t max) final {
    SDB_ASSERT(term.docs_count != 0);
    if (term.docs_count == 1) {
      const auto doc = doc_limits::min() + term.doc_delta;
      return doc >= min && doc < max && _set.Contains(doc);
    }
    if (ordinal == kNoOrdinal) {
      detail::PostingProbe<Input> posting{term, _doc, _layout, _bounds};
      return Scan(posting, min, max);
    }
    return Scan(ProbeOf(ordinal, term), min, max);
  }

  bool Any(const PostingMeta& term) final {
    SDB_ASSERT(term.docs_count != 0);
    if (term.docs_count == 1) {
      return _set.Contains(doc_limits::min() + term.doc_delta);
    }
    detail::PostingProbe<Input> posting{term, _doc, _layout, _bounds};
    return !doc_limits::eof(
      NextBoth(posting, doc_limits::min(), doc_limits::eof()));
  }

 private:
  detail::PostingProbe<Input>& ProbeOf(uint32_t ordinal,
                                       const PostingMeta& term) {
    if (_probes.size() <= ordinal) {
      _probes.resize(ordinal + 1);
    }
    auto& slot = _probes[ordinal];
    if (!slot) {
      slot = std::make_unique<detail::PostingProbe<Input>>(term, _doc, _layout,
                                                           _bounds);
    }
    return *slot;
  }

  IRS_FORCE_INLINE doc_id_t NextBoth(detail::PostingProbe<Input>& posting,
                                     doc_id_t doc, doc_id_t max) {
    while (doc < max) {
      if (const auto hint = posting.Probe(doc); hint != doc) {
        doc = hint;
        continue;
      }
      const auto next = _set.Probe(doc, max);
      if (next == doc) {
        return doc;
      }
      doc = next;
    }
    return doc_limits::eof();
  }

  uint64_t CountRange(const PostingMeta& term, doc_id_t min, doc_id_t max) {
    max = std::min(max, _set.End());
    const auto first = _set.Probe(min, max);
    if (first >= max) {
      return 0;
    }
    _set.Reach(max);
    detail::PostingFill<Input> posting{term, _doc, _layout, _bounds,
                                       FeaturesHaveFreq(_layout)};
    return posting.CountIn(first, max, _set.Words(),
                           detail::BitsetStorage::kMin);
  }

  IRS_FORCE_INLINE bool Scan(detail::PostingProbe<Input>& posting, doc_id_t min,
                             doc_id_t max) {
    return NextBoth(posting, min, max) < max;
  }

  detail::LazyBitset& _set;
  std::vector<std::unique_ptr<detail::PostingProbe<Input>>> _probes;
  detail::PostingReader<Input> _reader;
  const duckdb::InputFile* _doc;
  IndexFeatures _layout;
  bool _bounds;
};

}  // namespace irs::count
