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
    : _set{set}, _doc{doc}, _layout{layout}, _bounds{bounds} {}

  uint64_t Count(const PostingMeta& term, doc_id_t min, doc_id_t max) final {
    SDB_ASSERT(term.docs_count != 0);
    if (max <= term.first || term.last < min) {
      return 0;
    }
    if (IsInline(term)) {
      return CountInline(term, min, max);
    }
    max = std::min(max, _set.End());
    _set.Reach(max);
    detail::PostingFill<Input> posting{term, _doc, _layout, _bounds,
                                       FeaturesHaveFreq(_layout)};
    return posting.CountIn(min, max, _set.Words());
  }

  bool Any(uint32_t ordinal, const PostingMeta& term, doc_id_t min,
           doc_id_t max) final {
    SDB_ASSERT(term.docs_count != 0);
    if (max <= term.first || term.last < min) {
      return false;
    }
    if (IsInline(term)) {
      return AnyInline(term, min, max);
    }
    min = std::max(min, term.first);
    max = std::min(max, term.last + 1);
    if (ordinal == kNoOrdinal) {
      detail::PostingProbe<Input> posting{term, _doc, _layout, _bounds};
      return Scan(posting, min, max);
    }
    if (_probes.size() <= ordinal) {
      _probes.resize(ordinal + 1);
    }
    auto& slot = _probes[ordinal];
    if (!slot) {
      slot = std::make_unique<detail::PostingProbe<Input>>(term, _doc, _layout,
                                                           _bounds);
    }
    return Scan(*slot, min, max);
  }

  bool Any(const PostingMeta& term) final {
    SDB_ASSERT(term.docs_count != 0);
    if (IsInline(term)) {
      return AnyInline(term, doc_limits::kMin, doc_limits::kEOF);
    }
    detail::PostingProbe<Input> posting{term, _doc, _layout, _bounds};
    return Scan(posting, term.first, term.last + 1);
  }

 private:
  bool Has(doc_id_t doc, doc_id_t min, doc_id_t max) {
    return min <= doc && doc < max && _set.Contains(doc);
  }

  uint64_t CountInline(const PostingMeta& term, doc_id_t min, doc_id_t max) {
    const auto span = InlineSpan::Of(term);
    if (span.pair) {
      return uint64_t{Has(span.first, min, max)} +
             uint64_t{Has(span.last, min, max)};
    }
    if (span.first == span.last) {
      return Has(span.first, min, max);
    }
    const auto lo = std::max(min, span.first);
    const auto hi = std::min({max, span.last + 1, _set.End()});
    if (lo >= hi) {
      return 0;
    }
    _set.Reach(hi);
    return CountBitRange(_set.Words(), static_cast<uint64_t>(lo),
                         static_cast<uint64_t>(hi));
  }

  bool AnyInline(const PostingMeta& term, doc_id_t min, doc_id_t max) {
    const auto span = InlineSpan::Of(term);
    if (span.pair) {
      return Has(span.first, min, max) || Has(span.last, min, max);
    }
    const auto lo = std::max(min, span.first);
    const auto hi = std::min(max, span.last + 1);
    return lo < hi && _set.Probe(lo, hi) < hi;
  }

  IRS_FORCE_INLINE bool Scan(detail::PostingProbe<Input>& posting, doc_id_t doc,
                             doc_id_t max) {
    while (doc < max) {
      if (const auto hint = posting.Probe(doc); hint != doc) {
        doc = hint;
        continue;
      }
      const auto next = _set.Probe(doc, max);
      if (next == doc) {
        return true;
      }
      doc = next;
    }
    return false;
  }

  detail::LazyBitset& _set;
  std::vector<std::unique_ptr<detail::PostingProbe<Input>>> _probes;
  const duckdb::InputFile* _doc;
  IndexFeatures _layout;
  bool _bounds;
};

}  // namespace irs::count
