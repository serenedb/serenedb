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
#include <vector>

#include "iresearch/search/count/term_counts.hpp"
#include "iresearch/search/detail/bitset_build.hpp"
#include "iresearch/search/detail/lazy_bitset.hpp"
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
    if (max <= term.first || term.last < min) {
      return 0;
    }
    detail::CountAgainst sink{_set, min, max};
    if (IsInline(term)) {
      detail::ReadInline(term, sink);
    } else {
      _reader.Read(term, FeaturesHaveFreq(_layout), sink);
    }
    return sink.Total();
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
    auto doc = term.first;
    for (;;) {
      doc = posting.Probe(doc);
      if (doc_limits::eof(doc)) {
        return false;
      }
      const auto next = _set.Probe(doc);
      if (next == doc) {
        return true;
      }
      if (doc_limits::eof(next)) {
        return false;
      }
      doc = next;
    }
  }

 private:
  bool AnyInline(const PostingMeta& term, doc_id_t min, doc_id_t max) {
    const auto span = InlineSpan::Of(term);
    if (span.pair) {
      const auto has = [&](doc_id_t doc) {
        return min <= doc && doc < max && _set.Contains(doc);
      };
      return has(span.first) || has(span.last);
    }
    const auto lo = std::max(min, span.first);
    const auto hi = std::min(max, span.last + 1);
    return lo < hi && _set.Probe(lo) < hi;
  }

  IRS_FORCE_INLINE bool Scan(detail::PostingProbe<Input>& posting, doc_id_t min,
                             doc_id_t max) {
    auto doc = min;
    for (;;) {
      doc = posting.Probe(doc);
      if (doc >= max) {
        return false;
      }
      const auto next = _set.Probe(doc);
      if (next == doc) {
        return true;
      }
      if (next >= max) {
        return false;
      }
      doc = next;
    }
  }

  detail::LazyBitset& _set;
  std::vector<std::unique_ptr<detail::PostingProbe<Input>>> _probes;
  detail::PostingReader<Input> _reader;
  const duckdb::InputFile* _doc;
  IndexFeatures _layout;
  bool _bounds;
};

}  // namespace irs::count
