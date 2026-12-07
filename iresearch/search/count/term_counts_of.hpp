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

#include "iresearch/search/count/term_counts.hpp"
#include "iresearch/search/detail/bitset_build.hpp"
#include "iresearch/search/detail/lazy_bitset.hpp"
#include "iresearch/search/detail/posting_probe.hpp"
#include "iresearch/utils/owned.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs::count {

template<typename Input>
class TermCountsOf final : public TermCounts {
 public:
  TermCountsOf(PlanMemory& memory, detail::LazyBitset& set,
               const duckdb::InputFile* doc, IndexFeatures layout, bool bounds)
    : _set{set},
      _scratch{memory},
      _probes{memory},
      _reader{doc},
      _doc{doc},
      _layout{layout},
      _bounds{bounds} {}

  ~TermCountsOf() final { DestroyEach(_probes); }

  uint64_t Count(const PostingMeta& term, doc_id_t min, doc_id_t max) final {
    SDB_ASSERT(term.docs_count != 0);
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
    while (_probes.size() <= ordinal) {
      _probes.emplace_back(nullptr);
    }
    auto& slot = _probes[ordinal];
    if (!slot) {
      slot = MakeArenaUnique<detail::PostingProbe<Input>>(_scratch, term, _doc,
                                                          _layout, _bounds)
               .release();
    }
    return Scan(*slot, min, max);
  }

  bool Any(const PostingMeta& term) final {
    SDB_ASSERT(term.docs_count != 0);
    if (term.docs_count == 1) {
      return _set.Contains(doc_limits::min() + term.doc_delta);
    }
    detail::PostingProbe<Input> posting{term, _doc, _layout, _bounds};
    auto doc = doc_limits::min();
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
  ArenaAllocator& _scratch;
  ArenaVector<detail::PostingProbe<Input>*> _probes;
  detail::PostingReader<Input> _reader;
  const duckdb::InputFile* _doc;
  IndexFeatures _layout;
  bool _bounds;
};

}  // namespace irs::count
