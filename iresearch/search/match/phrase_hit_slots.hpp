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

#include <cstddef>
#include <cstdint>
#include <span>

#include "iresearch/formats/posting/block_index.hpp"
#include "iresearch/search/leaf/posting_leaf.hpp"
#include "iresearch/search/match/phrase_hits.hpp"
#include "iresearch/search/queries/phrase.hpp"
#include "iresearch/search/scorers/score_function.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/math/lower_bound.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::detail {

template<bool HasScale>
class PhraseHitSlots {
 public:
  static constexpr bool kHasFreqBound = true;

  struct Leaf {
    const BlockIndex* Blocks() const noexcept { return nullptr; }
    uint32_t LeafBlock() const noexcept { return 0; }
    bool InMemory(uint32_t) const noexcept { return true; }
  };

  explicit PhraseHitSlots(const VariadicPhraseQuery& query) noexcept
    : _query{query} {}

  PhraseHitSlots(PhraseHitSlots&&) = delete;
  PhraseHitSlots& operator=(PhraseHitSlots&&) = delete;

  doc_id_t Seek(doc_id_t from) {
    if (!_hits) [[unlikely]] {
      _hits = &_query.Hits();
    }
    const auto* const docs = _hits->docs.data();
    _at =
      GallopIndex(_at, _hits->docs.size() - 1,
                  [&](size_t i) IRS_FORCE_INLINE { return docs[i] < from; });
    return docs[_at];
  }

  doc_id_t Next(doc_id_t doc) { return Seek(doc + 1); }

  template<typename Admit>
  doc_id_t Next(doc_id_t doc, doc_id_t, Admit&&) {
    return Next(doc);
  }

  doc_id_t Probe(doc_id_t target) { return Seek(target); }

  bool Match(doc_id_t) const noexcept { return true; }

  bool MatchOrdered(doc_id_t) const noexcept { return true; }

  void Gate() const noexcept {}

  bool Gating() const noexcept { return false; }

  Leaf* BoundLeaf() const noexcept { return nullptr; }

  bool HintSpans(std::span<const DocSpan>) const noexcept { return false; }

  uint32_t Freq() const noexcept { return _hits->freqs[_at]; }

  uint32_t FreqBound() const noexcept { return Freq(); }

  uint32_t FreqBoundOf(uint32_t freq) const noexcept { return freq; }

  uint32_t LeastNorm(uint32_t freq) const noexcept {
    return _query.has_intervals ? 1 : freq;
  }

  score_t Scale() const noexcept
    requires(HasScale)
  {
    return _hits->scales[_at];
  }

 private:
  const VariadicPhraseQuery& _query;
  const PhraseHits* _hits = nullptr;
  size_t _at = 0;
};

}  // namespace irs::detail
