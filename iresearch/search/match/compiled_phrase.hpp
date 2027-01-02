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

#include <absl/container/inlined_vector.h>

#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/analysis/dict/string_table.hpp"
#include "iresearch/formats/term_reader.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/filters/phrase.hpp"
#include "iresearch/search/match/phrase_matcher.hpp"
#include "iresearch/search/match/phrase_slop_matcher.hpp"
#include "iresearch/search/terms/predicate.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/containers/fixed.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/utils/string/string.hpp"
#include "iresearch/utils/string/term_view.hpp"

namespace irs {

struct PhraseWordStat {
  uint64_t docs = 0;
  uint64_t freq = 0;
};

bool IsStandalone(const ByPhraseOptions& phrase) noexcept;
bool HasPatternParts(const ByPhraseOptions& phrase) noexcept;
std::vector<PhraseWordStat> PhraseWordStats(const ByPhraseOptions& phrase,
                                            const TermReader& reader);
std::vector<PhraseWordStat> PhraseWordStats(
  const ByPhraseOptions& phrase, std::span<const SegmentView> segments,
  field_id field, DictRef dict);

TermPredicate::ptr PatternOf(const ByPhraseOptions::PhrasePart& part,
                             bytes_view separator);
containers::Fixed<TermInterval> PositionsOf(
  const ByPhraseOptions& phrase,
  std::span<const TrackedVector<TrackedBytes>> expanded = {});

struct CompiledPhrase {
  static constexpr uint32_t kMaxBits = 64;
  static constexpr uint32_t kMaxComparedSlots = 8;

  struct Slot {
    PosAttr::value_t offs_min = 0;
    PosAttr::value_t offs_max = 0;
    std::optional<duckdb::string_t> word;
    TermPredicate::ptr pattern;
    uint64_t bit = 0;
  };

  struct Accept {
    absl::InlinedVector<uint32_t, 4> slots;
    uint64_t mask = 0;
  };

  struct Slop {
    PosAttr::value_t max = 0;
    std::vector<int64_t> offsets;
    std::vector<detail::slop::GroupPair> pairs;
  };

  struct Anchor {
    uint32_t slot = 0;
    uint64_t left = 0;
    uint64_t right = 0;
  };

  struct Automaton {
    struct Extra {
      uint64_t range = 0;
      uint64_t bit = 0;
    };

    std::vector<Extra> extras;
    uint64_t wild = 0;
    uint64_t last = 0;
  };

  CompiledPhrase(const ByPhraseOptions& phrase,
                 TrackedVector<TrackedVector<TrackedBytes>> expanded,
                 std::span<const PhraseWordStat> words);

  CompiledPhrase(CompiledPhrase&&) = delete;
  CompiledPhrase& operator=(CompiledPhrase&&) = delete;

  std::vector<Slot> slots;
  TrackedVector<TrackedBytes> terms;
  Slop slop;
  PosAttr::value_t max_span = pos_limits::eof();
  bool open = false;
  bool compare_words = false;
  analysis::dict::StringMap<std::string_view, Accept> accept;
  std::vector<uint32_t> pattern_slots;
  std::optional<Anchor> anchor;
  std::optional<Automaton> automaton;
};

bool AcceptsTerm(const CompiledPhrase& phrase, const CompiledPhrase::Slot& slot,
                 const duckdb::string_t& term);

inline bool Accepts(const CompiledPhrase& phrase,
                    const CompiledPhrase::Slot& slot,
                    const duckdb::string_t& term) {
  return slot.word ? *slot.word == term : AcceptsTerm(phrase, slot, term);
}

uint64_t MaskOf(const CompiledPhrase& phrase, const duckdb::string_t& term);

template<typename Visitor>
void ForEachPattern(const CompiledPhrase& phrase, const duckdb::string_t& term,
                    Visitor&& visit) {
  if (phrase.pattern_slots.empty()) {
    return;
  }
  const auto view = term.AsBytesView();
  for (const auto slot : phrase.pattern_slots) {
    if (phrase.slots[slot].pattern->Accepts(view)) {
      visit(slot);
    }
  }
}

template<typename Visitor>
void ForEachSlot(const CompiledPhrase& phrase, const duckdb::string_t& term,
                 Visitor&& visit) {
  if (const auto* found = phrase.accept.Find(term)) {
    for (const auto slot : found->slots) {
      visit(slot);
    }
  }
  ForEachPattern(phrase, term, visit);
}

template<typename Visitor>
void ForEachAccepting(const CompiledPhrase& phrase,
                      const duckdb::string_t& term, Visitor&& visit) {
  if (!phrase.compare_words) {
    ForEachSlot(phrase, term, visit);
    return;
  }
  const auto n = static_cast<uint32_t>(phrase.slots.size());
  for (uint32_t slot = 0; slot != n; ++slot) {
    if (*phrase.slots[slot].word == term) {
      visit(slot);
    }
  }
}

}  // namespace irs
