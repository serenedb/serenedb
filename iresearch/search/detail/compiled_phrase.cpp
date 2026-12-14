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

#include "iresearch/search/detail/compiled_phrase.hpp"

#include <absl/algorithm/container.h>
#include <absl/functional/overload.h>

#include <algorithm>
#include <limits>
#include <memory>
#include <span>
#include <utility>

#include "iresearch/utils/type_limits.hpp"

namespace irs {
namespace {

size_t WordCount(const ByPhraseOptions& phrase) noexcept {
  size_t count = 0;
  for (const auto& info : phrase) {
    const auto* shingle = std::get_if<ShingleOptions>(&info.part);
    count += shingle ? shingle->words.size() : 1;
  }
  return count;
}

void AddWordStats(const ByPhraseOptions& phrase, const TermReader& reader,
                  std::span<PhraseWordStat> words) {
  auto* stat = words.data();
  const auto lookup = [&](bytes_view word) {
    const auto meta = reader.Lookup(word);
    stat->docs += meta.docs_count;
    stat->freq += meta.freq;
    ++stat;
  };
  for (const auto& info : phrase) {
    std::visit(
      absl::Overload{
        [&](const ShingleOptions& shingle) {
          for (const auto& word : shingle.words) {
            lookup(word.AsBytesView());
          }
        },
        [&](const ByTermOptions& word) { lookup(word.term.AsBytesView()); },
        [&](const auto&) { ++stat; },
      },
      info.part);
  }
}

SearchRange<TrackedBstring> RangeIn(const SearchRange<TrackedBstring>& from,
                                    TrackedAllocator<> alloc) {
  SearchRange<TrackedBstring> range{alloc};
  range.min = from.min;
  range.max = from.max;
  range.min_type = from.min_type;
  range.max_type = from.max_type;
  return range;
}

TermPredicate::ptr PatternOf(const ByPhraseOptions::PhrasePart& part,
                             bytes_view separator, TrackedAllocator<> alloc) {
  auto pattern = std::visit(
    [alloc]<typename Part>(const Part& options) -> TermPredicate::ptr {
      if constexpr (std::is_same_v<Part, ByPrefixOptions>) {
        return MakeTermPredicate(
          alloc, [prefix = TrackedBstring{bytes_view{options.term},
                                          TrackedAllocator<byte_type>{alloc}}](
                   bytes_view term) { return term.starts_with(prefix); });
      } else if constexpr (std::is_same_v<Part, ByRangeOptions>) {
        return MakeTermPredicate(
          alloc, [range = RangeIn(options.range, alloc)](bytes_view term) {
            return RangeAcceptor{{&range}, {&range}}(term);
          });
      } else if constexpr (std::is_same_v<Part, AutomatonOptions> ||
                           std::is_same_v<Part, LevenshteinAutomatonOptions>) {
        return options.source ? options.source->Predicate(alloc) : nullptr;
      } else {
        return nullptr;
      }
    },
    part);
  if (!pattern || separator.empty()) {
    return pattern;
  }
  return MakeTermPredicate(
    alloc,
    [separator = TrackedBstring{separator, TrackedAllocator<byte_type>{alloc}},
     word = std::move(pattern)](bytes_view term) {
      return term.find(separator) == bytes_view::npos && word->Accepts(term);
    });
}

void LayoutSlop(ArenaAllocator& arena, CompiledPhrase& phrase) {
  const auto& slots = phrase.slots;
  auto& slop = phrase.slop;
  const auto n = static_cast<uint32_t>(slots.size());
  const std::span offsets = arena.Span<int64_t>(n);
  offsets[0] = 0;
  for (uint32_t i = 1; i != n; ++i) {
    offsets[i] = offsets[i - 1] + slots[i].offs_max;
  }
  slop.offsets = offsets;

  const std::span groups = arena.Span<uint32_t>(n);
  absl::c_iota(groups, uint32_t{0});
  const auto find = [&](uint32_t x) {
    return detail::slop::FindGroup(
      [&](uint32_t i) -> uint32_t& { return groups[i]; }, x);
  };
  phrase.accept.ForEachMapped([&](const CompiledPhrase::Accept& entry) {
    const auto root = find(entry.slots.front());
    for (size_t i = 1; i < entry.slots.size(); ++i) {
      groups[find(entry.slots[i])] = root;
    }
  });
  for (const auto p : phrase.pattern_slots) {
    groups[find(p)] = find(phrase.pattern_slots.front());
    for (const auto& term : phrase.terms) {
      if (slots[p].pattern->Accepts(term.AsBytesView())) {
        groups[find(phrase.accept.Find(term)->slots.front())] = find(p);
      }
    }
  }
  for (uint32_t i = 0; i != n; ++i) {
    groups[i] = find(i);
  }
  ArenaAppender<detail::slop::GroupPair> pairs{arena};
  detail::slop::BuildGroupPairs(n, [&](size_t i) { return groups[i]; }, pairs);
  slop.pairs = pairs.Finish();
}

void LayoutAutomaton(ArenaAllocator& arena, CompiledPhrase& phrase) {
  const auto n = phrase.slots.size();
  const std::span extras = arena.Span<CompiledPhrase::Automaton::Extra>(n);
  size_t extra = 0;
  CompiledPhrase::Automaton layout;
  uint64_t bit = 0;
  for (size_t k = 0; k != phrase.slots.size(); ++k) {
    auto& slot = phrase.slots[k];
    if (k != 0) {
      const auto prev = bit;
      bit = prev + slot.offs_max;
      if (bit >= CompiledPhrase::kMaxBits) {
        return;
      }
      for (auto g = prev + 1; g < bit; ++g) {
        layout.wild |= uint64_t{1} << g;
      }
      if (slot.offs_min < slot.offs_max) {
        uint64_t range = 0;
        for (auto j = prev + slot.offs_min - 1; j + 2 <= bit; ++j) {
          range |= uint64_t{1} << j;
        }
        extras[extra++] = {.range = range, .bit = uint64_t{1} << bit};
      }
    }
    slot.bit = uint64_t{1} << bit;
  }
  layout.extras = extras.first(extra);
  layout.last = uint64_t{1} << bit;
  phrase.accept.ForEachMapped([&](CompiledPhrase::Accept& entry) {
    for (const auto slot : entry.slots) {
      entry.mask |= phrase.slots[slot].bit;
    }
  });
  phrase.automaton = layout;
}

size_t TermCount(const ByPhraseOptions& phrase, ExpandedTerms expanded) {
  size_t count = 0;
  size_t part = 0;
  for (const auto& info : phrase) {
    switch (ByPhraseOptions::KindOf(info.part)) {
      case SlotKind::Term: {
        const auto* shingle = std::get_if<ShingleOptions>(&info.part);
        count += shingle ? shingle->words.size() : 1;
      } break;
      case SlotKind::Set:
        count += std::get<TermSetOptions>(info.part).terms.size();
        break;
      case SlotKind::Expansion:
        if (part < expanded.size()) {
          count += expanded[part].size();
        }
        break;
    }
    ++part;
  }
  return count;
}

void IndexTerms(ArenaAllocator& arena, CompiledPhrase& phrase,
                std::span<const uint32_t> term_slots) {
  auto& accept = phrase.accept;
  const auto terms = phrase.terms;
  accept.Reserve(terms);
  for (const auto& term : terms) {
    ++accept[term].mask;
  }
  const std::span listed = arena.Span<uint32_t>(terms.size());
  size_t offset = 0;
  accept.ForEachMapped([&](CompiledPhrase::Accept& entry) {
    entry.slots = {listed.data() + offset, 0};
    offset += entry.mask;
    entry.mask = 0;
  });
  for (size_t i = 0; i != terms.size(); ++i) {
    auto& slots = accept[terms[i]].slots;
    if (slots.empty() || slots.back() != term_slots[i]) {
      listed[static_cast<size_t>(slots.data() - listed.data()) + slots.size()] =
        term_slots[i];
      slots = {slots.data(), slots.size() + 1};
    }
  }
}

std::optional<CompiledPhrase::Anchor> AnchorOf(
  std::span<const CompiledPhrase::Slot> slots,
  std::span<const PhraseWordStat> words) {
  constexpr auto kUnknown = std::numeric_limits<double>::max();
  std::optional<CompiledPhrase::Anchor> anchor;
  double best = kUnknown;
  for (uint32_t k = 0; k != slots.size(); ++k) {
    if (!slots[k].word) {
      continue;
    }
    const auto& word = *slots[k].word;
    const auto [docs, freq] = k < words.size() ? words[k] : PhraseWordStat{};
    double cost = kUnknown;
    if (docs != 0) {
      cost = freq != 0 ? static_cast<double>(freq) / static_cast<double>(docs)
                       : static_cast<double>(docs);
    }
    if (!anchor || cost < best ||
        (cost == best &&
         word.GetSize() > slots[anchor->slot].word->GetSize())) {
      anchor = CompiledPhrase::Anchor{.slot = k};
      best = cost;
    }
  }
  if (!anchor) {
    return anchor;
  }
  for (uint32_t k = 1; k != slots.size(); ++k) {
    (k <= anchor->slot ? anchor->left : anchor->right) += slots[k].offs_max;
  }
  return anchor;
}

bool IsAnchored(const ByPhraseOptions& phrase) noexcept {
  const std::span parts{phrase.begin(), phrase.end()};
  return phrase.slop() == 0 &&
         (parts.empty() ||
          absl::c_none_of(parts.subspan(1),
                          [](const auto& info) { return info.offs_min == 0; }));
}

std::span<PhraseWordStat> NoWordStats(ArenaAllocator& arena,
                                      const ByPhraseOptions& phrase) {
  const auto n = WordCount(phrase);
  const std::span words = arena.Span<PhraseWordStat>(n);
  absl::c_fill(words, PhraseWordStat{});
  return words;
}

}  // namespace

std::span<PhraseWordStat> PhraseWordStats(ArenaAllocator& arena,
                                          const ByPhraseOptions& phrase,
                                          const TermReader& reader) {
  if (!IsAnchored(phrase)) {
    return {};
  }
  const auto words = NoWordStats(arena, phrase);
  AddWordStats(phrase, reader, words);
  return words;
}

std::span<PhraseWordStat> PhraseWordStats(ArenaAllocator& arena,
                                          const ByPhraseOptions& phrase,
                                          std::span<const SegmentView> segments,
                                          field_id field, DictRef dict) {
  if (!IsAnchored(phrase)) {
    return {};
  }
  const auto words = NoWordStats(arena, phrase);
  for (const auto& segment : segments) {
    if (const auto* reader = segment.Field(field, dict)) {
      AddWordStats(phrase, *reader, words);
    }
  }
  return words;
}

bool IsStandalone(const ByPhraseOptions& phrase) noexcept {
  return absl::c_all_of(phrase, [](const auto& info) {
    return std::visit(
      []<typename Part>(const Part& part) {
        if constexpr (std::is_same_v<Part, ByTermOptions> ||
                      std::is_same_v<Part, ShingleOptions> ||
                      std::is_same_v<Part, TermSetOptions> ||
                      std::is_same_v<Part, ByPrefixOptions> ||
                      std::is_same_v<Part, ByRangeOptions>) {
          return true;
        } else if constexpr (std::is_same_v<Part, AutomatonOptions>) {
          return static_cast<bool>(part.source);
        } else if constexpr (std::is_same_v<Part,
                                            LevenshteinAutomatonOptions>) {
          return part.max_terms == 0 && part.source;
        } else {
          return false;
        }
      },
      info.part);
  });
}

bool HasPatternParts(const ByPhraseOptions& phrase) noexcept {
  return absl::c_any_of(phrase, [](const auto& info) {
    return ByPhraseOptions::KindOf(info.part) == SlotKind::Expansion;
  });
}

CompiledPhrase::CompiledPhrase(ArenaAllocator& arena,
                               const ByPhraseOptions& phrase,
                               ExpandedTerms expanded,
                               std::span<const PhraseWordStat> words)
  : slop{.max = phrase.slop()},
    open{absl::c_any_of(phrase,
                        [](const auto& info) {
                          return pos_limits::IsOpenGap(info.offs_max);
                        })},
    accept{ArenaStlAllocator<char>{arena}} {
  SDB_ASSERT(!expanded.empty() || IsStandalone(phrase));
  SDB_ASSERT(!open || slop.max == 0);
  const auto n = static_cast<uint32_t>(WordCount(phrase));
  slots = containers::Fixed<Slot>{arena, n};
  const auto count = TermCount(phrase, expanded);
  const std::span owned_terms = arena.Span<duckdb::string_t>(count);
  const std::span term_slots = arena.Span<uint32_t>(count);
  const std::span patterns = arena.Span<uint32_t>(n);
  size_t term = 0;
  size_t pattern = 0;
  uint32_t slot = 0;
  const auto add = [&](duckdb::string_t value) {
    owned_terms[term] = value;
    term_slots[term] = slot;
    ++term;
  };
  const auto add_word = [&](bytes_view word) {
    const auto value = ArenaString(arena, word);
    slots[slot].word = value;
    add(value);
  };
  size_t part = 0;
  for (const auto& info : phrase) {
    slots[slot].offs_min = info.offs_min;
    slots[slot].offs_max = info.offs_max;
    switch (ByPhraseOptions::KindOf(info.part)) {
      case SlotKind::Term: {
        const auto* shingle = std::get_if<ShingleOptions>(&info.part);
        if (!shingle) {
          add_word(std::get<ByTermOptions>(info.part).term.AsBytesView());
          break;
        }
        const auto& words = shingle->words;
        add_word(words[0].AsBytesView());
        for (size_t i = 1; i != words.size(); ++i) {
          ++slot;
          slots[slot].offs_min = slots[slot].offs_max = 1;
          add_word(words[i].AsBytesView());
        }
      } break;
      case SlotKind::Set:
        for (const auto& value : std::get<TermSetOptions>(info.part).terms) {
          add(ArenaString(arena, value.AsBytesView()));
        }
        break;
      case SlotKind::Expansion:
        if (part < expanded.size()) {
          for (const auto value : expanded[part]) {
            add(value);
          }
        } else if (auto owned = PatternOf(info.part, phrase.word_separator(),
                                          arena.Account())) {
          slots[slot].pattern = std::move(owned);
          patterns[pattern++] = slot;
        }
        break;
    }
    ++slot;
    ++part;
  }
  SDB_ASSERT(term == count);
  terms = owned_terms;
  pattern_slots = patterns.first(pattern);
  IndexTerms(arena, *this, term_slots);

  compare_words =
    n <= kMaxComparedSlots && pattern_slots.empty() &&
    absl::c_all_of(slots, [](const auto& slot) { return slot.word; });

  if (!IsAnchored(phrase)) {
    if (slop.max != 0 && n > 1) {
      LayoutSlop(arena, *this);
    }
    return;
  }
  LayoutAutomaton(arena, *this);
  anchor = AnchorOf(slots, words);
}

bool AcceptsTerm(const CompiledPhrase& phrase, const CompiledPhrase::Slot& slot,
                 const duckdb::string_t& term) {
  if (slot.pattern) {
    return slot.pattern->Accepts(term.AsBytesView());
  }
  const auto* found = phrase.accept.Find(term);
  return found &&
         absl::c_linear_search(
           found->slots, static_cast<uint32_t>(&slot - phrase.slots.data()));
}

uint64_t MaskOf(const CompiledPhrase& phrase, const duckdb::string_t& term) {
  uint64_t mask = 0;
  if (const auto* found = phrase.accept.Find(term)) {
    mask = found->mask;
  }
  ForEachPattern(phrase, term,
                 [&](uint32_t slot) { mask |= phrase.slots[slot].bit; });
  return mask;
}

}  // namespace irs
