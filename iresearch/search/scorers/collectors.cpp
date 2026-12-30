////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2020 ArangoDB GmbH, Cologne, Germany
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
///
/// @author Andrey Abramov
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/search/scorers/collectors.hpp"

#include <span>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/formats/term_reader.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"
#include "iresearch/utils/string/string.hpp"

namespace irs {
namespace {

byte_type* Mutable(const byte_type* stats) noexcept {
  return const_cast<byte_type*>(stats);
}

}  // namespace

void FieldCollector::Collect(const TermReader& field) noexcept {
  docs_with_field += field.docs_count();
  total_term_freq += field.total_term_freq();
}

ByTermsCollector::ByTermsCollector(const Scorer* scorer, size_t size,
                                   StatsArena& stats, uint32_t threads)
  : FieldPrepareCollector{scorer, stats, threads, size, false},
    _size{size},
    _slot{StatsSlot(scorer)} {
  SDB_ASSERT(size != 0);
  _stats = stats.Allocate(_slot * size);
}

void ByTermsCollector::Finish(StatsArena& stats) {
  const auto field = _counters.TotalField();
  for (size_t i = 0; i != _size; ++i) {
    const auto term = _counters.TotalTerm(i);
    _scorer->collect(Mutable(_stats) + i * _slot, &field, &term, stats);
  }
}

void SlotsCollector::Finish(StatsArena& stats) {
  const auto field = _counters.TotalField();
  auto* const slot = Mutable(_stats);
  for (size_t i = 0, n = _counters.Terms(); i != n; ++i) {
    const auto term = _counters.TotalTerm(i);
    if (term.docs_with_term == 0) {
      continue;
    }
    _scorer->collect(slot, &field, &term, stats);
  }
}

template<typename Visitor>
void ExpandedSlotsCollector::WalkExpanded(Visitor&& visitor) const {
  struct OrderedTerm {
    uint64_t head;
    const Terms::value_type* entry;
  };
  const auto threads = _counters.Threads();
  Terms merged;
  std::vector<OrderedTerm> ordered;
  for (size_t i = 0; i != _expanded_size; ++i) {
    const auto* terms = OnlyFilled(
      threads, [&](size_t t) -> const Terms& { return Expanded(t, i); });
    if (!terms) {
      merged.clear();
      for (uint32_t t = 0; t != threads; ++t) {
        for (const auto& [term, counter] : Expanded(t, i)) {
          Accumulate(merged[term], counter);
        }
      }
      terms = &merged;
    }
    ordered.clear();
    ordered.reserve(terms->size());
    for (const auto& entry : *terms) {
      ordered.emplace_back(HeadAt(entry.first, 0), &entry);
    }
    ordering::UnstableSort(
      std::span{ordered}, [](const OrderedTerm& lhs, const OrderedTerm& rhs) {
        return lhs.head != rhs.head ? lhs.head < rhs.head
                                    : lhs.entry->first < rhs.entry->first;
      });
    for (const auto& term : ordered) {
      visitor(term.entry->first, term.entry->second);
    }
  }
}

void ExpandedSlotsCollector::VisitExpanded(
  absl::FunctionRef<void(bytes_view term, const TermCollector& counts)> visitor)
  const {
  WalkExpanded(visitor);
}

void ExpandedSlotsCollector::Finish(StatsArena& stats) {
  SlotsCollector::Finish(stats);
  const auto field = _counters.TotalField();
  auto* const slot = Mutable(_stats);
  WalkExpanded([&](bytes_view, const TermCollector& counts) {
    _scorer->collect(slot, &field, &counts, stats);
  });
}

void AllCollector::Finish(StatsArena& stats) {
  _scorer->collect(Mutable(_stats), nullptr, nullptr, stats);
}

void CompoundCollector::Finish(StatsArena& stats) {
  for (auto& child : _children) {
    if (child != nullptr) {
      child->Finish(stats);
    }
  }
}

}  // namespace irs
