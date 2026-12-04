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

#include "collectors.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/formats/term_reader.hpp"

namespace irs {
namespace {

byte_type* Mutable(const byte_type* stats) noexcept {
  return const_cast<byte_type*>(stats);
}

uint64_t TermOrderKey(bytes_view term) noexcept {
  byte_type key[sizeof(uint64_t)]{};
  std::memcpy(key, term.data(), std::min(term.size(), sizeof(key)));
  return absl::big_endian::Load64(key);
}

uint32_t SlotOf(bytes_view key) noexcept {
  uint32_t slot;
  std::memcpy(&slot, key.data(), sizeof(slot));
  return slot;
}

bytes_view SlotTerm(bytes_view key) noexcept {
  return key.substr(sizeof(uint32_t));
}

}  // namespace

void FieldCollector::Collect(const TermReader& field) noexcept {
  docs_with_field += field.docs_count();
  if (const auto* freq = irs::get<FreqAttr>(field)) {
    total_term_freq += freq->value;
  }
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
  TermMap<TermCollector> merged{_account};
  TrackedVector<std::pair<uint64_t, const TermMap<TermCollector>::value_type*>>
    ordered{_account};
  for (uint32_t i = 0; i != _expanded_size; ++i) {
    const auto* terms = &_threads.front()->terms;
    if (_threads.size() > 1) {
      merged.clear();
      for (const auto& thread : _threads) {
        for (const auto& [key, counter] : thread->terms) {
          if (SlotOf(key) == i) {
            Accumulate(merged[key], counter);
          }
        }
      }
      terms = &merged;
    }
    ordered.clear();
    ordered.reserve(absl::c_count_if(
      *terms, [&](const auto& entry) { return SlotOf(entry.first) == i; }));
    for (const auto& entry : *terms) {
      if (SlotOf(entry.first) == i) {
        ordered.emplace_back(TermOrderKey(SlotTerm(entry.first)), &entry);
      }
    }
    absl::c_sort(ordered, [](const auto& lhs, const auto& rhs) {
      if (lhs.first != rhs.first) {
        return lhs.first < rhs.first;
      }
      return lhs.second->first < rhs.second->first;
    });
    for (const auto& [order, entry] : ordered) {
      visitor(SlotTerm(entry->first), entry->second);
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
  for (auto* child : _children) {
    if (child) {
      child->Finish(stats);
    }
  }
}

}  // namespace irs
