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

#include <span>

#include "iresearch/search/detail/collectors.hpp"
#include "iresearch/search/detail/multiterm_collector.hpp"
#include "iresearch/utils/arena_allocator.hpp"

namespace irs {
namespace {

explain::SlotStats FieldTotalOf(const FieldPrepareCollector& collector,
                                field_id field) {
  const auto total = collector.FieldTotal();
  return {
    .field = field,
    .docs_with_field = total.docs_with_field,
    .total_term_freq = total.total_term_freq,
  };
}

explain::TermStats TermOf(ArenaAllocator& arena, bytes_view term,
                          const TermCollector& counts) {
  return {
    .term = ArenaString(arena, term),
    .docs_with_term = counts.docs_with_term,
    .total_term_freq = counts.total_term_freq,
  };
}

std::span<const explain::TermStats> OneTerm(ArenaAllocator& arena,
                                            bytes_view term,
                                            const TermCollector& counts) {
  return {ArenaNew<explain::TermStats>(arena, TermOf(arena, term, counts)), 1};
}

void AppendSlots(size_t count, auto&& total, PrepareCollector::TermAt term,
                 ArenaAppender<explain::TermStats>& terms,
                 ArenaAllocator& arena) {
  for (size_t i = 0; i != count; ++i) {
    const auto counts = total(i);
    if (counts.docs_with_term != 0) {
      terms.push_back(TermOf(arena, term(i), counts));
    }
  }
}

}  // namespace

void ByTermsCollector::Describe(field_id field, TermAt term,
                                explain::StatsIndex& out) const {
  const auto base = FieldTotalOf(*this, field);
  for (size_t i = 0; i != _size; ++i) {
    auto stats = base;
    stats.terms = OneTerm(out.Arena(), term(i), TermTotal(i));
    out.Set(Record(i).stats, stats);
  }
}

void SlotsCollector::Describe(field_id field, TermAt term,
                              explain::StatsIndex& out) const {
  auto stats = FieldTotalOf(*this, field);
  ArenaAppender<explain::TermStats> terms{out.Arena()};
  AppendSlots(
    _counters.Terms(), [&](size_t i) { return TermTotal(i); }, term, terms,
    out.Arena());
  stats.terms = terms.Finish();
  out.Set(Record().stats, stats);
}

void ExpandedSlotsCollector::Describe(field_id field, TermAt term,
                                      explain::StatsIndex& out) const {
  auto stats = FieldTotalOf(*this, field);
  ArenaAppender<explain::TermStats> terms{out.Arena()};
  AppendSlots(
    _counters.Terms(), [&](size_t i) { return TermTotal(i); }, term, terms,
    out.Arena());
  VisitExpanded([&](bytes_view expanded, const TermCollector& counts) {
    terms.push_back(TermOf(out.Arena(), expanded, counts));
  });
  stats.terms = terms.Finish();
  out.Set(Record().stats, stats);
}

void PrepareCollector::Describe(field_id field, TermAt,
                                explain::StatsIndex& out) const {
  out.Set(Record().stats, {.field = field});
}

void MultiTermCollector::Describe(field_id field, TermAt,
                                  explain::StatsIndex& out) const {
  const auto base = FieldTotalOf(*this, field);
  VisitTerms(
    [&](bytes_view term, const TermCollector& counts, const byte_type* slot) {
      auto stats = base;
      stats.terms = OneTerm(out.Arena(), term, counts);
      out.Set(slot, stats);
    });
}

void BlendedTermsCollector::Describe(field_id field, TermAt,
                                     explain::StatsIndex& out) const {
  auto stats = FieldTotalOf(*this, field);
  stats.blended = true;
  stats.terms = OneTerm(out.Arena(), {}, Blended());
  out.Set(Record().stats, stats);
}

}  // namespace irs
