////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2019 ArangoDB GmbH, Cologne, Germany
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

#pragma once

#include <memory>
#include <utility>

#include "filter.hpp"
#include "iresearch/search/detail/term_acceptor.hpp"
#include "iresearch/search/filters/field_target.hpp"
#include "iresearch/utils/levenshtein_acceptor.hpp"
#include "iresearch/utils/levenshtein_default_pdp.hpp"
#include "iresearch/utils/levenshtein_utils.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

class ByEditDistance;
class LevenshteinAutomatonFilter;
struct FilterVisitor;
struct PayAttr;

struct ByEditDistanceAllOptions {
  using pdp_f = const ParametricDescription& (*)(uint8_t, bool);

  explicit ByEditDistanceAllOptions(TrackedAllocator<> alloc)
    : term{TrackedAllocator<byte_type>{alloc}},
      prefix{TrackedAllocator<byte_type>{alloc}} {}

  TrackedBstring term;

  TrackedBstring prefix;

  pdp_f provider{};

  uint8_t max_distance{0};

  bool with_transpositions{false};

  bool starts_with{false};

  bool bytes{false};
};

struct ByEditDistanceOptions : ByEditDistanceAllOptions {
  using FilterType = ByEditDistance;

  explicit ByEditDistanceOptions(TrackedAllocator<> alloc)
    : ByEditDistanceAllOptions{alloc} {}

  size_t max_terms{};
  ScoreMergeType merge{ScoreMergeType::Max};

  bool operator==(const ByEditDistanceOptions& rhs) const noexcept {
    return term == rhs.term && prefix == rhs.prefix &&
           max_distance == rhs.max_distance &&
           with_transpositions == rhs.with_transpositions &&
           starts_with == rhs.starts_with && bytes == rhs.bytes &&
           max_terms == rhs.max_terms && merge == rhs.merge;
  }
};

template<typename Invalid, typename Term, typename Levenshtein>
auto ExecuteLevenshtein(uint8_t max_distance,
                        ByEditDistanceAllOptions::pdp_f provider,
                        bool with_transpositions, const bytes_view prefix,
                        const bytes_view target, Invalid&& inv, Term&& t,
                        Levenshtein&& lev) {
  if (!provider) {
    provider = &DefaultPDP;
  }

  if (0 == max_distance) {
    return t();
  }

  SDB_ASSERT(provider);
  const auto& d = (*provider)(max_distance, with_transpositions);

  if (!d) {
    return inv();
  }

  return lev(d, prefix, target);
}

class ByEditDistance final : public FilterWithField<ByEditDistanceOptions> {
 public:
  using FilterWithField::FilterWithField;

  QueryBuilder::ptr PrepareSegment(const SegmentView& segment,
                                   const PrepareContext& ctx) const final;

  TermPredicate::ptr CompileTermPredicate() const final;
};

struct LevenshteinAutomatonOptions {
  using FilterType = LevenshteinAutomatonFilter;

  TrackedBstring target;
  std::shared_ptr<const LevenshteinAcceptor> parametric;
  TermAcceptorSource::ptr source;
  ByEditDistanceAllOptions::pdp_f provider{};
  uint32_t utf8_target_size{1};
  byte_type no_distance{1};
  bool with_transpositions{false};
  bool starts_with{false};
  bool bytes{false};
  bool with_ties{false};
  size_t max_terms{};
  ScoreMergeType merge{ScoreMergeType::Max};

  explicit LevenshteinAutomatonOptions(TrackedAllocator<> alloc)
    : target{TrackedAllocator<byte_type>{alloc}} {}
  LevenshteinAutomatonOptions(TrackedAllocator<> alloc,
                              const ParametricDescription& d,
                              ByEditDistanceAllOptions::pdp_f provider,
                              bool with_transpositions, bool starts_with,
                              bool bytes, bytes_view prefix, bytes_view term,
                              size_t max_terms);
  LevenshteinAutomatonOptions(TrackedAllocator<>, const ParametricDescription&&,
                              ByEditDistanceAllOptions::pdp_f, bool, bool, bool,
                              bytes_view, bytes_view, size_t) = delete;

  bool operator==(const LevenshteinAutomatonOptions& rhs) const noexcept {
    return target == rhs.target && utf8_target_size == rhs.utf8_target_size &&
           no_distance == rhs.no_distance &&
           with_transpositions == rhs.with_transpositions &&
           starts_with == rhs.starts_with && bytes == rhs.bytes &&
           with_ties == rhs.with_ties && max_terms == rhs.max_terms &&
           merge == rhs.merge;
  }
};

class LevenshteinAutomatonFilter final
  : public FilterWithField<LevenshteinAutomatonOptions> {
 public:
  using FilterWithField::FilterWithField;

  static QueryBuilder::ptr PrepareSegment(
    const SegmentView& segment, const PrepareContext& ctx, irs::field_id id,
    DictRef dict, const LevenshteinAutomatonOptions& options, score_t boost);

  static field_visitor visitor(const LevenshteinAutomatonOptions& options,
                               ArenaAllocator& arena);

  QueryBuilder::ptr PrepareSegment(const SegmentView& segment,
                                   const PrepareContext& ctx) const final;

  PrepareCollector::ptr MakeCollectorImpl(const Scorer* scorer,
                                          StatsArena& stats,
                                          uint32_t threads) const final;

  TermPredicate::ptr CompileTermPredicate() const final;

  TermIterator::ptr CompileTermIterator(const TermReader& reader,
                                        ArenaAllocator& arena) const final;
};

Filter::ptr LowerLevenshtein(TrackedAllocator<> alloc, irs::field_id id,
                             DictRef dict, const ByEditDistanceOptions& opts,
                             score_t boost);

Filter::ptr LowerExactLevenshtein(const FieldTarget& target,
                                  const ByEditDistanceOptions& opts);

Filter::ptr LowerScoredExactLevenshtein(const FieldTarget& target,
                                        const ByEditDistanceOptions& opts);

}  // namespace irs
