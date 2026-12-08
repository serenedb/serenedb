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

#include "wildcard_filter.hpp"

#include "iresearch/search/detail/term_acceptor.hpp"
#include "iresearch/search/filters/field_target.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/wildcard_utils.hpp"

namespace irs {

QueryBuilder::ptr ByWildcard::PrepareSegment(const SegmentView&,
                                             const PrepareContext&) const {
  THROW_SQL_ERROR(
    ERR_MSG("ByWildcard must be lowered by the optimizer before prepare"));
}

Filter::ptr LowerWildcard(TrackedAllocator<> alloc, irs::field_id id,
                          DictRef dict, const ByWildcardOptions& options,
                          score_t boost) {
  const FieldTarget target{.alloc = alloc,
                           .id = id,
                           .dict = dict,
                           .boost = boost,
                           .merge = options.merge};
  TrackedBstring buf{TrackedAllocator<byte_type>{alloc}};
  return ExecuteWildcard(
    buf, options.term, options.bytes,
    [&](bytes_view term) { return target.Term(term); },
    [&](bytes_view prefix) { return target.Prefix(prefix); },
    [&](bytes_view pattern) {
      return target.Automaton(pattern, WildcardPattern(options.bytes));
    });
}

Filter::ptr CreateByWildcard(TrackedAllocator<> alloc, irs::field_id id,
                             DictRef dict, bytes_view term, score_t boost,
                             bool bytes) {
  auto filter = MakeTrackedObject<ByWildcard>(alloc);
  *filter->mutable_field_id() = id;
  *filter->mutable_dict() = dict;
  filter->mutable_options()->term = term;
  filter->mutable_options()->bytes = bytes;
  filter->SetBoost(boost);
  return filter;
}

TermPredicate::ptr ByWildcard::CompileTermPredicate() const {
  const auto alloc = get_allocator();
  const TrackedAllocator<byte_type> bytes{alloc};
  TrackedBstring buf{bytes};
  return ExecuteWildcard(
    buf, options().term, options().bytes,
    [&](bytes_view term) -> TermPredicate::ptr {
      return MakeTermPredicate(
        alloc, [term = TrackedBstring{term, bytes}](bytes_view key) {
          return key == term;
        });
    },
    [&](bytes_view prefix) -> TermPredicate::ptr {
      return MakeTermPredicate(
        alloc, [prefix = TrackedBstring{prefix, bytes}](bytes_view key) {
          return key.starts_with(prefix);
        });
    },
    [&](bytes_view pattern) -> TermPredicate::ptr {
      const auto source =
        MakePatternSource(pattern, WildcardPattern(options().bytes), alloc);
      return source->ok() ? source->Predicate(alloc) : nullptr;
    });
}

}  // namespace irs
