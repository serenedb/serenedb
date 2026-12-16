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

#include "regexp_filter.hpp"

#include "iresearch/search/detail/term_acceptor.hpp"
#include "iresearch/search/filters/field_target.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/regexp_utils.hpp"

namespace irs {

QueryBuilder::ptr ByRegexp::PrepareSegment(const SegmentView&,
                                           const PrepareContext&) const {
  THROW_SQL_ERROR(
    ERR_MSG("ByRegexp must be lowered by the optimizer before prepare"));
}

Filter::ptr LowerRegexp(TrackedAllocator<> alloc, irs::field_id id,
                        DictRef dict, const ByRegexpOptions& options,
                        score_t boost) {
  const FieldTarget target{.alloc = alloc,
                           .id = id,
                           .dict = dict,
                           .boost = boost,
                           .merge = options.merge};
  TrackedBstring buf{TrackedAllocator<byte_type>{alloc}};
  return ExecuteRegexp(
    buf, options.pattern, options.syntax,
    [&](bytes_view term) { return target.Term(term); },
    [&](bytes_view prefix) { return target.Prefix(prefix); },
    [&](bytes_view pattern) {
      return target.Automaton(pattern,
                              RegexpPattern(options.syntax, options.bytes));
    });
}

Filter::ptr CreateByRegexp(TrackedAllocator<> alloc, irs::field_id id,
                           DictRef dict, bytes_view pattern,
                           RegexpSyntax syntax, score_t boost, bool bytes) {
  auto filter = MakeTrackedObject<ByRegexp>(alloc);
  *filter->mutable_field_id() = id;
  *filter->mutable_dict() = dict;
  filter->mutable_options()->pattern = pattern;
  filter->mutable_options()->syntax = syntax;
  filter->mutable_options()->bytes = bytes;
  filter->SetBoost(boost);
  return filter;
}

TermPredicate::ptr ByRegexp::CompileTermPredicate() const {
  const auto alloc = get_allocator();
  const TrackedAllocator<byte_type> bytes{alloc};
  TrackedBstring buf{bytes};
  return ExecuteRegexp(
    buf, options().pattern, options().syntax,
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
      const auto source = MakePatternSource(
        pattern, RegexpPattern(options().syntax, options().bytes), alloc);
      return source->ok() ? source->Predicate(alloc) : nullptr;
    });
}

}  // namespace irs
