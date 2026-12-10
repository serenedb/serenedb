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

#include "iresearch/search/filters/filter.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/tracked.hpp"
#include "iresearch/utils/wildcard_utils.hpp"

namespace irs {

class ByWildcard;

inline bytes_view Unescape(bytes_view in, TrackedBstring& out) {
  out.reserve(in.size());

  bool copy = true;
  for (byte_type c : in) {
    copy = c == WildcardMatch::kEscape ? !copy : true;
    if (copy) {
      out.push_back(c);
    }
  }

  return out;
}

template<typename Term, typename Prefix, typename WildCard>
auto ExecuteWildcard(TrackedBstring& buf, bytes_view term, bool bytes, Term&& t,
                     Prefix&& p, WildCard&& w) {
  switch (ComputeWildcardType(term, bytes)) {
    case WildcardType::TermEscaped:
      term = Unescape(term, buf);
      [[fallthrough]];
    case WildcardType::Term:
      return t(term);
    case WildcardType::PrefixEscaped:
      return p(Unescape(ExtractWildcardPrefix(term), buf));
    case WildcardType::Prefix:
      return p(ExtractWildcardPrefix(term));
    case WildcardType::Wildcard:
      return w(term);
  }
}

struct ByWildcardFilterOptions {
  TrackedBstring term;
  bool bytes{false};

  explicit ByWildcardFilterOptions(TrackedAllocator<> alloc)
    : term{TrackedAllocator<byte_type>{alloc}} {}
  ByWildcardFilterOptions(TrackedAllocator<> alloc, bytes_view pattern,
                          bool bytes = false)
    : term{pattern, TrackedAllocator<byte_type>{alloc}}, bytes{bytes} {}

  bool operator==(const ByWildcardFilterOptions& rhs) const noexcept {
    return term == rhs.term && bytes == rhs.bytes;
  }
};

struct ByWildcardOptions : ByWildcardFilterOptions {
  using FilterType = ByWildcard;
  using filter_options = ByWildcardFilterOptions;
  using ByWildcardFilterOptions::ByWildcardFilterOptions;

  ScoreMergeType merge{ScoreMergeType::Max};

  bool operator==(const ByWildcardOptions& rhs) const noexcept = default;
};

Filter::ptr CreateByWildcard(TrackedAllocator<> alloc, irs::field_id id,
                             DictRef dict, bytes_view term,
                             score_t boost = kNoBoost, bool bytes = false);

Filter::ptr LowerWildcard(TrackedAllocator<> alloc, irs::field_id id,
                          DictRef dict, const ByWildcardOptions& options,
                          score_t boost);

class ByWildcard final : public FilterWithField<ByWildcardOptions> {
 public:
  explicit ByWildcard(TrackedAllocator<> alloc) noexcept
    : FilterWithField{alloc} {
    SetScorer(&DefaultConstScore());
  }

  QueryBuilder::ptr PrepareSegment(const SegmentView& segment,
                                   const PrepareContext& ctx) const final;

  TermPredicate::ptr CompileTermPredicate() const final;
};

}  // namespace irs
