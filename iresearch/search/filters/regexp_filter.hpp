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

#include <memory>

#include "iresearch/search/filters/filter.hpp"
#include "iresearch/utils/regexp_utils.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/system_compiler.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

class ByRegexp;

template<typename Term, typename Prefix, typename Complex>
auto ExecuteRegexp(TrackedBstring& buf, bytes_view pattern, RegexpSyntax syntax,
                   Term&& t, Prefix&& p, Complex&& c) {
  switch (ComputeRegexpType(pattern, syntax)) {
    case RegexpType::LiteralEscaped:
      return t(UnescapeRegexp(pattern, buf));
    case RegexpType::Literal:
      return t(pattern);
    case RegexpType::PrefixEscaped:
      return p(UnescapeRegexp(ExtractRegexpPrefix(pattern), buf));
    case RegexpType::Prefix:
      return p(ExtractRegexpPrefix(pattern));
    case RegexpType::Complex:
      return c(pattern);
    default:
      SDB_UNREACHABLE();
  }
}

struct ByRegexpFilterOptions {
  TrackedBstring pattern;
  RegexpSyntax syntax{RegexpSyntax::Perl};
  bool bytes{false};

  explicit ByRegexpFilterOptions(TrackedAllocator<> alloc)
    : pattern{TrackedAllocator<byte_type>{alloc}} {}
  ByRegexpFilterOptions(TrackedAllocator<> alloc, bytes_view pattern,
                        RegexpSyntax syntax = RegexpSyntax::Perl,
                        bool bytes = false)
    : pattern{pattern, TrackedAllocator<byte_type>{alloc}},
      syntax{syntax},
      bytes{bytes} {}

  bool operator==(const ByRegexpFilterOptions& rhs) const noexcept = default;
};

struct ByRegexpOptions : ByRegexpFilterOptions {
  using FilterType = ByRegexp;
  using filter_options = ByRegexpFilterOptions;
  using ByRegexpFilterOptions::ByRegexpFilterOptions;

  ScoreMergeType merge{ScoreMergeType::Max};

  bool operator==(const ByRegexpOptions& rhs) const noexcept = default;
};

Filter::ptr CreateByRegexp(TrackedAllocator<> alloc, irs::field_id id,
                           DictRef dict, bytes_view pattern,
                           RegexpSyntax syntax = RegexpSyntax::Perl,
                           score_t boost = kNoBoost, bool bytes = false);

Filter::ptr LowerRegexp(TrackedAllocator<> alloc, irs::field_id id,
                        DictRef dict, const ByRegexpOptions& options,
                        score_t boost);

class ByRegexp final : public FilterWithField<ByRegexpOptions> {
 public:
  explicit ByRegexp(TrackedAllocator<> alloc) noexcept
    : FilterWithField{alloc} {
    SetScorer(&DefaultConstScore());
  }

  QueryBuilder::ptr PrepareSegment(const SegmentView& segment,
                                   const PrepareContext& ctx) const final;

  TermPredicate::ptr CompileTermPredicate() const final;
};

}  // namespace irs
