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

#include <span>
#include <vector>

#include "iresearch/search/filters/filter.hpp"
#include "iresearch/utils/assert.hpp"

namespace irs {

bool HoldsOnly(const SegmentView& segment, const TermReader& present,
               std::span<const DictMember> kinds);

class Candidates;

struct CandidatesOptions {
  using FilterType = Candidates;

  std::vector<DictMember> kinds;
  Filter::ptr condition;

  bool operator==(const CandidatesOptions& rhs) const noexcept {
    SDB_ASSERT(condition && rhs.condition);
    return kinds == rhs.kinds && *condition == *rhs.condition;
  }
};

class Candidates final : public FilterWithField<CandidatesOptions> {
 public:
  Candidates() noexcept { *mutable_dict() = JsonLayout::kPresent; }

  QueryBuilder::ptr PrepareSegment(const SegmentView& segment,
                                   const PrepareContext& ctx) const final;

  bool Prefetch(const SegmentView& segment, bool wait) const final;

  void VisitChildren(ChildVisitor visit) final {
    visit(mutable_options()->condition, false);
  }
};

}  // namespace irs
