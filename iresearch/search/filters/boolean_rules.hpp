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

#include <array>
#include <cstdint>
#include <optional>

#include "iresearch/index/field_meta.hpp"
#include "iresearch/search/filters/boolean_filter.hpp"
#include "iresearch/search/filters/filter_optimizer.hpp"

namespace irs::optimizer {

void InitBooleanNormalizeTerms();
void InitBooleanMinShouldMatch();
void InitBooleanAbsorb();
void InitBooleanDedup();
void InitBooleanNullMarker();
void InitBooleanFlatten();
void InitBooleanSingleClause();

void InitOrAcceptorFusion();

size_t AcceptorRank(const Filter& filter) noexcept;

struct CountTerms {
  enum class Multiplicity : uint8_t {
    None,
    One,
    Many,
  };

  field_id field = field_limits::invalid();
  std::array<Multiplicity, kDictMembers> members{};
  DictLayout layout = DictLayout::String;
  bool split_for_output = false;
};

std::optional<CountTerms> AnalyzeCount(const Filter& filter);

bool CountsFromTerms(const CountTerms& terms, const SegmentView& segment);

bool NormalizeTerms(BooleanFilter& node, bool scored);

void FuseConjunctions(Filter::ptr& root, const OptimizeContext& ctx);

}  // namespace irs::optimizer
