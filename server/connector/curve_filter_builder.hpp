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

#include <absl/functional/function_ref.h>

#include "connector/search_filter_builder.hpp"

namespace sdb::connector {

bool ClaimCurveMatch(duckdb::ClientContext& context, irs::BooleanFilter& root,
                     std::vector<std::unique_ptr<duckdb::Expression>>& filters,
                     size_t index, const ExpressionGetter& expressions);

struct CurveRange {
  std::unique_ptr<duckdb::Expression> component;
  const duckdb::Expression* lower;
  const duckdb::Expression* upper;
  bool lower_inclusive;
  bool upper_inclusive;
};

using NormalizeComponent =
  absl::FunctionRef<std::unique_ptr<duckdb::Expression>(
    const duckdb::Expression&)>;

bool AddCartesianCandidates(
  duckdb::ClientContext& context, irs::BooleanFilter& root,
  std::span<const std::unique_ptr<duckdb::Expression>> filters,
  const duckdb::Expression& key, irs::field_id field,
  NormalizeComponent normalize);

std::vector<CurveRange> CollectCurveRanges(
  std::span<const std::unique_ptr<duckdb::Expression>> conjuncts,
  NormalizeComponent normalize);

bool AddCurveRangeCandidates(duckdb::ClientContext& context,
                             irs::BooleanFilter& root,
                             std::span<const CurveRange> ranges,
                             const duckdb::Expression& key,
                             irs::field_id field);

}  // namespace sdb::connector
