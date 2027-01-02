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

#include "server/execution/index_scan/deferred_check.hpp"

#include <algorithm>
#include <utility>

#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/filters/geo.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/index_scan/state.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/filter/expression_filter.hpp"

namespace sdb::connector {

DeferredCheck Split(const irs::Filter& source, irs::field_id column,
                    const duckdb::LogicalType& type, std::string_view name,
                    duckdb::scalar_function_t function,
                    std::unique_ptr<duckdb::FunctionData> bind,
                    duckdb::init_local_state_t init) {
  duckdb::ScalarFunction fn(duckdb::Identifier{name}, {type},
                            duckdb::LogicalType::BOOLEAN, std::move(function));
  fn.SetInitStateCallback(init);
  fn.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
  std::vector<std::unique_ptr<duckdb::Expression>> children;
  children.emplace_back(
    std::make_unique<duckdb::BoundReferenceExpression>(type, 0ULL));
  auto expr = std::make_unique<duckdb::BoundFunctionExpression>(
    duckdb::BoundScalarFunction(fn), std::move(children), std::move(bind));
  return {
    .source = &source,
    .column = column,
    .type = type,
    .check = std::make_shared<const duckdb::ExpressionFilter>(std::move(expr))};
}

std::vector<DeferredCheck> MakeChecks(irs::Deferral deferral) {
  std::vector<DeferredCheck> checks;
  checks.reserve(deferral.filters.size());
  for (auto& deferred : deferral.filters) {
    const auto& source = *deferred.filter;
    switch (deferred.kind) {
      case irs::DeferredKind::Phrase:
        checks.emplace_back(MakePhraseCheck(std::move(deferred.owned),
                                            deferred.column, deferred.type,
                                            deferral.segments));
        break;
      case irs::DeferredKind::Wildcard:
        checks.emplace_back(
          MakeWildcardCheck(source, deferred.column, deferred.type));
        break;
      case irs::DeferredKind::Geo:
        checks.emplace_back(MakeGeoCheck(
          source, irs::utils::downCast<irs::GeoFilter>(source).options(),
          deferred.column, deferred.type));
        break;
      case irs::DeferredKind::GeoDistance:
        checks.emplace_back(MakeGeoCheck(
          source,
          irs::utils::downCast<irs::GeoDistanceFilter>(source).options(),
          deferred.column, deferred.type));
        break;
    }
  }
  return checks;
}

void AddDeferredChecks(ScanGlobalState& state,
                       std::span<const DeferredCheck> checks) {
  if (checks.empty()) {
    return;
  }
  for (const auto& check : checks) {
    auto& cf = state.col_filters.emplace_back();
    cf.field = check.column;
    cf.filter = check.check.get();
    cf.type = check.type;
    cf.row_gather = true;
  }
  auto& filters = state.col_filters;
  const auto added = filters.end() - checks.size();
  const auto first_throwing = std::find_if(
    filters.begin(), added, [](const ScanGlobalState::ColFilter& cf) {
      return !cf.is_score &&
             irs::utils::downCast<duckdb::ExpressionFilter>(*cf.filter)
               .expr->CanThrow();
    });
  std::rotate(first_throwing, added, filters.end());
}

}  // namespace sdb::connector
