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

#include <iresearch/optimizer/column_lifetime_analyzer.hpp>
#include <iresearch/optimizer/type_pushdown.hpp>
#include <iresearch/planner/expression/bound_conjunction_expression.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/planner/operator/logical_get.hpp>
#include <iresearch/utils/down_cast.hpp>

#include "connector/scan/scan_bind.hpp"
#include "connector/scan/scan_function.hpp"

namespace sdb::connector {
namespace {

bool ScoreFloorApplies(const ScanBindData& bind) {
  if (bind.score.text) {
    return true;
  }
  return bind.score.vector &&
         bind.score.vector->score_emit == ScoreEmit::Identity &&
         bind.score.vector->quant == irs::VectorQuantization::None;
}

duckdb::TableFilterPushdown HandleScoreFilter(ScanBindData& bind,
                                              duckdb::TableFilter& filter) {
  auto& expr_filter =
    duckdb::ExpressionFilter::GetExpressionFilter(filter, "HandleScoreFilter");
  const bool deferred_checks =
    !bind.search.deferred.empty() ||
    (bind.plan_cache.deferred && bind.DefersChecks());
  if (deferred_checks && expr_filter.expr->CanThrow()) {
    return duckdb::TableFilterPushdown::Reject;
  }
  std::vector<std::unique_ptr<duckdb::Expression>> conjuncts;
  if (expr_filter.expr->GetExpressionClass() ==
        duckdb::ExpressionClass::BOUND_CONJUNCTION &&
      expr_filter.expr->GetExpressionType() ==
        duckdb::ExpressionType::CONJUNCTION_AND) {
    conjuncts =
      std::move(irs::utils::downCast<duckdb::BoundConjunctionExpression>(
                  *expr_filter.expr)
                  .GetChildrenMutable());
  } else {
    conjuncts.push_back(std::move(expr_filter.expr));
  }
  const bool collector_enforces = bind.score.top_k.has_value();
  std::vector<std::unique_ptr<duckdb::Expression>> residue;
  for (auto& conjunct : conjuncts) {
    if (duckdb::ExpressionFilter::GetOptionalDynamicFilterData(*conjunct)) {
      if (!collector_enforces) {
        residue.push_back(std::move(conjunct));
      }
      continue;
    }
    if (ScoreFloorApplies(bind)) {
      bool exact = false;
      const auto floor = StaticScoreFloor(*conjunct, exact);
      bind.score.static_floor = std::max(bind.score.static_floor, floor);
      if (exact && collector_enforces) {
        continue;
      }
    }
    residue.push_back(std::move(conjunct));
  }
  if (residue.empty()) {
    return duckdb::TableFilterPushdown::Drop;
  }
  if (residue.size() == 1) {
    expr_filter.expr = std::move(residue.front());
  } else {
    auto conj = std::make_unique<duckdb::BoundConjunctionExpression>(
      duckdb::ExpressionType::CONJUNCTION_AND);
    conj->GetChildrenMutable() = std::move(residue);
    expr_filter.expr = std::move(conj);
  }
  return duckdb::TableFilterPushdown::BeforeLimit;
}

}  // namespace

bool IResearchSupportsPushdownExtract(const duckdb::FunctionData& bind_data_p,
                                      const duckdb::LogicalIndex& col_idx) {
  const auto& bind = irs::utils::downCast<ScanBindData>(bind_data_p);
  if (!bind.relation.IsIndex()) {
    return false;
  }
  const auto bind_col = col_idx.index;
  if (bind_col >= bind.columns.ids.size()) {
    return false;
  }
  const auto type_id = bind.columns.types[bind_col].id();
  if (type_id != duckdb::LogicalTypeId::VARIANT &&
      type_id != duckdb::LogicalTypeId::STRUCT) {
    return false;
  }
  const auto* info =
    bind.relation.config->FindColumnInfo(bind.columns.ids[bind_col]);
  return info && info->store_values;
}

duckdb::TableFilterPushdown IResearchSupportsPushdownFilter(
  duckdb::FunctionData& bind_data_p, duckdb::idx_t col_idx,
  duckdb::TableFilter& filter) {
  auto& bind = irs::utils::downCast<ScanBindData>(bind_data_p);
  if (col_idx >= bind.columns.ids.size()) {
    return duckdb::TableFilterPushdown::Reject;
  }
  const auto col_id = bind.columns.ids[col_idx];
  if (col_id == kInvertedIndexScoreId) {
    return HandleScoreFilter(bind, filter);
  }
  if (col_id > kMaxRealColumnIdValue) {
    return bind.relation.StoresExpression(col_id)
             ? duckdb::TableFilterPushdown::BeforeLimit
             : duckdb::TableFilterPushdown::Reject;
  }
  if (bind.relation.Stores(col_id)) {
    return duckdb::TableFilterPushdown::BeforeLimit;
  }
  if (!bind.lookup.supports_filters) {
    return duckdb::TableFilterPushdown::Reject;
  }
  return bind.score.vector ? duckdb::TableFilterPushdown::BeforeLimit
                           : duckdb::TableFilterPushdown::AfterLimit;
}

bool IResearchPushdownExpression(duckdb::ClientContext&,
                                 const duckdb::LogicalGet& get,
                                 duckdb::Expression& expr) {
  const auto& bind = irs::utils::downCast<ScanBindData>(*get.bind_data);
  std::vector<duckdb::ColumnBinding> bindings;
  duckdb::ColumnLifetimeAnalyzer::ExtractColumnBindings(expr, bindings);
  if (bindings.empty()) {
    return false;
  }
  const auto& column_ids = get.GetColumnIds();
  if (bindings[0].column_index >= column_ids.size()) {
    return false;
  }
  const auto col_idx = column_ids[bindings[0].column_index].GetPrimaryIndex();
  if (col_idx >= bind.columns.ids.size()) {
    return false;
  }
  const auto col_id = bind.columns.ids[col_idx];
  if (col_id == kInvertedIndexScoreId) {
    return true;
  }
  return bind.relation.Reads(col_id);
}

bool IResearchPushdownProjectionExpression(
  duckdb::ClientContext&,
  const duckdb::TableFunctionProjectionExpressionInput& input) {
  auto& bind = irs::utils::downCast<ScanBindData>(*input.get.bind_data);
  if (bind.ts_dict.Active() || bind.IsViewBacked()) {
    return false;
  }
  const auto output = irs::ScanColumn::Of(input.expr);
  const auto& column = input.get.GetColumnIds()[input.column_index];
  if (!output || column.HasChildren()) {
    return false;
  }
  const auto filter =
    input.get.table_filters.TryGetFilterByColumnIndex(input.column_index);
  if (filter && !AnswersFilter(*output, *filter)) {
    return false;
  }
  const auto bind_column = column.GetPrimaryIndex();
  auto& columns = bind.columns;
  if (bind_column >= columns.ids.size() ||
      !bind.relation.Reads(columns.ids[bind_column])) {
    return false;
  }
  SDB_ASSERT(!columns.Output(bind_column).Derived());
  columns.pushed.resize(columns.ids.size());
  columns.pushed[bind_column] = {
    .output = *output,
    .name = duckdb::PushedColumnName(input.expr, input.get.names[bind_column])};
  return true;
}

}  // namespace sdb::connector
