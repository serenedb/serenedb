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

#include <absl/algorithm/container.h>

#include <limits>
#include <optional>

#include "iresearch/formats/column/output.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/index_scan/bind.hpp"
#include "server/execution/index_scan/function.hpp"
#include "server/execution/index_scan/plan.hpp"
#include "server/optimizer/column_lifetime_analyzer.hpp"
#include "server/optimizer/type_pushdown.hpp"
#include "server/planner/expression/barrier.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/operator/get.hpp"

namespace sdb::connector {
namespace {

std::optional<irs::ScanColumn> PushedOutputOf(const duckdb::Expression& expr) {
  const auto function = duckdb::ExpressionFilter::GetColumnFunction(expr);
  if (!function) {
    return std::nullopt;
  }
  if (function->output != irs::ColumnOutput::Substring) {
    return irs::ScanColumn{function->output};
  }
  constexpr int64_t kMax = std::numeric_limits<uint32_t>::max();
  const auto first = function->first;
  const auto count = function->count;
  if (first < 1 || first > kMax || count < 0 || first - 1 > kMax - count) {
    return std::nullopt;
  }
  return irs::ScanColumn{irs::ColumnOutput::Substring,
                         static_cast<uint32_t>(first - 1),
                         static_cast<uint32_t>(count)};
}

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
      if (exact && collector_enforces && !bind.score.guards_barrier) {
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

bool ReadsSeveralColumns(const duckdb::Expression& expr) {
  std::optional<duckdb::ColumnBinding> first;
  bool several = false;
  duckdb::ExpressionIterator::VisitExpression<duckdb::BoundColumnRefExpression>(
    expr, [&](const duckdb::BoundColumnRefExpression& column) {
      several |= first && *first != column.Binding();
      first = column.Binding();
    });
  return several;
}

duckdb::ExpressionBarrier::Levels LevelsOf(const duckdb::TableFilter& filter) {
  return duckdb::ExpressionBarrier::LevelsOf(
    *duckdb::ExpressionFilter::GetExpressionFilter(filter, "LevelsOf").expr);
}

bool IsScore(const ScanBindData& bind, const duckdb::ColumnIndex& column) {
  const auto index = column.GetPrimaryIndex();
  return index < bind.columns.ids.size() &&
         bind.columns.ids[index] == kInvertedIndexScoreId;
}

bool FiltersRows(const ScanBindData& bind) {
  const auto& [filter, index_only, duals, deferred, filter_scorers,
               row_filters] = bind.search;
  return !row_filters.empty() ||
         absl::c_any_of(
           duals, [](const auto& dual) { return dual.columns.size() > 1; }) ||
         (bind.plan_cache.deferred &&
          absl::c_any_of(bind.plan_cache.deferred->conjuncts,
                         [](const auto& conjunct) {
                           return ReadsSeveralColumns(*conjunct);
                         }));
}

bool FiltersUnstoredColumn(const ScanBindData& bind,
                           const duckdb::LogicalGet& get,
                           const duckdb::Expression& barrier) {
  const auto level = duckdb::ExpressionBarrier::Level(barrier);
  return absl::c_any_of(get.table_filters, [&](const auto& entry) {
    const auto& column = get.GetColumnIds()[entry.GetIndex()];
    return !IsScore(bind, column) && !IsStoreServed(bind, column) &&
           LevelsOf(entry.Filter()).lowest < level &&
           (!column.HasPrimaryIndex() || duckdb::ExpressionBarrier::WaitsFor(
                                           barrier, column.GetPrimaryIndex()));
  });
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
  auto& bind = irs::utils::downCast<ScanBindData>(*get.bind_data);
  std::vector<duckdb::ColumnBinding> bindings;
  duckdb::ColumnLifetimeAnalyzer::ExtractColumnBindings(expr, bindings);
  if (bindings.empty()) {
    return false;
  }
  const auto& column_ids = get.GetColumnIds();
  if (bindings[0].column_index >= column_ids.size()) {
    return false;
  }
  const auto level = duckdb::ExpressionBarrier::Level(expr);
  if (level != 0 &&
      (FiltersRows(bind) || FiltersUnstoredColumn(bind, get, expr))) {
    return false;
  }
  const auto column = bindings[0].column_index;
  const auto col_idx = column_ids[column].GetPrimaryIndex();
  if (col_idx >= bind.columns.ids.size()) {
    return false;
  }
  const auto col_id = bind.columns.ids[col_idx];
  // the scan tests the score first
  const bool pushed =
    col_id == kInvertedIndexScoreId
      ? absl::c_none_of(get.table_filters,
                        [&](const auto& entry) {
                          return entry.GetIndex() != column &&
                                 LevelsOf(entry.Filter()).lowest < level;
                        })
      : bind.relation.Reads(col_id);
  bind.score.guards_barrier |= pushed && level != 0;
  return pushed;
}

bool PushBarrierToRows(duckdb::LogicalGet& get,
                       const duckdb::Expression& expr) {
  auto& bind = irs::utils::downCast<ScanBindData>(*get.bind_data);
  const auto level = duckdb::ExpressionBarrier::Level(expr);
  if (level == 0 || !FiltersRows(bind) || expr.IsVolatile() ||
      expr.HasParameter() || expr.HasSubquery() || ReadsSeveralColumns(expr) ||
      FiltersUnstoredColumn(bind, get, expr) ||
      absl::c_any_of(get.table_filters, [&](const auto& entry) {
        return LevelsOf(entry.Filter()).highest > level;
      })) {
    return false;
  }
  std::vector<duckdb::ColumnBinding> bindings;
  duckdb::ColumnLifetimeAnalyzer::ExtractColumnBindings(expr, bindings);
  if (bindings.empty()) {
    return false;
  }
  const auto& column = get.GetColumnIds()[bindings[0].column_index];
  if (column.HasChildren() || !IsStoreServed(bind, column)) {
    return false;
  }
  const auto index = column.GetPrimaryIndex();
  auto filter = expr.Copy();
  duckdb::ExpressionIterator::VisitExpressionMutable<
    duckdb::BoundColumnRefExpression>(
    filter, [](duckdb::BoundColumnRefExpression& ref,
               std::unique_ptr<duckdb::Expression>& child) {
      child = std::make_unique<duckdb::BoundReferenceExpression>(
        ref.GetAlias(), ref.GetReturnType(), duckdb::idx_t{0});
    });
  bind.search.row_filters.push_back({
    .columns = {bind.columns.ids[index]},
    .types = {bind.columns.types[index]},
    .filter = std::make_shared<duckdb::ExpressionFilter>(std::move(filter)),
  });
  bind.score.guards_barrier = true;
  return true;
}

bool IResearchPushdownProjectionExpression(
  duckdb::ClientContext&,
  const duckdb::TableFunctionProjectionExpressionInput& input) {
  auto& bind = irs::utils::downCast<ScanBindData>(*input.get.bind_data);
  if (bind.ts_dict.Active() || bind.IsViewBacked()) {
    return false;
  }
  const auto output = PushedOutputOf(input.expr);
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
