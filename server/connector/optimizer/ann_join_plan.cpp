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

#include <iresearch/main/builtins.hpp>
#include <iresearch/planner/expression/bound_cast_expression.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <iresearch/planner/expression/bound_operator_expression.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/planner/expression_iterator.hpp>
#include <iresearch/planner/operator/logical_dependent_join.hpp>
#include <iresearch/planner/operator/logical_filter.hpp>
#include <iresearch/planner/operator/logical_get.hpp>
#include <iresearch/planner/operator/logical_limit.hpp>
#include <iresearch/planner/operator/logical_order.hpp>
#include <iresearch/planner/operator/logical_projection.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <memory>
#include <vector>

#include "connector/column_id.h"
#include "connector/functions/vector.h"
#include "connector/optimizer/iresearch_plan_common.hpp"
#include "connector/scan/scan_ann_join.h"
#include "connector/scan/scan_function.h"

namespace sdb::optimizer {
namespace {

bool AlwaysTrue(const duckdb::Expression* condition) {
  if (!condition) {
    return true;
  }
  if (condition->GetExpressionClass() !=
      duckdb::ExpressionClass::BOUND_CONSTANT) {
    return false;
  }
  const auto& value =
    condition->Cast<duckdb::BoundConstantExpression>().GetValue();
  return value.type() == duckdb::LogicalType::BOOLEAN && !value.IsNull() &&
         value.GetValue<bool>();
}

bool IsCorrelated(const duckdb::Expression& expr) {
  return duckdb::ExpressionIterator::AnyExpression<
    duckdb::BoundColumnRefExpression>(
    expr, [](const auto& ref) { return ref.Depth() != 0; });
}

struct DistanceSides {
  const duckdb::Expression* column = nullptr;
  const duckdb::Expression* value = nullptr;
};

DistanceSides SplitDistance(const duckdb::BoundFunctionExpression& func,
                            duckdb::TableIndex get_index) {
  const auto& children = func.GetChildren();
  if (children.size() != 2) {
    return {};
  }
  for (size_t side = 0; side != 2; ++side) {
    const auto& column = PeelArrayToListCast(*children[side]);
    const auto& value = *children[1 - side];
    if (!IsCorrelated(column) &&
        SingleReferencedTableIndex(column) == get_index &&
        !value.IsVolatile() && !value.HasSubquery()) {
      return {.column = &column, .value = &value};
    }
  }
  return {};
}

bool IsNotNullOf(const duckdb::Expression& conjunct,
                 const duckdb::Expression& distance) {
  if (conjunct.GetExpressionType() !=
      duckdb::ExpressionType::OPERATOR_IS_NOT_NULL) {
    return false;
  }
  const auto& op = conjunct.Cast<duckdb::BoundOperatorExpression>();
  return op.GetChildren().size() == 1 && op.GetChildren()[0]->Equals(distance);
}

bool ClaimedWhole(const connector::ScanBindData& bind) {
  return bind.search.row_filters.empty() && bind.search.deferred.empty() &&
         !bind.plan_cache.deferred && !bind.plan_cache.declined_parameter;
}

std::unique_ptr<duckdb::LogicalGet> CopyGet(const duckdb::LogicalGet& get) {
  auto copy = std::make_unique<duckdb::LogicalGet>(
    get.table_index, get.function, get.bind_data->Copy(), get.returned_types,
    get.names, get.virtual_columns);
  copy->GetMutableColumnIds() = get.GetColumnIds();
  copy->projection_ids = get.projection_ids;
  copy->types = get.types;
  return copy;
}

bool ToOuter(std::unique_ptr<duckdb::Expression>& expr,
             const std::vector<duckdb::ColumnBinding>& outer) {
  bool any = false;
  bool valid = true;
  duckdb::ExpressionIterator::VisitExpressionMutable<
    duckdb::BoundColumnRefExpression>(expr, [&](auto& ref, auto&) {
    any = true;
    valid &= ref.Depth() == 1 && absl::c_linear_search(outer, ref.Binding());
    ref.DepthMutable() = 0;
  });
  return any && valid;
}

bool BindOutput(std::unique_ptr<duckdb::Expression>& output,
                const duckdb::LogicalProjection& select,
                duckdb::TableIndex rows, const duckdb::Expression& distance,
                duckdb::idx_t score_column, duckdb::ClientContext& context) {
  using Ref = duckdb::BoundColumnRefExpression;
  bool valid = true;
  duckdb::ExpressionIterator::EnumerateExpression(
    output, [&](std::unique_ptr<duckdb::Expression>& expr) {
      if (expr->GetExpressionClass() == Ref::TYPE) {
        const auto& ref = expr->Cast<Ref>();
        if (ref.Depth() == 0 &&
            ref.Binding().table_index == select.table_index) {
          auto alias = expr->GetAlias();
          expr = select.GetExpression(ref.Binding()).Copy();
          expr->SetAlias(std::move(alias));
        }
      }
      if (expr->Equals(distance)) {
        auto score = std::make_unique<duckdb::BoundReferenceExpression>(
          duckdb::LogicalType::FLOAT, score_column);
        auto replacement = duckdb::BoundCastExpression::AddCastToType(
          context, std::move(score), expr->GetReturnType());
        replacement->SetAlias(expr->GetAlias());
        expr = std::move(replacement);
      } else if (expr->GetExpressionClass() == Ref::TYPE) {
        const auto& ref = expr->Cast<Ref>();
        if (ref.Depth() != 0 || ref.Binding().table_index != rows) {
          valid = false;
          return;
        }
        expr = std::make_unique<duckdb::BoundReferenceExpression>(
          expr->GetAlias(), expr->GetReturnType(),
          ref.Binding().column_index.GetIndex());
      }
    });
  return valid;
}

std::unique_ptr<duckdb::LogicalOperator> PlanAnnJoin(
  duckdb::ClientContext& context, duckdb::LogicalDependentJoin& join) {
  if (!join.left_projection_map.empty() || !join.right_projection_map.empty() ||
      (join.join_type != duckdb::JoinType::INNER &&
       join.join_type != duckdb::JoinType::LEFT) ||
      !AlwaysTrue(join.condition.get())) {
    return nullptr;
  }

  auto& left = join.children[0];
  auto& right = join.children[1];
  auto* limit_op = right.get();
  const duckdb::LogicalProjection* prune = nullptr;
  if (limit_op->type == duckdb::LogicalOperatorType::LOGICAL_PROJECTION &&
      limit_op->children.size() == 1 &&
      limit_op->children[0]->type ==
        duckdb::LogicalOperatorType::LOGICAL_LIMIT) {
    prune = &limit_op->Cast<duckdb::LogicalProjection>();
    limit_op = limit_op->children[0].get();
  }
  if (limit_op->type != duckdb::LogicalOperatorType::LOGICAL_LIMIT) {
    return nullptr;
  }
  auto& limit = limit_op->Cast<duckdb::LogicalLimit>();
  if (limit.limit_val.Type() != duckdb::LimitNodeType::CONSTANT_VALUE ||
      (limit.offset_val.Type() != duckdb::LimitNodeType::UNSET &&
       !(limit.offset_val.Type() == duckdb::LimitNodeType::CONSTANT_VALUE &&
         limit.offset_val.GetConstantValue() == 0))) {
    return nullptr;
  }
  const auto k = limit.limit_val.GetConstantValue();
  if (k == 0 || k > std::numeric_limits<uint32_t>::max() ||
      limit.children.size() != 1 ||
      limit.children[0]->type !=
        duckdb::LogicalOperatorType::LOGICAL_ORDER_BY) {
    return nullptr;
  }
  auto& order = limit.children[0]->Cast<duckdb::LogicalOrder>();
  if (order.orders.size() != 1 || order.children.size() != 1 ||
      order.children[0]->type !=
        duckdb::LogicalOperatorType::LOGICAL_PROJECTION) {
    return nullptr;
  }
  auto& select = order.children[0]->Cast<duckdb::LogicalProjection>();
  const duckdb::Expression* distance = order.orders[0].expression.get();
  if (distance->GetExpressionType() ==
      duckdb::ExpressionType::BOUND_COLUMN_REF) {
    const auto& ref = distance->Cast<duckdb::BoundColumnRefExpression>();
    if (ref.Depth() != 0 || ref.Binding().table_index != select.table_index ||
        ref.Binding().column_index.GetIndex() >= select.expressions.size()) {
      return nullptr;
    }
    distance = select.expressions[ref.Binding().column_index.GetIndex()].get();
  }
  if (distance->GetExpressionClass() !=
      duckdb::ExpressionClass::BOUND_FUNCTION) {
    return nullptr;
  }
  const auto& func = distance->Cast<duckdb::BoundFunctionExpression>();
  const auto info = GetAnnFunctionInfo(func);
  if (!info || info->is_norm || order.orders[0].type != info->order) {
    return nullptr;
  }

  std::vector<std::unique_ptr<duckdb::Expression>*> conjuncts;
  auto* below = &select.children[0];
  while ((*below)->type == duckdb::LogicalOperatorType::LOGICAL_FILTER &&
         (*below)->children.size() == 1) {
    for (auto& conjunct : (*below)->expressions) {
      conjuncts.push_back(&conjunct);
    }
    below = &(*below)->children[0];
  }
  if ((*below)->type != duckdb::LogicalOperatorType::LOGICAL_GET) {
    return nullptr;
  }
  auto& get = (*below)->Cast<duckdb::LogicalGet>();
  if (!connector::IsSereneDBScan(get) || !get.children.empty() ||
      get.extra_info.sample_options || get.table_filters.HasFilters() ||
      get.table_filters.HasMultiColumnFilters()) {
    return nullptr;
  }
  const auto& scan = get.bind_data->Cast<connector::ScanBindData>();
  if (!scan.relation.inverted_config || scan.score.text || scan.score.vector ||
      scan.ts_dict.Active() || scan.offsets.Active() || scan.search.filter) {
    return nullptr;
  }
  const auto sides = SplitDistance(func, get.table_index);
  if (!sides.column ||
      info->maxsim != connector::IsMultiVector(sides.column->GetReturnType()) ||
      (info->maxsim && sides.column != func.GetChildren()[0].get())) {
    return nullptr;
  }
  PlannedScan planned{get};
  const auto field_id =
    ResolveAnnTargetFieldId(*sides.column, planned, context);
  if (!irs::field_limits::valid(field_id)) {
    return nullptr;
  }
  const auto* ann =
    scan.relation.inverted_config->FindAnn(field_id, info->metric);
  if (!ann) {
    return nullptr;
  }

  const auto query_type = connector::VectorQueryType(ann->d, info->maxsim);
  auto query = sides.value->Copy();
  const auto outer = left->GetColumnBindings();
  if (!ToOuter(query, outer)) {
    return nullptr;
  }
  if (query->GetReturnType() != query_type) {
    query = duckdb::BoundCastExpression::AddCastToType(
      context, std::move(query), query_type);
  }

  std::vector<std::unique_ptr<duckdb::Expression>> filters;
  filters.reserve(conjuncts.size());
  bool excludes_nulls = false;
  for (auto* conjunct : conjuncts) {
    if (IsNotNullOf(**conjunct, *distance)) {
      excludes_nulls = true;
      continue;
    }
    if (IsCorrelated(**conjunct)) {
      return nullptr;
    }
    filters.push_back((*conjunct)->Copy());
  }

  if (!excludes_nulls &&
      order.orders[0].null_order == duckdb::OrderByNullType::NULLS_FIRST) {
    return nullptr;
  }
  auto scan_get = CopyGet(get);
  PlannedScan join_scan{*scan_get};
  auto& bind = join_scan.Bind();
  bind.score.vector = MakeVectorScorer(field_id, *info, *ann, context);
  bind.score.vector->exact = bind.score.vector->exact || join.exact_nearest;
  bind.score.order = info->order;
  bind.score.top_k = k;
  if (!filters.empty() &&
      (!TryClaimSearchFilter(filters, join_scan, context, false) ||
       !filters.empty() || !ClaimedWhole(bind))) {
    return nullptr;
  }
  const auto score_column =
    join_scan
      .Append(connector::kInvertedIndexScoreId, duckdb::LogicalType::FLOAT,
              connector::kScoreName)
      .get_column;

  right->ResolveOperatorTypes();
  const auto bindings = right->GetColumnBindings();
  if (bindings.empty()) {
    return nullptr;
  }
  const auto output_index = bindings.front().table_index;
  std::vector<std::unique_ptr<duckdb::Expression>> outputs;
  outputs.reserve(bindings.size());
  for (size_t i = 0; i < bindings.size(); ++i) {
    if (bindings[i].table_index != output_index ||
        bindings[i].column_index.GetIndex() != i) {
      return nullptr;
    }
    auto output =
      prune ? prune->expressions[i]->Copy() : select.expressions[i]->Copy();
    if (!BindOutput(output, select, get.table_index, *distance, score_column,
                    context)) {
      return nullptr;
    }
    outputs.push_back(std::move(output));
  }

  auto ann_bind = std::make_unique<connector::AnnJoinBindData>();
  ann_bind->scan = irs::utils::downCast<connector::ScanBindData>(
    std::move(scan_get->bind_data));
  ann_bind->columns = std::move(scan_get->GetMutableColumnIds());
  ann_bind->left_join = join.join_type == duckdb::JoinType::LEFT;
  ann_bind->exact_nearest = join.exact_nearest;
  std::vector<duckdb::Identifier> names;
  names.reserve(outputs.size());
  for (const auto& output : outputs) {
    names.push_back(output->GetAlias());
  }
  ann_bind->outputs = std::move(outputs);
  auto result = std::make_unique<duckdb::LogicalGet>(
    output_index,
    duckdb::BoundTableFunction{connector::CreateAnnJoinFunction()},
    std::move(ann_bind), std::move(right->types), std::move(names),
    duckdb::virtual_column_map_t{});
  for (duckdb::idx_t i = 0; i < bindings.size(); ++i) {
    result->AddColumnId(i);
  }
  result->projected_input.reserve(outer.size());
  for (duckdb::idx_t i = 0; i < outer.size(); ++i) {
    result->projected_input.push_back(i);
  }
  result->expressions.push_back(std::move(query));
  result->AddChild(std::move(left));
  result->ResolveOperatorTypes();
  return result;
}

}  // namespace
}  // namespace sdb::optimizer

void duckdb::PlanSearchJoin(ClientContext& context,
                            std::unique_ptr<LogicalOperator>& plan) {
  if (auto result = sdb::optimizer::PlanAnnJoin(
        context, plan->Cast<LogicalDependentJoin>())) {
    plan = std::move(result);
  }
}
