////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/planner/operator/logical_secure_view.hpp"

#include <absl/strings/str_join.h>

#include "iresearch/common/render_tree.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/tableref/bound_at_clause.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static bool EmitsRowsAsRead(const LogicalOperator& op) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_SECURE_VIEW:
      // a nested secure view applies this same rule to its own contents -
      // nothing beyond what it exposes itself can reach this boundary, so there
      // is no need to look inside it
      return true;
    case LogicalOperatorType::LOGICAL_PROJECTION:
      for (auto& expr : op.expressions) {
        if (expr->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
          return false;
        }
      }
      break;
    case LogicalOperatorType::LOGICAL_ORDER_BY:
    case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
    case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
      break;
    case LogicalOperatorType::LOGICAL_GET: {
      auto& get = downCast<LogicalGet>(op);
      if (get.table_filters.HasFilters() || get.extra_info.sample_options ||
          get.dynamic_filters) {
        return false;
      }
      if (!get.children.empty()) {
        // an in-out function decides itself which of the rows it reads it emits
        return false;
      }
      break;
    }
    default:
      return false;
  }
  for (auto& child : op.children) {
    if (!EmitsRowsAsRead(*child)) {
      return false;
    }
  }
  return true;
}

LogicalSecureView::LogicalSecureView()
  : LogicalOperator(LogicalOperatorType::LOGICAL_SECURE_VIEW) {}

LogicalSecureView::LogicalSecureView(std::string view_name_p,
                                     std::unique_ptr<LogicalOperator> child)
  : LogicalOperator(LogicalOperatorType::LOGICAL_SECURE_VIEW),
    view_name(std::move(view_name_p)) {
  children.push_back(std::move(child));
}

LogicalSecureView::LogicalSecureView(std::string view_name_p,
                                     QualifiedName source_name_p,
                                     std::vector<LogicalType> source_types_p,
                                     const BoundAtClause* at_clause,
                                     std::unique_ptr<LogicalOperator> child)
  : LogicalOperator(LogicalOperatorType::LOGICAL_SECURE_VIEW),
    has_source(true),
    has_at_clause(at_clause != nullptr),
    view_name(std::move(view_name_p)),
    source_name(std::move(source_name_p)),
    source_types(std::move(source_types_p)) {
  if (at_clause) {
    at_unit = at_clause->Unit();
    at_value = at_clause->GetValue();
  }
  output_bindings = child->GetColumnBindings();
  D_ASSERT(output_bindings.size() == source_types.size());
  for (idx_t i = 0; i < source_types.size(); i++) {
    output_expressions.push_back(std::make_unique<BoundColumnRefExpression>(
      source_types[i], ColumnBinding(TableIndex(0), ProjectionIndex(i))));
  }
  children.push_back(std::move(child));
}

void LogicalSecureView::AnalyzeStatistics(LogicalOperator& plan) {
  if (plan.type == LogicalOperatorType::LOGICAL_SECURE_VIEW) {
    downCast<LogicalSecureView>(plan).propagate_statistics =
      EmitsRowsAsRead(*plan.children[0]);
  }
  for (auto& child : plan.children) {
    AnalyzeStatistics(*child);
  }
}

std::vector<ColumnBinding> LogicalSecureView::GetColumnBindings() {
  return GetDerivedColumnBindings();
}

idx_t LogicalSecureView::EstimateCardinality(ClientContext& context) {
  if (has_estimated_cardinality) {
    return estimated_cardinality;
  }
  if (!propagate_statistics) {
    return children[0]->EstimateCardinality(context);
  }
  return LogicalOperator::EstimateCardinality(context);
}

InsertionOrderPreservingMap<std::string> LogicalSecureView::ParamsToString()
  const {
  InsertionOrderPreservingMap<std::string> result;
  result["View"] = view_name;
  if (!pushed_filters.empty()) {
    result["Filters"] = absl::StrJoin(pushed_filters, "\n");
  }
  if (propagate_statistics) {
    SetParamsEstimatedCardinality(result);
  } else {
    result[RenderTreeNode::ESTIMATED_CARDINALITY] =
      RenderTreeNode::HIDDEN_ESTIMATE;
  }
  return result;
}

void LogicalSecureView::ResolveTypes() { types = children[0]->types; }

}  // namespace duckdb
