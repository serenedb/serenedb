////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/planner/operator/get.hpp"

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/filter/filter.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/execution/plan/lower_equality_to_ilike.hpp"
#include "server/execution/projection/projection.hpp"
#include "server/execution/projection/tableinout_function.hpp"
#include "server/execution/scan/dummy_scan.hpp"
#include "server/execution/scan/expression_scan.hpp"
#include "server/execution/scan/table_scan.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/filter/expression_filter.hpp"

namespace duckdb {

std::unique_ptr<TableFilterSet> MoveTableFilters(
  TableFilterSet& table_filters) {
  // create the table filter map
  auto table_filter_set = std::make_unique<TableFilterSet>();
  for (auto& entry : table_filters) {
    auto filter = entry.TakeFilter();
    LowerEqualityToILike::Rewrite(
      ExpressionFilter::GetExpressionFilter(*filter, "MoveTableFilters").expr);
    table_filter_set->SetFilterByColumnIndex(entry.GetIndex(),
                                             std::move(filter));
  }
  for (const auto& filter : table_filters.GetMultiColumnFilters()) {
    const auto& expression_filter =
      ExpressionFilter::GetExpressionFilter(*filter, "MoveTableFilters");
    auto copy = expression_filter.Copy();
    LowerEqualityToILike::Rewrite(copy->expr);
    table_filter_set->PushMultiColumnFilter(std::move(copy));
  }
  return table_filter_set;
}

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalGet& op) {
  auto column_ids = op.GetColumnIds();
  if (!op.children.empty()) {
    std::reference_wrapper<PhysicalOperator> child =
      ResolveAndPlan(std::move(op.children[0]));
    auto& child_types = child.get().types;

    // this is for table producing functions that consume subquery results
    // push a projection node with casts if required
    if (child_types.size() < op.input_table_types.size()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG(
          "Mismatch between input table types and child node types - expected ",
          op.input_table_types.size(), " but got ", child_types.size()));
    }

    std::vector<LogicalType> return_types;
    auto expressions = std::move(op.expressions);
    expressions.reserve(expressions.size() + child_types.size());
    return_types.reserve(expressions.size() + child_types.size());
    for (const auto& expr : expressions) {
      return_types.push_back(expr->GetReturnType());
    }
    bool needs_projection = !expressions.empty();
    for (idx_t proj_idx = 0; proj_idx < child_types.size(); ++proj_idx) {
      auto ref = std::make_unique<BoundReferenceExpression>(
        child_types[proj_idx], proj_idx);
      auto& target_type = proj_idx < op.input_table_types.size()
                            ? op.input_table_types[proj_idx]
                            : child_types[proj_idx];
      if (child_types[proj_idx] != target_type) {
        // cast is required - push a cast
        needs_projection = true;
        auto cast = BoundCastExpression::AddCastToType(context, std::move(ref),
                                                       target_type);
        expressions.push_back(std::move(cast));
      } else {
        expressions.push_back(std::move(ref));
      }
      return_types.push_back(target_type);
    }

    if (needs_projection) {
      auto& proj = Make<PhysicalProjection>(std::move(return_types),
                                            std::move(expressions),
                                            child.get().estimated_cardinality);
      proj.children.push_back(child);
      child = proj;
    }

    std::unique_ptr<TableFilterSet> table_filters;
    if (op.table_filters.HasFilters() ||
        op.table_filters.HasMultiColumnFilters()) {
      table_filters = MoveTableFilters(op.table_filters);
    }
    std::vector<idx_t> projection_indices;
    for (auto& projection_id : op.projection_ids) {
      projection_indices.push_back(projection_id);
    }
    optional_idx ordinality_idx;
    if (op.ordinality_idx.IsValid()) {
      auto output_count = projection_indices.empty()
                            ? column_ids.size()
                            : projection_indices.size();
      for (idx_t output_idx = 0; output_idx < output_count; output_idx++) {
        auto column_idx = projection_indices.empty()
                            ? output_idx
                            : projection_indices[output_idx];
        if (column_ids[column_idx].GetPrimaryIndex() ==
            op.ordinality_idx.GetIndex()) {
          ordinality_idx = output_idx;
          break;
        }
      }
    }
    auto& table_in_out = Make<PhysicalTableInOutFunction>(
      op.types, op.function, std::move(op.bind_data), column_ids,
      std::move(projection_indices), std::move(table_filters),
      op.estimated_cardinality, std::move(op.projected_input));
    table_in_out.children.push_back(child);
    auto& cast_table_in_out =
      downCast<PhysicalTableInOutFunction>(table_in_out);
    cast_table_in_out.ordinality_idx = ordinality_idx;
    cast_table_in_out.scope = op.scope;
    return table_in_out;
  }

  if (!op.projected_input.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("LogicalGet::project_input can only be set for "
                            "table-in-out functions"));
  }

  std::unique_ptr<TableFilterSet> table_filters;
  if (op.table_filters.HasFilters() ||
      op.table_filters.HasMultiColumnFilters()) {
    table_filters = MoveTableFilters(op.table_filters);
  }

  optional_ptr<PhysicalOperator> filter;
  optional_ptr<PhysicalOperator> filter_projection;
  auto& projection_ids = op.projection_ids;

  if (table_filters && (op.function.supports_pushdown_filter ||
                        op.function.supports_pushdown_type)) {
    std::vector<std::unique_ptr<Expression>> select_list;
    std::unique_ptr<Expression> unsupported_filter;
    irs::containers::FlatHashSet<ProjectionIndex> to_remove;

    std::optional<virtual_column_map_t> virtual_columns;
    const auto virtual_column = [&](column_t id) -> const TableColumn& {
      if (!virtual_columns) {
        virtual_columns =
          op.function.get_virtual_columns(context, op.bind_data.get());
      }
      return virtual_columns->at(id);
    };
    for (auto& entry : *table_filters) {
      auto filter_idx = entry.GetIndex();
      auto& filter_expr = entry.Filter();
      auto& column_idx = op.GetColumnIndex(filter_idx);
      auto column_id = column_idx.GetPrimaryIndex();
      const auto pushdown =
        op.function.supports_pushdown_filter
          ? op.function.supports_pushdown_filter(*op.bind_data, column_id,
                                                 filter_expr)
          : (op.function.supports_pushdown_type(*op.bind_data, column_id)
               ? TableFilterPushdown::BeforeLimit
               : TableFilterPushdown::Reject);
      if (pushdown == TableFilterPushdown::Drop) {
        // A redundant filter (e.g. the top-k collector's own score boundary
        // that TOP_N pushed back into the scan): remove it entirely -- neither
        // pushed into the scan nor rehosted as a Filter node above it.
        to_remove.insert(filter_idx);
        continue;
      }
      if (pushdown == TableFilterPushdown::Reject) {
        // column_ids is already pruned to only the columns this scan reads --
        // the filter column plus the query's outputs (e.g. a delete/update
        // row-id). An empty projection_ids means "emit all of them". Declining
        // a filter appends its column to projection_ids below; leaving it empty
        // would make that append narrow the output to only the filter column,
        // dropping the row-id. Emit the pruned set explicitly first so every
        // output survives (and so the Filter node built from projection_ids
        // below gets its output types).
        if (projection_ids.empty()) {
          for (idx_t i = 0; i < column_ids.size(); i++) {
            projection_ids.push_back(ProjectionIndex(i));
          }
        }
        Identifier column_name;
        LogicalType column_type;
        if (IsVirtualColumn(column_id)) {
          auto& column = virtual_column(column_id);
          column_name = column.name;
          column_type = column.type;
        } else {
          column_name = op.names[column_id];
          column_type = op.returned_types[column_id];
        }
        optional_idx column_id_filter;
        for (idx_t i = 0; i < projection_ids.size(); i++) {
          if (column_ids[projection_ids[i]] == column_idx) {
            column_id_filter = i;
            break;
          }
        }
        if (!column_id_filter.IsValid()) {
          projection_ids.push_back(filter_idx);
          column_id_filter = projection_ids.size() - 1;
        }
        auto column = std::make_unique<BoundReferenceExpression>(
          column_name, column_type, column_id_filter.GetIndex());
        select_list.push_back(filter_expr.ToExpression(*column));
        to_remove.insert(filter_idx);
      }
    }
    for (auto& col : to_remove) {
      table_filters->RemoveFilterByColumnIndex(col);
    }

    if (!select_list.empty()) {
      std::vector<LogicalType> filter_types;
      for (auto& c : projection_ids) {
        auto column_id = column_ids[c].GetPrimaryIndex();
        if (IsVirtualColumn(column_id)) {
          auto& column = virtual_column(column_id);
          filter_types.push_back(column.type);
        } else {
          filter_types.push_back(op.returned_types[column_id]);
        }
      }
      filter = Make<PhysicalFilter>(filter_types, std::move(select_list),
                                    op.estimated_cardinality);
      if (filter_types.size() > op.types.size()) {
        std::vector<std::unique_ptr<Expression>> planned_columns;
        planned_columns.reserve(op.types.size());
        for (idx_t i = 0; i < op.types.size(); i++) {
          planned_columns.push_back(
            std::make_unique<BoundReferenceExpression>(op.types[i], i));
        }
        filter_projection = Make<PhysicalProjection>(
          op.types, std::move(planned_columns), op.estimated_cardinality);
        filter_projection->children.push_back(*filter);
      }
    }
  }
  op.ResolveOperatorTypes();
  // create the table scan node
  if (!op.function.projection_pushdown) {
    // function does not support projection pushdown
    auto& table_scan = Make<PhysicalTableScan>(
      op.returned_types, op.function, std::move(op.bind_data),
      op.returned_types, column_ids, std::vector<column_t>(),
      IdentifiersToStrings(op.names), std::move(table_filters),
      op.estimated_cardinality, std::move(op.extra_info),
      std::move(op.parameters), std::move(op.virtual_columns));
    downCast<PhysicalTableScan>(table_scan).scope = op.scope;
    // first check if an additional projection is necessary
    if (column_ids.size() == op.returned_types.size()) {
      bool projection_necessary = false;
      for (idx_t i = 0; i < column_ids.size(); i++) {
        if (column_ids[i].GetPrimaryIndex() != i) {
          projection_necessary = true;
          break;
        }
      }
      if (!projection_necessary) {
        // a projection is not necessary if all columns have been requested
        // in-order in that case we just return the node
        if (filter) {
          filter->children.push_back(table_scan);
          return *filter;
        }
        return table_scan;
      }
    }
    // push a projection on top that does the projection
    std::vector<LogicalType> types;
    std::vector<std::unique_ptr<Expression>> expressions;
    for (auto& column_id : column_ids) {
      if (column_id.IsVirtualColumn()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("Virtual columns require projection pushdown"));
      } else {
        auto col_id = column_id.GetPrimaryIndex();
        auto type = op.returned_types[col_id];
        types.push_back(type);
        expressions.push_back(
          std::make_unique<BoundReferenceExpression>(type, col_id));
      }
    }
    auto& proj = Make<PhysicalProjection>(
      std::move(types), std::move(expressions), op.estimated_cardinality);
    if (filter) {
      filter->children.push_back(table_scan);
      proj.children.push_back(*filter);
      return proj;
    }
    proj.children.push_back(table_scan);
    return proj;
  }
  std::vector<idx_t> projection_indices;
  for (auto& proj_id : op.projection_ids) {
    projection_indices.push_back(proj_id);
  }

  auto& table_scan = Make<PhysicalTableScan>(
    op.types, op.function, std::move(op.bind_data), op.returned_types,
    column_ids, std::move(projection_indices), IdentifiersToStrings(op.names),
    std::move(table_filters), op.estimated_cardinality,
    std::move(op.extra_info), std::move(op.parameters),
    std::move(op.virtual_columns));
  auto& cast_table_scan = downCast<PhysicalTableScan>(table_scan);
  cast_table_scan.dynamic_filters = op.dynamic_filters;
  cast_table_scan.filters_implied_by_join = op.filters_implied_by_join;
  cast_table_scan.scope = op.scope;
  if (filter) {
    filter->children.push_back(table_scan);
    return filter_projection ? *filter_projection : *filter;
  }
  return table_scan;
}

}  // namespace duckdb
