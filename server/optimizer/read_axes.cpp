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

#include "server/optimizer/read_axes.hpp"

#include <absl/functional/function_ref.h>

#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/index_scan/bind.hpp"
#include "server/optimizer/scalar_fn_pushdown.hpp"
#include "server/optimizer/search/plan_index.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/operator/cte.hpp"
#include "server/planner/operator/cteref.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/operator/set_operation.hpp"
#include "server/planner/operator/spatial_join.hpp"
#include "server/planner/operator/visitor.hpp"

namespace sdb::optimizer {
namespace {

using duckdb::Expression;
using duckdb::ExpressionClass;
using duckdb::GeometryAxes;
using duckdb::LogicalOperator;
using irs::utils::downCast;

using OnColumn = absl::FunctionRef<void(const Expression&, GeometryAxes)>;

void VisitColumns(const Expression& expression, GeometryAxes axes,
                  OnColumn on_column) {
  switch (expression.GetExpressionClass()) {
    case ExpressionClass::BOUND_COLUMN_REF:
    case ExpressionClass::BOUND_REF:
      on_column(expression, axes);
      return;
    case ExpressionClass::BOUND_AGGREGATE: {
      const auto& aggregate =
        downCast<duckdb::BoundAggregateExpression>(expression);
      const auto read = aggregate.IsDistinct() || aggregate.GetOrderBys()
                          ? GeometryAxes{}
                          : aggregate.Function().GetReadAxes();
      const auto* const filter = aggregate.GetFilter().get();
      duckdb::ExpressionIterator::EnumerateChildren(
        expression, [&](const Expression& child) {
          VisitColumns(child, &child == filter ? GeometryAxes{} : read,
                       on_column);
        });
      return;
    }
    default:
      break;
  }
  const auto read = [&] {
    if (expression.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
      return downCast<duckdb::BoundFunctionExpression>(expression)
        .Function()
        .GetReadAxes();
    }
    const auto type = expression.GetExpressionType();
    return type == duckdb::ExpressionType::OPERATOR_IS_NULL ||
               type == duckdb::ExpressionType::OPERATOR_IS_NOT_NULL
             ? GeometryAxes::None()
             : GeometryAxes{};
  }();
  duckdb::ExpressionIterator::EnumerateChildren(
    expression,
    [&](const Expression& child) { VisitColumns(child, read, on_column); });
}

class ReadAxesPlanner {
 public:
  void Keep(LogicalOperator& op) {
    for (const auto& binding : op.GetColumnBindings()) {
      Add(binding, GeometryAxes{});
    }
  }

  void Plan(LogicalOperator& op) {
    using enum duckdb::LogicalOperatorType;
    if (op.type == LOGICAL_MATERIALIZED_CTE) {
      Plan(*op.children[1]);
      Pass(downCast<duckdb::LogicalCTE>(op).table_index, *op.children[0]);
      Plan(*op.children[0]);
      return;
    }
    if (op.type == LOGICAL_UNION &&
        downCast<duckdb::LogicalSetOperation>(op).setop_all) {
      for (const auto& child : op.children) {
        Pass(downCast<duckdb::LogicalSetOperation>(op).table_index, *child);
        Plan(*child);
      }
      return;
    }
    for (duckdb::idx_t child = 0; child != op.children.size(); ++child) {
      if (duckdb::ReadsByPosition(op, child)) {
        Keep(*op.children[child]);
      }
    }
    if (op.type == LOGICAL_PROJECTION) {
      const auto table = downCast<duckdb::LogicalProjection>(op).table_index;
      for (duckdb::idx_t column = 0; column != op.expressions.size();
           ++column) {
        Visit(*op.expressions[column],
              AxesOf({table, duckdb::ProjectionIndex{column}}));
      }
    } else if (op.type == LOGICAL_SPATIAL_JOIN) {
      Visit(downCast<duckdb::LogicalSpatialJoin>(op).conditions);
    } else {
      duckdb::LogicalOperatorVisitor::EnumerateExpressions(
        op, [&](const std::unique_ptr<Expression>* expression) {
          Visit(**expression, GeometryAxes{});
        });
    }
    if (op.type == LOGICAL_CTE_REF) {
      const auto& reader = downCast<duckdb::LogicalCTERef>(op);
      for (duckdb::idx_t column = 0; column != reader.chunk_types.size();
           ++column) {
        const duckdb::ProjectionIndex index{column};
        Add({reader.cte_index, index}, AxesOf({reader.table_index, index}));
      }
    } else if (auto* const scan = SearchBindOf(op)) {
      Apply(downCast<duckdb::LogicalGet>(op), scan->columns);
    }
    for (const auto& child : op.children) {
      Plan(*child);
    }
  }

 private:
  void Pass(duckdb::TableIndex table, LogicalOperator& source) {
    const auto columns = source.GetColumnBindings();
    for (duckdb::idx_t column = 0; column != columns.size(); ++column) {
      Add(columns[column], AxesOf({table, duckdb::ProjectionIndex{column}}));
    }
  }

  void Add(duckdb::ColumnBinding column, GeometryAxes axes) {
    const auto [read, added] = _read.try_emplace(column, axes);
    if (!added) {
      read->second |= axes;
    }
  }

  GeometryAxes AxesOf(duckdb::ColumnBinding column) const {
    const auto* read = irs::FindIn(_read, column);
    return read ? *read : GeometryAxes{};
  }

  void Visit(const duckdb::SpatialJoinConditions& conditions) {
    for (const auto* side : {&conditions.left, &conditions.right}) {
      Visit(*side->shape, GeometryAxes::Of(duckdb::VertexType::XY));
      if (side->distance) {
        Visit(*side->distance, GeometryAxes{});
      }
    }
    for (const auto* parts :
         {&conditions.cheap, &conditions.costly, &conditions.counted}) {
      for (const auto& part : *parts) {
        Visit(*part, GeometryAxes{});
      }
    }
  }

  void Visit(const Expression& expression, GeometryAxes axes) {
    VisitColumns(
      expression, axes, [&](const Expression& column, GeometryAxes read) {
        Add(downCast<duckdb::BoundColumnRefExpression>(column).Binding(), read);
      });
  }

  void Apply(const duckdb::LogicalGet& get,
             connector::ScanColumns& columns) const {
    const auto& ids = get.GetColumnIds();
    for (duckdb::idx_t at = 0; at != ids.size(); ++at) {
      const auto column = ids[at].GetPrimaryIndex();
      if (column >= columns.types.size() ||
          !duckdb::GeoType::IsGeo(columns.types[column])) {
        continue;
      }
      const auto axes = AxesOf({get.table_index, duckdb::ProjectionIndex{at}});
      if (axes == GeometryAxes{} && column >= columns.pushed.size()) {
        continue;
      }
      if (columns.pushed.size() <= column) {
        columns.pushed.resize(columns.ids.size());
      }
      columns.pushed[column].output = irs::ScanColumn{axes};
    }
  }

  duckdb::column_binding_map_t<GeometryAxes> _read;
};

}  // namespace

GeometryAxes AxesReadBy(const Expression& filter) {
  auto axes = GeometryAxes::None();
  VisitColumns(filter, GeometryAxes{},
               [&](const Expression&, GeometryAxes read) { axes |= read; });
  return axes;
}

void PlanReadAxes(LogicalOperator& plan) {
  ReadAxesPlanner planner;
  planner.Keep(plan);
  planner.Plan(plan);
}

}  // namespace sdb::optimizer
