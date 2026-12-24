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

#include "iresearch/database_connector/pushdown.hpp"

#include <absl/algorithm/container.h>

#include <functional>
#include <iresearch/database_connector/sql_dialect.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/optimizer/column_binding_replacer.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/expression_iterator.hpp>
#include <iresearch/planner/operator/logical_get.hpp>
#include <iresearch/planner/operator/logical_limit.hpp>
#include <iresearch/planner/operator/logical_order.hpp>
#include <iresearch/planner/operator/logical_projection.hpp>
#include <iresearch/planner/operator/logical_top_n.hpp>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "catalog/remote_scan.h"
#include "catalog/source.h"

namespace sdb::remote {
namespace {

struct FoundScan {
  duckdb::LogicalGet& get;
  catalog::RemoteScanData& data;
  const SqlDialect& dialect;
};

bool IsOn(duckdb::ClientContext& context, std::string_view setting) {
  duckdb::Value value;
  return context.TryGetCurrentSetting(duckdb::Identifier{setting}, value) &&
         !value.IsNull() && duckdb::BooleanValue::Get(value);
}

std::optional<FoundScan> FindScan(duckdb::ClientContext& context,
                                  duckdb::LogicalOperator& start) {
  std::reference_wrapper<duckdb::LogicalOperator> current = start;
  while (current.get().type ==
         duckdb::LogicalOperatorType::LOGICAL_PROJECTION) {
    current = *current.get().children.front();
  }
  if (current.get().type != duckdb::LogicalOperatorType::LOGICAL_GET) {
    return std::nullopt;
  }
  auto& get = current.get().Cast<duckdb::LogicalGet>();
  if (!get.bind_data || !catalog::IsRemoteScan(get.function)) {
    return std::nullopt;
  }
  auto& data = get.bind_data->Cast<catalog::RemoteScanData>();
  const auto& dialect = *catalog::SourceKindOf(*data.server).dialect;
  if (data.limit || data.offset != 0 || !data.order.empty() ||
      data.object->columns.empty() || (data.query && data.query->plain) ||
      !IsOn(context, dialect.OrderSetting())) {
    return std::nullopt;
  }
  return FoundScan{.get = get, .data = data, .dialect = dialect};
}

std::optional<uint32_t> ColumnOf(const duckdb::Expression& expression,
                                 duckdb::LogicalOperator& child,
                                 const duckdb::LogicalGet& get) {
  std::reference_wrapper<const duckdb::Expression> key = expression;
  std::reference_wrapper<duckdb::LogicalOperator> current = child;
  for (;;) {
    if (key.get().GetExpressionClass() !=
        duckdb::ExpressionClass::BOUND_COLUMN_REF) {
      return std::nullopt;
    }
    const auto& column = key.get().Cast<duckdb::BoundColumnRefExpression>();
    if (column.Depth() > 0) {
      return std::nullopt;
    }
    const auto& binding = column.Binding();
    if (current.get().type == duckdb::LogicalOperatorType::LOGICAL_PROJECTION) {
      auto& projection = current.get().Cast<duckdb::LogicalProjection>();
      if (binding.table_index != projection.table_index) {
        return std::nullopt;
      }
      key = *projection.expressions[binding.column_index];
      current = *projection.children.front();
      continue;
    }
    if (binding.table_index != get.table_index) {
      return std::nullopt;
    }
    const auto& index = get.GetColumnIndex(binding);
    return index.IsVirtualColumn() || index.HasChildren()
             ? std::nullopt
             : std::optional{static_cast<uint32_t>(index.GetPrimaryIndex())};
  }
}

std::optional<std::vector<catalog::RemoteOrder>> OrderOf(
  const FoundScan& scan, const std::vector<duckdb::BoundOrderByNode>& orders,
  duckdb::LogicalOperator& child) {
  std::vector<catalog::RemoteOrder> result;
  result.reserve(orders.size());
  std::string text;
  for (const auto& order : orders) {
    const auto column = ColumnOf(*order.expression, child, scan.get);
    if (!column) {
      return std::nullopt;
    }
    const auto& described = scan.data.object->columns[*column];
    const auto direction = order.type == duckdb::OrderType::DESCENDING
                             ? duckdb::OrderType::DESCENDING
                             : duckdb::OrderType::ASCENDING;
    const auto nulls =
      order.null_order != duckdb::OrderByNullType::ORDER_DEFAULT
        ? order.null_order
      : direction == duckdb::OrderType::ASCENDING
        ? duckdb::OrderByNullType::NULLS_LAST
        : duckdb::OrderByNullType::NULLS_FIRST;
    if (!scan.dialect.AppendOrder(text, described.name, described.type,
                                  described.remote_type, direction, nulls)) {
      return std::nullopt;
    }
    result.push_back({.column = *column, .order = direction, .nulls = nulls});
  }
  return result;
}

void KeepUsed(duckdb::LogicalGet& get, duckdb::LogicalProjection& projection) {
  std::vector<duckdb::ProjectionIndex> used;
  const auto note = [&](this const auto& self,
                        const duckdb::Expression& expression) -> void {
    if (expression.GetExpressionClass() ==
        duckdb::ExpressionClass::BOUND_COLUMN_REF) {
      const auto& binding =
        expression.Cast<duckdb::BoundColumnRefExpression>().Binding();
      if (!absl::c_linear_search(used, binding.column_index)) {
        used.push_back(binding.column_index);
      }
      return;
    }
    duckdb::ExpressionIterator::EnumerateChildren(expression, self);
  };
  for (const auto& expression : projection.expressions) {
    note(*expression);
  }
  if (!used.empty()) {
    get.projection_ids = std::move(used);
  }
}

void KeepColumns(duckdb::LogicalOperator& root, duckdb::LogicalOperator& child,
                 const std::vector<duckdb::ProjectionIndex>& kept) {
  if (kept.empty()) {
    return;
  }
  if (child.type == duckdb::LogicalOperatorType::LOGICAL_GET) {
    auto& get = child.Cast<duckdb::LogicalGet>();
    const auto bindings = get.GetColumnBindings();
    std::vector<duckdb::ProjectionIndex> projection;
    projection.reserve(kept.size());
    for (const auto position : kept) {
      projection.push_back(bindings[position].column_index);
    }
    get.projection_ids = std::move(projection);
    return;
  }
  auto& projection = child.Cast<duckdb::LogicalProjection>();
  duckdb::ColumnBindingReplacer replacer;
  std::vector<std::unique_ptr<duckdb::Expression>> expressions;
  expressions.reserve(kept.size());
  replacer.replacement_bindings.reserve(kept.size());
  for (const auto position : kept) {
    replacer.replacement_bindings.emplace_back(
      duckdb::ColumnBinding{projection.table_index, position},
      duckdb::ColumnBinding{projection.table_index,
                            duckdb::ProjectionIndex{expressions.size()}});
    expressions.push_back(std::move(projection.expressions[position]));
  }
  projection.expressions = std::move(expressions);
  replacer.stop_operator = projection;
  replacer.VisitOperator(root);
  if (auto& below = *projection.children.front();
      below.type == duckdb::LogicalOperatorType::LOGICAL_GET) {
    KeepUsed(below.Cast<duckdb::LogicalGet>(), projection);
  }
}

std::optional<uint64_t> ConstantOf(const duckdb::BoundLimitNode& node) {
  return node.Type() == duckdb::LimitNodeType::CONSTANT_VALUE
           ? std::optional{uint64_t{node.GetConstantValue()}}
           : std::nullopt;
}

void Push(duckdb::ClientContext& context, duckdb::LogicalOperator& root,
          std::unique_ptr<duckdb::LogicalOperator>& op) {
  const auto replace = [&](
                         const std::vector<duckdb::ProjectionIndex>& columns) {
    auto child = std::move(op->children.front());
    const auto kept = columns;
    const bool is_root = op.get() == &root;
    op = std::move(child);
    KeepColumns(is_root ? *op : root, *op, kept);
  };
  switch (op->type) {
    case duckdb::LogicalOperatorType::LOGICAL_TOP_N: {
      auto& top = op->Cast<duckdb::LogicalTopN>();
      auto& child = *op->children.front();
      if (const auto scan = FindScan(context, child)) {
        if (auto order = OrderOf(*scan, top.orders, child)) {
          scan->data.order = std::move(*order);
          scan->data.limit = top.limit;
          scan->data.offset = top.offset;
          replace(top.projection_map);
          return;
        }
      }
      break;
    }
    case duckdb::LogicalOperatorType::LOGICAL_ORDER_BY: {
      auto& sort = op->Cast<duckdb::LogicalOrder>();
      auto& child = *op->children.front();
      if (const auto scan = FindScan(context, child)) {
        if (auto order = OrderOf(*scan, sort.orders, child)) {
          scan->data.order = std::move(*order);
          replace(sort.projection_map);
          return;
        }
      }
      break;
    }
    case duckdb::LogicalOperatorType::LOGICAL_LIMIT: {
      const auto& limit = op->Cast<duckdb::LogicalLimit>();
      const auto rows = ConstantOf(limit.limit_val);
      const auto skipped = ConstantOf(limit.offset_val);
      if (!rows ||
          (!skipped &&
           limit.offset_val.Type() != duckdb::LimitNodeType::UNSET)) {
        break;
      }
      if (const auto scan = FindScan(context, *op->children.front())) {
        scan->data.limit = rows;
        scan->data.offset = skipped.value_or(0);
        op = std::move(op->children.front());
        return;
      }
      break;
    }
    default:
      break;
  }
  for (auto& child : op->children) {
    Push(context, root, child);
  }
}

}  // namespace

void PushOrderAndLimit(duckdb::OptimizerPassInput& input,
                       std::unique_ptr<duckdb::LogicalOperator>& plan) {
  Push(input.context, *plan, plan);
}

}  // namespace sdb::remote
