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

#include "connector/partial_index_scan.hpp"

#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/planner/expression_binder/row_binder.hpp>
#include <iresearch/planner/expression_iterator.hpp>
#include <iresearch/planner/operator/logical_filter.hpp>
#include <iresearch/planner/operator/logical_get.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <memory>
#include <utility>
#include <vector>

#include "catalog/definition.hpp"
#include "connector/scan/scan_bind.hpp"
#include "connector/table_columns.hpp"

namespace sdb::connector {
namespace {

void FilterPartialIndexScan(duckdb::ClientContext& context,
                            std::unique_ptr<duckdb::LogicalOperator>& op) {
  auto& get = irs::utils::downCast<duckdb::LogicalGet>(*op);
  if (!IsSereneDBScan(get)) {
    return;
  }
  const auto& relation =
    irs::utils::downCast<ScanBindData>(*get.bind_data).relation;
  if (relation.kind != ScanKind::TableIndex || !relation.index->predicate) {
    return;
  }
  auto predicate = duckdb::RowBinder::BindUnchecked(
    context, *relation.planned_table, *relation.index->predicate,
    duckdb::LogicalType::BOOLEAN, duckdb::RowBinder::kIndex);
  std::vector<duckdb::column_t> positions;
  positions.reserve(relation.table->columns.size());
  for (const auto& column : RowColumns(*relation.table)) {
    positions.push_back(&column - relation.table->columns.data());
  }
  duckdb::ExpressionIterator::VisitExpressionClassMutable(
    predicate, duckdb::ExpressionClass::BOUND_REF,
    [&](std::unique_ptr<duckdb::Expression>& reference) {
      const auto column =
        positions[irs::utils::downCast<duckdb::BoundReferenceExpression>(
                    *reference)
                    .Index()];
      auto projected = get.TryGetProjectionIndex(column);
      if (!projected.IsValid()) {
        projected = get.AddColumnId(column);
      }
      reference = std::make_unique<duckdb::BoundColumnRefExpression>(
        reference->GetReturnType(),
        duckdb::ColumnBinding{get.table_index, projected});
    });
  auto filter = std::make_unique<duckdb::LogicalFilter>(std::move(predicate));
  filter->AddChild(std::move(op));
  op = std::move(filter);
}

}  // namespace

void FilterPartialIndexScans(duckdb::ClientContext& context,
                             std::unique_ptr<duckdb::LogicalOperator>& plan) {
  const auto type = plan->type;
  if (type == duckdb::LogicalOperatorType::LOGICAL_PREPARE ||
      type == duckdb::LogicalOperatorType::LOGICAL_EXECUTE) {
    return;
  }
  for (auto& child : plan->children) {
    FilterPartialIndexScans(context, child);
  }
  if (type == duckdb::LogicalOperatorType::LOGICAL_GET) {
    FilterPartialIndexScan(context, plan);
  }
}

}  // namespace sdb::connector
