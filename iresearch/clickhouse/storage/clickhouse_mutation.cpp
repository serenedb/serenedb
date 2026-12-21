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

#include "iresearch/clickhouse/storage/clickhouse_mutation.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/clickhouse/clickhouse_types.hpp"
#include "iresearch/clickhouse/storage/clickhouse_catalog.hpp"
#include "iresearch/clickhouse/storage/clickhouse_table_entry.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/operator/logical_delete.hpp"
#include "iresearch/planner/operator/logical_update.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb {
namespace {

struct MutationState final : GlobalSinkState {
  std::vector<int64_t> ids;
  std::vector<std::vector<std::string>> values;
  idx_t count = 0;
};

std::string Key(TableCatalogEntry& table, std::string_view op) {
  auto key = table.Cast<ClickHouseTableEntry>().RowIdColumn();
  if (key.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Cannot ", op, " ClickHouse table \"",
                            table.name.GetIdentifierName(),
                            "\": it has no single integer PRIMARY KEY to use "
                            "as a row identifier"));
  }
  return key;
}

}  // namespace

ClickHouseMutation::ClickHouseMutation(
  PhysicalPlan& physical_plan, LogicalOperator& op, TableCatalogEntry& table,
  std::string key, std::optional<idx_t> row_id,
  std::vector<PhysicalIndex> columns,
  std::vector<std::unique_ptr<Expression>> expressions)
  : PhysicalOperator{physical_plan, PhysicalOperatorType::EXTENSION, op.types,
                     1},
    _table{table},
    _row_id{row_id},
    _columns{std::move(columns)},
    _expressions{std::move(expressions)},
    _key{std::move(key)} {}

std::unique_ptr<GlobalSinkState> ClickHouseMutation::GetGlobalSinkState(
  ClientContext&) const {
  auto state = std::make_unique<MutationState>();
  state->values.resize(_expressions.size());
  return state;
}

SinkResultType ClickHouseMutation::Sink(ExecutionContext&, DataChunk& chunk,
                                        OperatorSinkInput& input) const {
  auto& state = input.global_state.Cast<MutationState>();
  const auto count = chunk.size();
  for (idx_t i = 0; i < _expressions.size(); ++i) {
    if (_expressions[i]->GetExpressionType() == ExpressionType::VALUE_DEFAULT) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("SET DEFAULT is not supported for updates of a ClickHouse "
                "table"));
    }
    auto& values =
      chunk.data[_expressions[i]->Cast<BoundReferenceExpression>().Index()];
    for (idx_t row = 0; row < count; ++row) {
      state.values[i].push_back(ClickHouseValueLiteral(values.GetValue(row)));
    }
  }
  auto& ids = chunk.data[_row_id.value_or(chunk.ColumnCount() - 1)];
  UnifiedVectorFormat format;
  ids.ToUnifiedFormat(format);
  const auto* data = UnifiedVectorFormat::GetData<int64_t>(format);
  for (idx_t row = 0; row < count; ++row) {
    state.ids.push_back(data[format.sel->get_index(row)]);
  }
  state.count += count;
  return SinkResultType::NEED_MORE_INPUT;
}

SinkFinalizeType ClickHouseMutation::Finalize(
  Pipeline&, Event&, ClientContext& context,
  OperatorSinkFinalizeInput& input) const {
  auto& state = input.global_state.Cast<MutationState>();
  if (state.ids.empty()) {
    return SinkFinalizeType::READY;
  }
  const bool update = !_expressions.empty();
  const auto& table = _table.Cast<ClickHouseTableEntry>();
  irs::containers::FlatHashMap<int64_t, size_t> first;
  std::vector<size_t> rows;
  for (size_t row = 0; row < state.ids.size(); ++row) {
    const auto [it, inserted] = first.try_emplace(state.ids[row], row);
    if (inserted) {
      rows.push_back(row);
      continue;
    }
    for (const auto& values : state.values) {
      if (values[row] != values[it->second]) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_CARDINALITY_VIOLATION),
          ERR_MSG("Cannot UPDATE ClickHouse table \"", table.Table(),
                  "\": the key \"", _key,
                  "\" used as the row identifier is not unique, and rows "
                  "sharing key value ",
                  state.ids[row], " would receive different new values"));
      }
    }
  }
  const auto key = ClickHouseQuoteIdentifier(_key);
  std::string ids;
  for (const auto row : rows) {
    absl::StrAppend(&ids, ids.empty() ? "" : ",", state.ids[row]);
  }
  auto sql = absl::StrCat("ALTER TABLE ", table.QualifiedName(),
                          update ? " UPDATE " : " DELETE");
  for (size_t i = 0; i < _columns.size(); ++i) {
    const auto column =
      ClickHouseQuoteIdentifier(table.GetColumns()
                                  .GetColumn(LogicalIndex{_columns[i].index})
                                  .Name()
                                  .GetIdentifierName());
    absl::StrAppend(&sql, i == 0 ? "" : ", ", column, " = multiIf(");
    for (const auto row : rows) {
      absl::StrAppend(&sql, key, " = ", state.ids[row], ", ",
                      state.values[i][row], ", ");
    }
    absl::StrAppend(&sql, column, ")");
  }
  absl::StrAppend(&sql, " WHERE ", key, " IN (", ids,
                  ") SETTINGS mutations_sync = 1");
  const std::string_view op = update ? "UPDATE" : "DELETE";
  table.CheckUniqueKeys(context, _key, ids, rows.size(), op);
  ClickHouseExecute(&context, table.Params(),
                    {.op = update ? "updating" : "deleting", .sql = sql});
  return SinkFinalizeType::READY;
}

SourceResultType ClickHouseMutation::GetDataInternal(
  ExecutionContext&, DataChunk& chunk, OperatorSourceInput&) const {
  const auto& state = sink_state->Cast<MutationState>();
  chunk.SetChildCardinality(1);
  chunk.data[0].SetValue(0, Value::BIGINT(static_cast<int64_t>(state.count)));
  return SourceResultType::FINISHED;
}

std::string ClickHouseMutation::GetName() const {
  return _expressions.empty() ? "CLICKHOUSE_DELETE" : "CLICKHOUSE_UPDATE";
}

InsertionOrderPreservingMap<std::string> ClickHouseMutation::ParamsToString()
  const {
  InsertionOrderPreservingMap<std::string> result;
  result["Table Name"] = _table.name.GetIdentifierName();
  return result;
}

PhysicalOperator& ClickHouseCatalog::PlanDelete(ClientContext&,
                                                PhysicalPlanGenerator& planner,
                                                LogicalDelete& op,
                                                PhysicalOperator& plan) {
  if (op.return_chunk) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("RETURNING clause not supported for deletion from ClickHouse "
              "table"));
  }
  auto& mutation = planner.Make<ClickHouseMutation>(
    op, op.table, Key(op.table, "DELETE from"),
    op.expressions[0]->Cast<BoundReferenceExpression>().Index(),
    std::vector<PhysicalIndex>{}, std::vector<std::unique_ptr<Expression>>{});
  mutation.children.push_back(plan);
  return mutation;
}

PhysicalOperator& ClickHouseCatalog::PlanUpdate(ClientContext&,
                                                PhysicalPlanGenerator& planner,
                                                LogicalUpdate& op,
                                                PhysicalOperator& plan) {
  if (op.return_chunk) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("RETURNING clause not supported for updates of a ClickHouse "
              "table"));
  }
  auto& mutation = planner.Make<ClickHouseMutation>(
    op, op.table, Key(op.table, "UPDATE"), std::nullopt, std::move(op.columns),
    std::move(op.expressions));
  mutation.children.push_back(plan);
  return mutation;
}

}  // namespace duckdb
