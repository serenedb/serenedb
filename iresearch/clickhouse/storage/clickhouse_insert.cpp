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

#include "iresearch/clickhouse/storage/clickhouse_insert.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <optional>

#include "iresearch/clickhouse/clickhouse_connection.hpp"
#include "iresearch/clickhouse/storage/clickhouse_catalog.hpp"
#include "iresearch/clickhouse/storage/clickhouse_table_entry.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/operator/logical_create_table.hpp"
#include "iresearch/planner/operator/logical_insert.hpp"

namespace duckdb {
namespace {

constexpr idx_t kRequestBytes = 64 << 20;

bool HasTime(const ClickHouseType& type) {
  return type.time != ClickHouseTime::None ||
         absl::c_any_of(type.children, HasTime);
}

struct InsertState final : GlobalSinkState {
  InsertState(ClientContext& context, ClickHouseTableEntry& table,
              std::vector<LogicalType> sent)
    : table{table},
      writer{context, sent, StringsToIdentifiers(table.Columns().names),
             table.Params().compression} {
    std::string columns;
    for (const auto& name : table.Columns().names) {
      absl::StrAppend(&columns, columns.empty() ? "" : ", ",
                      ClickHouseQuoteIdentifier(name));
    }
    sql = absl::StrCat("INSERT INTO ", table.QualifiedName(), " (", columns,
                       ") FORMAT ArrowStream");
    targets.reserve(table.Columns().parsed.size());
    for (const auto& parsed : table.Columns().parsed) {
      targets.push_back(parsed && HasTime(*parsed) ? &*parsed : nullptr);
    }
    cast.Initialize(context, sent);
  }

  void Flush(ClientContext& context) {
    if (writer.Rows() == 0) {
      return;
    }
    ClickHouseExecute(
      &context, table.Params(),
      {.op = "inserting",
       .sql = sql,
       .params = absl::StrCat("&query=", StringUtil::URLEncode(sql)),
       .body = writer.Body(),
       .cached_columns = true});
    writer.Clear();
  }

  ClickHouseTableEntry& table;
  std::string sql;
  std::vector<const ClickHouseType*> targets;
  DataChunk cast;
  ClickHouseArrowWriter writer;
  idx_t count = 0;
};

}  // namespace

ClickHouseInsert::ClickHouseInsert(PhysicalPlan& physical_plan,
                                   LogicalOperator& op,
                                   TableCatalogEntry& table)
  : PhysicalOperator{physical_plan, PhysicalOperatorType::EXTENSION, op.types,
                     1},
    _table{&table} {}

ClickHouseInsert::ClickHouseInsert(PhysicalPlan& physical_plan,
                                   LogicalOperator& op,
                                   SchemaCatalogEntry& schema,
                                   std::unique_ptr<BoundCreateTableInfo> info)
  : PhysicalOperator{physical_plan, PhysicalOperatorType::EXTENSION, op.types,
                     1},
    _schema{&schema},
    _info{std::move(info)} {}

std::unique_ptr<GlobalSinkState> ClickHouseInsert::GetGlobalSinkState(
  ClientContext& context) const {
  optional_ptr<CatalogEntry> table = _table.get_mutable();
  if (!table) {
    auto& schema = *_schema.get_mutable();
    table = schema.CreateTable(schema.GetCatalogTransaction(context), *_info);
  }
  auto& entry = table->Cast<ClickHouseTableEntry>();
  std::vector<LogicalType> sent;
  sent.reserve(entry.Columns().types.size());
  for (const auto& type : entry.Columns().types) {
    sent.push_back(ClickHouseSendType(type));
  }
  return std::make_unique<InsertState>(context, entry, std::move(sent));
}

SinkResultType ClickHouseInsert::Sink(ExecutionContext& context,
                                      DataChunk& chunk,
                                      OperatorSinkInput& input) const {
  auto& state = input.global_state.Cast<InsertState>();
  const auto count = chunk.size();
  if (count == 0) {
    return SinkResultType::NEED_MORE_INPUT;
  }
  state.cast.Reset();
  ClickHouseCast(context.client, chunk, state.cast, count);
  for (idx_t i = 0; i < state.targets.size(); ++i) {
    if (state.targets[i]) {
      state.cast.data[i].Flatten();
      CheckClickHouseRange(*state.targets[i], state.cast.data[i], count);
    }
  }
  state.writer.Append(state.cast);
  state.count += count;
  if (state.writer.Size() >= kRequestBytes) {
    state.Flush(context.client);
  }
  return SinkResultType::NEED_MORE_INPUT;
}

SinkFinalizeType ClickHouseInsert::Finalize(
  Pipeline&, Event&, ClientContext& context,
  OperatorSinkFinalizeInput& input) const {
  input.global_state.Cast<InsertState>().Flush(context);
  return SinkFinalizeType::READY;
}

SourceResultType ClickHouseInsert::GetDataInternal(ExecutionContext&,
                                                   DataChunk& chunk,
                                                   OperatorSourceInput&) const {
  const auto& state = sink_state->Cast<InsertState>();
  chunk.SetChildCardinality(1);
  chunk.data[0].SetValue(0, Value::BIGINT(static_cast<int64_t>(state.count)));
  return SourceResultType::FINISHED;
}

std::string ClickHouseInsert::GetName() const {
  return _table ? "CLICKHOUSE_INSERT" : "CLICKHOUSE_CREATE_TABLE_AS";
}

InsertionOrderPreservingMap<std::string> ClickHouseInsert::ParamsToString()
  const {
  InsertionOrderPreservingMap<std::string> result;
  result["Table Name"] = _table
                           ? _table->name.GetIdentifierName()
                           : _info->Base().GetTableName().GetIdentifierName();
  return result;
}

PhysicalOperator& ClickHouseCatalog::PlanInsert(
  ClientContext&, PhysicalPlanGenerator& planner, LogicalInsert& op,
  optional_ptr<PhysicalOperator> plan) {
  if (op.return_chunk) {
    throw BinderException(
      "RETURNING clause not supported for insertion into ClickHouse table");
  }
  auto& insert = planner.Make<ClickHouseInsert>(op, op.table);
  insert.children.push_back(*plan);
  return insert;
}

PhysicalOperator& ClickHouseCatalog::PlanCreateTableAs(
  ClientContext&, PhysicalPlanGenerator& planner, LogicalCreateTable& op,
  PhysicalOperator& plan) {
  auto& insert =
    planner.Make<ClickHouseInsert>(op, op.schema, std::move(op.info));
  insert.children.push_back(plan);
  return insert;
}

}  // namespace duckdb
