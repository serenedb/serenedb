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

#include "iresearch/adbc/storage/adbc_insert.hpp"

#include <absl/cleanup/cleanup.h>

#include "iresearch/adbc/storage/adbc_catalog.hpp"
#include "iresearch/common/arrow/arrow_appender.hpp"
#include "iresearch/common/arrow/arrow_converter.hpp"
#include "iresearch/common/arrow/arrow_wrapper.hpp"
#include "iresearch/common/exception/binder_exception.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/function/table/arrow/arrow_duck_schema.hpp"
#include "iresearch/planner/operator/logical_create_table.hpp"
#include "iresearch/planner/operator/logical_insert.hpp"
#include "iresearch/planner/parsed_data/bound_create_table_info.hpp"

namespace duckdb {
namespace {

constexpr idx_t kBatchRows = 60 * STANDARD_VECTOR_SIZE;

struct InsertState final : GlobalSinkState {
  InsertState(ClientContext& context, const AdbcIngestTarget& target,
              bool create)
    : target{target}, session{target.pool->Acquire()}, create{create} {
    NewBatch(context);
  }

  void NewBatch(ClientContext& context) {
    appender = std::make_unique<ArrowAppender>(
      target.types, kBatchRows, context.GetClientProperties(),
      ArrowTypeExtensionData::GetExtensionTypes(context, target.types));
  }

  void Flush(ClientContext& context) {
    AdbcIngest(context, *session, target, create, appender->Finalize());
    create = false;
    NewBatch(context);
  }

  const AdbcIngestTarget& target;
  AdbcPool::Lease session;
  std::unique_ptr<ArrowAppender> appender;
  bool create;
  idx_t count = 0;
};

}  // namespace

void AdbcIngest(ClientContext& context, AdbcSession& session,
                const AdbcIngestTarget& target, bool create, ArrowArray batch) {
  absl::Cleanup release = [&] {
    if (batch.release) {
      batch.release(&batch);
    }
  };
  ArrowSchemaWrapper schema;
  auto properties = context.GetClientProperties();
  ArrowConverter::ToArrowSchema(&schema.arrow_schema, target.types,
                                target.names, properties);
  AdbcQuery query{session};
  query.SetOption(ADBC_INGEST_OPTION_TARGET_TABLE, target.table);
  if (!target.schema.empty()) {
    query.SetOption(ADBC_INGEST_OPTION_TARGET_DB_SCHEMA, target.schema);
  }
  query.SetOption(ADBC_INGEST_OPTION_MODE, create
                                             ? ADBC_INGEST_OPTION_MODE_CREATE
                                             : ADBC_INGEST_OPTION_MODE_APPEND);
  query.Bind(batch, schema.arrow_schema);
  batch.release = nullptr;
  schema.arrow_schema.release = nullptr;
  query.Execute(nullptr);
}

AdbcInsert::AdbcInsert(PhysicalPlan& physical_plan, LogicalOperator& op,
                       AdbcIngestTarget target, bool create)
  : PhysicalOperator{physical_plan, PhysicalOperatorType::EXTENSION, op.types,
                     1},
    _target{std::move(target)},
    _create{create} {}

std::unique_ptr<GlobalSinkState> AdbcInsert::GetGlobalSinkState(
  ClientContext& context) const {
  return std::make_unique<InsertState>(context, _target, _create);
}

SinkResultType AdbcInsert::Sink(ExecutionContext& context, DataChunk& chunk,
                                OperatorSinkInput& input) const {
  auto& state = input.global_state.Cast<InsertState>();
  const auto count = chunk.size();
  if (count == 0) {
    return SinkResultType::NEED_MORE_INPUT;
  }
  state.appender->Append(chunk, 0, count, count);
  state.count += count;
  if (state.appender->RowCount() >= kBatchRows) {
    state.Flush(context.client);
  }
  return SinkResultType::NEED_MORE_INPUT;
}

SinkFinalizeType AdbcInsert::Finalize(Pipeline&, Event&, ClientContext& context,
                                      OperatorSinkFinalizeInput& input) const {
  auto& state = input.global_state.Cast<InsertState>();
  if (state.create || state.appender->RowCount() != 0) {
    state.Flush(context);
  }
  if (_target.created_in) {
    _target.created_in->Cast<AdbcSchemaEntry>().Remember(
      _target.table, _target.names, _target.types);
  }
  return SinkFinalizeType::READY;
}

SourceResultType AdbcInsert::GetDataInternal(ExecutionContext&,
                                             DataChunk& chunk,
                                             OperatorSourceInput&) const {
  const auto& state = sink_state->Cast<InsertState>();
  chunk.SetChildCardinality(1);
  chunk.data[0].SetValue(0, Value::BIGINT(static_cast<int64_t>(state.count)));
  return SourceResultType::FINISHED;
}

std::string AdbcInsert::GetName() const {
  return _create ? "ADBC_CREATE_TABLE_AS" : "ADBC_INSERT";
}

InsertionOrderPreservingMap<std::string> AdbcInsert::ParamsToString() const {
  InsertionOrderPreservingMap<std::string> result;
  result["Table Name"] = _target.table;
  return result;
}

PhysicalOperator& AdbcCatalog::PlanInsert(ClientContext&,
                                          PhysicalPlanGenerator& planner,
                                          LogicalInsert& op,
                                          optional_ptr<PhysicalOperator> plan) {
  if (op.return_chunk) {
    throw BinderException(
      "RETURNING is not supported for an insert into an ADBC table");
  }
  if (op.action_type != OnConflictAction::THROW) {
    throw BinderException(
      "ON CONFLICT is not supported for an insert into an ADBC table");
  }
  auto& table = op.table;
  const auto& columns = table.GetColumns();
  AdbcIngestTarget target{
    .pool = _pool,
    .schema = RemoteSchema(table.ParentSchemaName().GetIdentifierName()),
    .table = table.name.GetIdentifierName(),
  };
  for (const auto& column : columns.Logical()) {
    target.names.push_back(column.Name().GetIdentifierName());
    target.types.push_back(column.Type());
  }
  auto& insert = planner.Make<AdbcInsert>(op, std::move(target), false);
  insert.children.push_back(*plan);
  return insert;
}

PhysicalOperator& AdbcCatalog::PlanCreateTableAs(ClientContext&,
                                                 PhysicalPlanGenerator& planner,
                                                 LogicalCreateTable& op,
                                                 PhysicalOperator& plan) {
  const auto& base = op.info->Base();
  if (base.on_conflict != OnCreateConflict::ERROR_ON_CONFLICT) {
    throw BinderException(
      "CREATE TABLE AS in an ADBC database supports neither IF NOT EXISTS "
      "nor OR REPLACE");
  }
  AdbcIngestTarget target{
    .pool = _pool,
    .schema = RemoteSchema(op.schema.name.GetIdentifierName()),
    .table = base.GetTableName().GetIdentifierName(),
    .created_in = &op.schema,
  };
  for (const auto& column : base.columns.Logical()) {
    target.names.push_back(column.Name().GetIdentifierName());
    target.types.push_back(column.Type());
  }
  auto& insert = planner.Make<AdbcInsert>(op, std::move(target), true);
  insert.children.push_back(plan);
  return insert;
}

}  // namespace duckdb
