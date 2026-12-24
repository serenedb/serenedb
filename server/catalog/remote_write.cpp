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
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <atomic>
#include <iresearch/common/stack_depth.hpp>
#include <iresearch/database_connector/sql_writer.hpp>
#include <iresearch/execution/operator/order/physical_order.hpp>
#include <iresearch/execution/operator/persistent/physical_copy_to_file.hpp>
#include <iresearch/execution/operator/persistent/physical_merge_into.hpp>
#include <iresearch/execution/operator/projection/physical_projection.hpp>
#include <iresearch/execution/operator/scan/physical_table_scan.hpp>
#include <iresearch/execution/physical_operator.hpp>
#include <iresearch/execution/physical_plan_generator.hpp>
#include <iresearch/parser/parsed_data/create_table_info.hpp>
#include <iresearch/parser/statement/create_statement.hpp>
#include <iresearch/planner/expression/bound_cast_expression.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/planner/operator/logical_delete.hpp>
#include <iresearch/planner/operator/logical_insert.hpp>
#include <iresearch/planner/operator/logical_update.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "catalog/remote_files.h"
#include "catalog/remote_plan.h"
#include "catalog/remote_scan.h"
#include "catalog/source.h"
#include "catalog/transaction.h"

namespace sdb::catalog {
namespace {

struct Creation {
  std::unique_ptr<const duckdb::SQLStatement> statement;
  RemotePath target;
};

struct WriteTarget {
  WriteRequest Request() const noexcept {
    return {
      .kind = kind,
      .given = given,
      .defaults = defaults,
      .on_conflict = on_conflict.get(),
      .read = read,
      .in_merge = in_merge,
    };
  }

  const RemoteObject& Create(duckdb::ClientContext& context) const {
    context.Transaction().WriteTo(context, server->header.oid);
    ChangeRemote(context, *server, *creation->statement, creation->target);
    const auto& made =
      DescribeRemote(context, *server, creation->target, nullptr);
    if (!made) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_TABLE),
                      ERR_MSG("relation \"",
                              absl::StrJoin(creation->target, "."),
                              "\" does not exist"));
    }
    return *made;
  }

  std::unique_ptr<FileLayout> Layout(duckdb::ClientContext& context,
                                     const RemoteObject& into) const {
    auto call = CallOf(context, *server);
    return context.Transaction()
      .Remote(context, *server)
      .Layout(call, into, Request());
  }

  std::unique_ptr<RemoteSink> Open(duckdb::ClientContext& context,
                                   const RemoteObject& into) const {
    context.Transaction().WriteTo(context, server->header.oid);
    auto& session = context.Transaction().Remote(context, *server);
    RequireWritable(session);
    auto call = CallOf(context, *server);
    return session.Write(call, into, Request());
  }

  const Object* server = nullptr;
  std::shared_ptr<const RemoteObject> object;
  std::optional<Creation> creation;
  std::vector<uint32_t> given;
  std::vector<uint32_t> defaults;
  std::shared_ptr<const duckdb::OnConflictInfo> on_conflict;
  const duckdb::FunctionData* read = nullptr;
  WriteKind kind = WriteKind::Insert;
  bool in_merge = false;
};

struct SinkState final : duckdb::GlobalSinkState {
  std::unique_ptr<RemoteSink> sink;
  std::atomic<uint64_t> rows{0};
};

struct ThreadSinkState final : duckdb::LocalSinkState {
  std::unique_ptr<RemoteSink> sink;
  duckdb::DataChunk rows;
};

struct PassedState final : duckdb::GlobalOperatorState {
  std::unique_ptr<RemoteSink> sink;
};

struct ThreadPassedState final : duckdb::OperatorState {
  std::unique_ptr<RemoteSink> sink;
  duckdb::DataChunk row_ids;
};

void Pick(duckdb::DataChunk& from, const std::vector<duckdb::idx_t>& columns,
          duckdb::DataChunk& to) {
  if (to.ColumnCount() == 0) {
    std::vector<duckdb::LogicalType> types;
    types.reserve(columns.size());
    for (const auto column : columns) {
      types.push_back(from.data[column].GetType());
    }
    to.InitializeEmpty(types);
  }
  for (duckdb::idx_t i = 0; i != columns.size(); ++i) {
    to.data[i].Reference(from.data[columns[i]]);
  }
  to.SetChildCardinality(from.size());
}

class CopyToRemoteFiles final : public duckdb::PhysicalCopyToFile {
 public:
  CopyToRemoteFiles(duckdb::PhysicalPlan& plan, const WriteTarget& target,
                    duckdb::CopyFunction function, duckdb::idx_t rows)
    : PhysicalCopyToFile{plan,
                         duckdb::GetCopyFunctionReturnLogicalTypes(
                           duckdb::CopyFunctionReturnType::
                             WRITTEN_FILE_STATISTICS),
                         std::move(function), nullptr, rows},
      _target{target} {
    use_tmp_file = false;
    per_thread_output = false;
    parallel = true;
    overwrite_mode = duckdb::CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE;
    return_type = duckdb::CopyFunctionReturnType::WRITTEN_FILE_STATISTICS;
    filename_pattern.SetFilenamePattern("{uuidv7}");
  }

  std::unique_ptr<duckdb::GlobalSinkState> GetGlobalSinkState(
    duckdb::ClientContext& context) const final {
    if (_target.creation) {
      auto& self = const_cast<CopyToRemoteFiles&>(*this);
      self._into = &_target.Create(context);
      self.Set(*_target.Layout(context, *_into));
    }
    return PhysicalCopyToFile::GetGlobalSinkState(context);
  }

  void Set(FileLayout& layout) {
    bind_data = std::move(layout.bind_data);
    file_path = std::move(layout.directory);
    file_extension = std::move(layout.extension);
    names = std::move(layout.names);
    expected_types = std::move(layout.types);
    partition_output = !layout.partition_columns.empty();
    partition_columns = std::move(layout.partition_columns);
    write_empty_file = partition_output;
    write_partition_columns = layout.writes_partition_columns;
    hive_file_pattern = layout.partition_directories;
    file_size_bytes = layout.file_bytes;
    batch_size = layout.group_rows;
    batch_size_bytes = layout.group_bytes;
    order_columns = std::move(layout.order);
  }

  const RemoteObject& Into() const noexcept { return *_into; }

 private:
  const WriteTarget& _target;
  const RemoteObject* _into = _target.object.get();
};

class PassToRemote final : public duckdb::PhysicalOperator {
 public:
  PassToRemote(duckdb::PhysicalPlan& plan, const WriteTarget& target,
               std::vector<duckdb::LogicalType> types,
               std::vector<duckdb::idx_t> values,
               std::vector<duckdb::idx_t> row_ids, duckdb::idx_t rows)
    : PhysicalOperator{plan, duckdb::PhysicalOperatorType::EXTENSION,
                       std::move(types), rows},
      _target{target},
      _values{std::move(values)},
      _row_ids{std::move(row_ids)} {}

  std::string GetName() const final { return "REMOTE_ROWS"; }
  bool ParallelOperator() const final { return true; }
  bool RequiresFinalExecute() const final { return true; }

  std::unique_ptr<duckdb::GlobalOperatorState> GetGlobalOperatorState(
    duckdb::ClientContext& context) const final {
    auto state = std::make_unique<PassedState>();
    state->sink = _target.Open(context, *_target.object);
    return state;
  }

  std::unique_ptr<duckdb::OperatorState> GetOperatorState(
    duckdb::ExecutionContext&) const final {
    return std::make_unique<ThreadPassedState>();
  }

  duckdb::OperatorResultType Execute(duckdb::ExecutionContext&,
                                     duckdb::DataChunk& input,
                                     duckdb::DataChunk& output,
                                     duckdb::GlobalOperatorState& global,
                                     duckdb::OperatorState& local) const final {
    auto& state = local.Cast<ThreadPassedState>();
    if (!state.sink) {
      state.sink = global.Cast<PassedState>().sink->Another();
    }
    Pick(input, _row_ids, state.row_ids);
    state.sink->Write(state.row_ids);
    for (duckdb::idx_t i = 0; i != _values.size(); ++i) {
      output.data[i].Reference(input.data[_values[i]]);
    }
    output.SetChildCardinality(input.size());
    return duckdb::OperatorResultType::NEED_MORE_INPUT;
  }

  duckdb::OperatorFinalizeResultType FinalExecute(
    duckdb::ExecutionContext&, duckdb::DataChunk&, duckdb::GlobalOperatorState&,
    duckdb::OperatorState& local) const final {
    if (auto& sink = local.Cast<ThreadPassedState>().sink) {
      sink->Finish();
    }
    return duckdb::OperatorFinalizeResultType::FINISHED;
  }

  RemoteSink& Sink() const { return *op_state->Cast<PassedState>().sink; }

 private:
  const WriteTarget& _target;
  std::vector<duckdb::idx_t> _values;
  std::vector<duckdb::idx_t> _row_ids;
};

class WriteToRemote final : public duckdb::PhysicalOperator {
 public:
  WriteToRemote(duckdb::PhysicalPlan& plan, WriteTarget target)
    : PhysicalOperator{plan, duckdb::PhysicalOperatorType::EXTENSION,
                       {duckdb::LogicalType::BIGINT}, 1},
      target{std::move(target)} {}

  std::string GetName() const final {
    const auto verb = [&] -> std::string_view {
      switch (target.kind) {
        case WriteKind::Insert:
          return target.creation ? "_CREATE_TABLE_AS" : "_INSERT";
        case WriteKind::Update:
          return "_UPDATE";
        case WriteKind::Delete:
          return "_DELETE";
      }
    }();
    return absl::StrCat(
      absl::AsciiStrToUpper(SourceKindOf(*target.server).name), verb);
  }

  duckdb::InsertionOrderPreservingMap<std::string> ParamsToString()
    const final {
    duckdb::InsertionOrderPreservingMap<std::string> result;
    result["Table"] = absl::StrJoin(target.object->path, ".");
    return result;
  }

  bool IsSink() const final { return true; }
  bool ParallelSink() const final {
    return !files && target.kind == WriteKind::Delete &&
           SourceKindOf(*target.server).parallel_deletes;
  }

  std::unique_ptr<duckdb::GlobalSinkState> GetGlobalSinkState(
    duckdb::ClientContext& context) const final {
    auto state = std::make_unique<SinkState>();
    if (!files) {
      state->sink = target.Open(context, target.creation
                                           ? target.Create(context)
                                           : *target.object);
    }
    return state;
  }

  std::unique_ptr<duckdb::LocalSinkState> GetLocalSinkState(
    duckdb::ExecutionContext&) const final {
    return std::make_unique<ThreadSinkState>();
  }

  duckdb::SinkResultType Sink(duckdb::ExecutionContext& context,
                              duckdb::DataChunk& chunk,
                              duckdb::OperatorSinkInput& input) const final {
    auto& state = input.global_state.Cast<SinkState>();
    if (files) {
      Files(context.client, state).Written(chunk);
      return duckdb::SinkResultType::NEED_MORE_INPUT;
    }
    auto& local = input.local_state.Cast<ThreadSinkState>();
    if (ParallelSink() && !local.sink) {
      local.sink = state.sink->Another();
    }
    auto& sink = local.sink ? *local.sink : *state.sink;
    if (columns.empty()) {
      sink.Write(chunk);
    } else {
      Pick(chunk, columns, local.rows);
      sink.Write(local.rows);
    }
    return duckdb::SinkResultType::NEED_MORE_INPUT;
  }

  duckdb::SinkCombineResultType Combine(
    duckdb::ExecutionContext&,
    duckdb::OperatorSinkCombineInput& input) const final {
    if (auto& sink = input.local_state.Cast<ThreadSinkState>().sink) {
      sink->Finish();
    }
    return duckdb::SinkCombineResultType::FINISHED;
  }

  duckdb::SinkFinalizeType Finalize(
    duckdb::Pipeline&, duckdb::Event&, duckdb::ClientContext& context,
    duckdb::OperatorSinkFinalizeInput& input) const final {
    auto& state = input.global_state.Cast<SinkState>();
    auto& sink = files ? Files(context, state) : *state.sink;
    state.rows.store(sink.Finish(), std::memory_order_relaxed);
    return duckdb::SinkFinalizeType::READY;
  }

  bool IsSource() const final { return true; }

  duckdb::SourceResultType GetDataInternal(
    duckdb::ExecutionContext&, duckdb::DataChunk& chunk,
    duckdb::OperatorSourceInput&) const final {
    chunk.data[0].Append(
      duckdb::Value::BIGINT(static_cast<int64_t>(sink_state->Cast<SinkState>()
                                                   .rows.load(
                                                     std::memory_order_relaxed))));
    chunk.SetChildCardinality(1);
    return duckdb::SourceResultType::FINISHED;
  }

  WriteTarget target;
  std::vector<duckdb::idx_t> columns;
  const CopyToRemoteFiles* files = nullptr;
  const PassToRemote* passed = nullptr;

 private:
  RemoteSink& Files(duckdb::ClientContext& context, SinkState& state) const {
    if (passed) {
      return passed->Sink();
    }
    if (!state.sink) {
      state.sink = target.Open(context, files->Into());
    }
    return *state.sink;
  }
};

const duckdb::FunctionData* FindRead(const duckdb::PhysicalOperator& plan,
                                     const RemoteObject& object) {
  duckdb::StackDepth::Check();
  if (plan.type == duckdb::PhysicalOperatorType::MERGE_ACTION_SOURCE) {
    const auto& input =
      plan.Cast<duckdb::PhysicalMergeActionSource>().merge_input;
    return input ? FindRead(*input, object) : nullptr;
  }
  if (plan.type == duckdb::PhysicalOperatorType::TABLE_SCAN) {
    const auto& scan = plan.Cast<duckdb::PhysicalTableScan>();
    const bool finds_rows =
      absl::c_all_of(object.row_id_columns, [&](duckdb::column_t id) {
        return absl::c_any_of(scan.column_ids, [&](const auto& column) {
          return column.HasPrimaryIndex() && column.GetPrimaryIndex() == id;
        });
      });
    return finds_rows ? scan.bind_data.get() : nullptr;
  }
  for (const auto& child : plan.children) {
    if (const auto* found = FindRead(child.get(), object)) {
      return found;
    }
  }
  return nullptr;
}

std::vector<uint32_t> Positions(
  std::span<const duckdb::PhysicalIndex> columns) {
  std::vector<uint32_t> positions;
  positions.reserve(columns.size());
  for (const auto column : columns) {
    positions.push_back(static_cast<uint32_t>(column.index));
  }
  return positions;
}

std::vector<uint32_t> AllOf(const RemoteObject& object) {
  std::vector<uint32_t> positions;
  positions.reserve(object.columns.size());
  for (uint32_t i = 0; i != object.columns.size(); ++i) {
    positions.push_back(i);
  }
  return positions;
}

duckdb::PhysicalOperator& Project(
  duckdb::PhysicalPlanGenerator& planner, duckdb::PhysicalOperator& child,
  std::vector<std::unique_ptr<duckdb::Expression>> expressions) {
  if (expressions.empty()) {
    return child;
  }
  std::vector<duckdb::LogicalType> types;
  types.reserve(expressions.size());
  for (const auto& expression : expressions) {
    types.push_back(expression->GetReturnType());
  }
  auto& projection = planner.Make<duckdb::PhysicalProjection>(
    std::move(types), std::move(expressions), child.estimated_cardinality);
  projection.children.push_back(child);
  return projection;
}

duckdb::PhysicalOperator& Cast(duckdb::ClientContext& context,
                               duckdb::PhysicalPlanGenerator& planner,
                               duckdb::PhysicalOperator& child,
                               const RemoteObject& object) {
  const auto& types = child.GetTypes();
  std::vector<std::unique_ptr<duckdb::Expression>> expressions;
  expressions.reserve(types.size());
  bool casts = false;
  for (duckdb::idx_t i = 0; i != types.size(); ++i) {
    std::unique_ptr<duckdb::Expression> value =
      std::make_unique<duckdb::BoundReferenceExpression>(types[i], i);
    if (const auto& type = object.columns[i].type; type != types[i]) {
      value = duckdb::BoundCastExpression::AddCastToType(
        context, std::move(value), type);
      casts = true;
    }
    expressions.push_back(std::move(value));
  }
  return casts ? Project(planner, child, std::move(expressions)) : child;
}

duckdb::PhysicalOperator& Order(duckdb::ClientContext& context,
                                duckdb::PhysicalPlanGenerator& planner,
                                duckdb::PhysicalOperator& child,
                                std::vector<duckdb::BoundOrderByNode> keys) {
  const auto& types = child.GetTypes();
  std::vector<duckdb::idx_t> columns(types.size());
  absl::c_iota(columns, duckdb::idx_t{0});
  auto& order = planner.Make<duckdb::PhysicalOrder>(
    context, types, types, std::move(keys), std::move(columns),
    child.estimated_cardinality);
  order.children.push_back(child);
  return order;
}

duckdb::PhysicalOperator& PlanFiles(duckdb::ClientContext& context,
                                    duckdb::PhysicalPlanGenerator& planner,
                                    WriteToRemote& write, FileLayout& layout,
                                    duckdb::PhysicalOperator& child) {
  std::reference_wrapper<duckdb::PhysicalOperator> rows = child;
  if (layout.partition_columns.empty() && !layout.order.empty()) {
    rows = Order(context, planner, rows, std::move(layout.order));
    layout.order.clear();
  }
  rows = Project(planner, rows, std::move(layout.projection));
  auto& copy =
    planner
      .Make<CopyToRemoteFiles>(write.target, std::move(layout.function),
                               rows.get().estimated_cardinality)
      .Cast<CopyToRemoteFiles>();
  copy.Set(layout);
  copy.children.push_back(rows);
  write.files = &copy;
  write.children.push_back(copy);
  return write;
}

void RefuseReturning(bool returning, const RemoteRelation& relation) {
  if (returning) {
    ThrowRemoteCannot(*relation.server, "use RETURNING");
  }
}

duckdb::PhysicalOperator& PlanInsert(duckdb::ClientContext& context,
                                     duckdb::PhysicalPlanGenerator& planner,
                                     const RemoteRelation& relation,
                                     duckdb::LogicalInsert& insert,
                                     duckdb::PhysicalOperator& child) {
  RefuseReturning(insert.return_chunk, relation);
  const bool fills = SourceKindOf(*relation.server).fills_defaults;
  auto& write =
    planner
      .Make<WriteToRemote>(WriteTarget{
        .server = relation.server,
        .object = relation.object,
        .given = fills ? AllOf(*relation.object) : Positions(insert.columns),
        .on_conflict = std::move(insert.on_conflict),
        .in_merge =
          child.type == duckdb::PhysicalOperatorType::MERGE_ACTION_SOURCE,
      })
      .Cast<WriteToRemote>();
  if (const auto layout = write.target.Layout(context, *relation.object)) {
    return PlanFiles(context, planner, write, *layout, child);
  }
  write.children.push_back(child);
  return write;
}

duckdb::PhysicalOperator& PlanUpdate(duckdb::ClientContext& context,
                                     duckdb::PhysicalPlanGenerator& planner,
                                     const RemoteRelation& relation,
                                     duckdb::LogicalUpdate& update,
                                     duckdb::PhysicalOperator& child) {
  RefuseReturning(update.return_chunk || update.capture_old_rows, relation);
  const auto& object = *relation.object;
  const auto width = child.GetTypes().size();
  const auto ids = object.row_id_columns.size();
  WriteTarget target{
    .server = relation.server,
    .object = relation.object,
    .read = FindRead(child, object),
    .kind = WriteKind::Update,
    .in_merge = child.type == duckdb::PhysicalOperatorType::MERGE_ACTION_SOURCE,
  };
  std::vector<duckdb::idx_t> row_ids;
  row_ids.reserve(ids);
  for (auto i = width - ids; i != width; ++i) {
    row_ids.push_back(i);
  }
  std::vector<duckdb::idx_t> values;
  values.reserve(update.columns.size());
  const auto value_of = [&](size_t i) {
    return update.expressions[i]
      ->Cast<duckdb::BoundReferenceExpression>()
      .Index();
  };
  if (!SourceKindOf(*relation.server).update_needs_whole_row) {
    for (size_t i = 0; i != update.columns.size(); ++i) {
      const auto column = static_cast<uint32_t>(update.columns[i].index);
      if (update.expressions[i]->GetExpressionType() ==
          duckdb::ExpressionType::VALUE_DEFAULT) {
        target.defaults.push_back(column);
        continue;
      }
      target.given.push_back(column);
      values.push_back(value_of(i));
    }
    auto& write =
      planner.Make<WriteToRemote>(std::move(target)).Cast<WriteToRemote>();
    write.columns = std::move(row_ids);
    write.columns.insert(write.columns.end(), values.begin(), values.end());
    write.children.push_back(child);
    return write;
  }
  target.given = AllOf(object);
  values.resize(object.columns.size());
  for (size_t i = 0; i != update.columns.size(); ++i) {
    values[update.columns[i].index] = value_of(i);
  }
  values.insert(values.end(), row_ids.begin(),
                row_ids.begin() + object.row_ids_written);
  std::vector<duckdb::LogicalType> types;
  types.reserve(values.size());
  for (const auto value : values) {
    types.push_back(child.GetTypes()[value]);
  }
  auto& write =
    planner.Make<WriteToRemote>(std::move(target)).Cast<WriteToRemote>();
  auto& passed = planner
                   .Make<PassToRemote>(write.target, std::move(types),
                                       std::move(values), std::move(row_ids),
                                       child.estimated_cardinality)
                   .Cast<PassToRemote>();
  passed.children.push_back(child);
  write.passed = &passed;
  const auto layout = write.target.Layout(context, object);
  return PlanFiles(context, planner, write, *layout, passed);
}

duckdb::PhysicalOperator& PlanDelete(duckdb::PhysicalPlanGenerator& planner,
                                     const RemoteRelation& relation,
                                     duckdb::LogicalDelete& remove,
                                     duckdb::PhysicalOperator& child) {
  RefuseReturning(remove.return_chunk, relation);
  auto& write =
    planner
      .Make<WriteToRemote>(WriteTarget{
        .server = relation.server,
        .object = relation.object,
        .read = FindRead(child, *relation.object),
        .kind = WriteKind::Delete,
        .in_merge =
          child.type == duckdb::PhysicalOperatorType::MERGE_ACTION_SOURCE,
      })
      .Cast<WriteToRemote>();
  const auto ids = relation.object->row_id_columns.size();
  write.columns.reserve(ids);
  for (size_t i = 0; i != ids; ++i) {
    write.columns.push_back(
      remove.expressions[i]->Cast<duckdb::BoundReferenceExpression>().Index());
  }
  write.children.push_back(child);
  return write;
}

}  // namespace

duckdb::PhysicalOperator& WriteRemote(duckdb::ClientContext& context,
                                      duckdb::PhysicalPlanGenerator& planner,
                                      const RemoteRelation& relation,
                                      duckdb::LogicalOperator& write,
                                      duckdb::PhysicalOperator& child) {
  if (!relation.object->text.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
      ERR_MSG("cannot change view \"", relation.object->path.back(), "\""));
  }
  switch (write.type) {
    case duckdb::LogicalOperatorType::LOGICAL_INSERT:
      return PlanInsert(context, planner, relation,
                        write.Cast<duckdb::LogicalInsert>(), child);
    case duckdb::LogicalOperatorType::LOGICAL_UPDATE:
    case duckdb::LogicalOperatorType::LOGICAL_DELETE:
      break;
    default:
      ThrowRemoteCannot(*relation.server, "run this statement");
  }
  if (relation.object->row_identity == RowIdentity::None) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("cannot update or delete rows of \"",
              absl::StrJoin(relation.object->path, "."), "\" on server \"",
              relation.server->header.name, "\""),
      ERR_DETAIL("The table has nothing that identifies a row."));
  }
  return write.type == duckdb::LogicalOperatorType::LOGICAL_UPDATE
           ? PlanUpdate(context, planner, relation,
                        write.Cast<duckdb::LogicalUpdate>(), child)
           : PlanDelete(planner, relation, write.Cast<duckdb::LogicalDelete>(),
                        child);
}

duckdb::PhysicalOperator& CreateRemote(
  duckdb::ClientContext& context, duckdb::PhysicalPlanGenerator& planner,
  const Object& server, std::unique_ptr<const duckdb::SQLStatement> create,
  RemotePath target, duckdb::PhysicalOperator& child) {
  auto& session = context.Transaction().Remote(context, server);
  auto call = CallOf(context, server);
  auto planned = std::make_shared<const RemoteObject>(
    session.Planned(call, *create, target));
  auto& rows = Cast(context, planner, child, *planned);
  auto given = AllOf(*planned);
  auto& write = planner
                  .Make<WriteToRemote>(WriteTarget{
                    .server = &server,
                    .object = std::move(planned),
                    .creation =
                      Creation{
                        .statement = std::move(create),
                        .target = std::move(target),
                      },
                    .given = std::move(given),
                  })
                  .Cast<WriteToRemote>();
  if (const auto layout = write.target.Layout(context, *write.target.object)) {
    return PlanFiles(context, planner, write, *layout, rows);
  }
  write.children.push_back(rows);
  return write;
}

bool SendsConflict(const RemoteRelation& relation,
                   const duckdb::OnConflictInfo& conflict) {
  const auto& kind = SourceKindOf(*relation.server);
  std::string text;
  return kind.on_conflict &&
         remote::AppendOnConflict(*kind.dialect, text,
                                  relation.object->path.back(), conflict);
}

}  // namespace sdb::catalog
