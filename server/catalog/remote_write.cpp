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

#include <iresearch/common/stack_depth.hpp>
#include <iresearch/database_connector/sql_writer.hpp>
#include <iresearch/execution/operator/persistent/physical_merge_into.hpp>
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
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "catalog/remote_files.hpp"
#include "catalog/remote_plan.hpp"
#include "catalog/remote_scan.hpp"
#include "catalog/source.hpp"
#include "catalog/transaction.hpp"

namespace sdb::catalog {
namespace {

struct Creation {
  std::shared_ptr<const duckdb::SQLStatement> statement;
  RemotePath target;
};

struct WriteTarget {
  const Object& Server(duckdb::ClientContext& context) const {
    return context.View().Get(server);
  }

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

  void Create(duckdb::ClientContext& context) const {
    ChangeRemote(context, Server(context), *creation->statement,
                 creation->target);
  }

  const RemoteObject& Into(duckdb::ClientContext& context) const {
    return creation ? *GetRemote(context, Server(context), creation->target)
                    : *object;
  }

  std::unique_ptr<FileLayout> Layout(duckdb::ClientContext& context,
                                     const RemoteObject& into) const {
    const auto& at = Server(context);
    auto call = CallOf(context, at);
    return context.Transaction()
      .Remote(context, at)
      .Layout(call, into, Request());
  }

  std::unique_ptr<RemoteSink> Open(duckdb::ClientContext& context,
                                   const RemoteObject& into) const {
    const auto& at = Server(context);
    auto& session = context.Transaction().Remote(context, at);
    RequireWritable(session);
    auto call = CallOf(context, at);
    return session.Write(call, into, Request());
  }

  const SourceKind* source = nullptr;
  Oid server = 0;
  std::shared_ptr<const RemoteObject> object;
  std::optional<Creation> creation;
  std::vector<uint32_t> given;
  std::vector<uint32_t> defaults;
  std::shared_ptr<const duckdb::OnConflictInfo> on_conflict;
  const duckdb::FunctionData* read = nullptr;
  WriteKind kind = WriteKind::Insert;
  bool in_merge = false;
};

struct PassedState final : duckdb::GlobalOperatorState {
  std::unique_ptr<RemoteSink> sink;
};

struct ThreadPassedState final : duckdb::OperatorState {
  std::unique_ptr<RemoteSink> sink;
  duckdb::DataChunk row_ids;
};

class CopyToRemoteFiles final : public CopyToFiles {
 public:
  CopyToRemoteFiles(duckdb::PhysicalPlan& plan, const WriteTarget& target,
                    duckdb::CopyFunction function, duckdb::idx_t rows)
    : CopyToFiles{plan, std::move(function), rows}, _target{target} {}

  std::unique_ptr<duckdb::GlobalSinkState> GetGlobalSinkState(
    duckdb::ClientContext& context) const final {
    if (_target.creation) {
      _target.Create(context);
      const_cast<CopyToRemoteFiles*>(this)->Set(
        *_target.Layout(context, _target.Into(context)));
    }
    return CopyToFiles::GetGlobalSinkState(context);
  }

 private:
  const WriteTarget& _target;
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
    auto& state = irs::utils::downCast<ThreadPassedState>(local);
    if (!state.sink) {
      state.sink = irs::utils::downCast<PassedState>(global).sink->Another();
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
    if (auto& sink = irs::utils::downCast<ThreadPassedState>(local).sink) {
      sink->Finish();
    }
    return duckdb::OperatorFinalizeResultType::FINISHED;
  }

  RemoteSink& SharedSink() const { return *irs::utils::downCast<PassedState>(*op_state).sink; }

 private:
  const WriteTarget& _target;
  std::vector<duckdb::idx_t> _values;
  std::vector<duckdb::idx_t> _row_ids;
};

class WriteToRemote final : public WriteSink {
 public:
  WriteToRemote(duckdb::PhysicalPlan& plan, WriteTarget target)
    : WriteSink{plan, {duckdb::LogicalType::BIGINT}},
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
    return absl::StrCat(absl::AsciiStrToUpper(target.source->name), verb);
  }

  duckdb::InsertionOrderPreservingMap<std::string> ParamsToString()
    const final {
    duckdb::InsertionOrderPreservingMap<std::string> result;
    result["Table"] = absl::StrJoin(target.object->path, ".");
    return result;
  }

  WriteTarget target;
  const PassToRemote* passed = nullptr;

 private:
  RemoteSink& Open(duckdb::ClientContext& context,
                   std::unique_ptr<RemoteSink>& own) const final {
    if (passed) {
      return passed->SharedSink();
    }
    if (target.creation && !takes_files) {
      target.Create(context);
    }
    own = target.Open(context, target.Into(context));
    return *own;
  }
};

const duckdb::FunctionData* FindRead(const duckdb::PhysicalOperator& plan,
                                     const RemoteObject& object) {
  duckdb::StackDepth::Check();
  if (plan.type == duckdb::PhysicalOperatorType::MERGE_ACTION_SOURCE) {
    const auto& input =
      irs::utils::downCast<duckdb::PhysicalMergeActionSource>(plan).merge_input;
    return input ? FindRead(*input, object) : nullptr;
  }
  if (plan.type == duckdb::PhysicalOperatorType::TABLE_SCAN) {
    const auto& scan = irs::utils::downCast<duckdb::PhysicalTableScan>(plan);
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

bool ComesFromMerge(const duckdb::PhysicalOperator& rows) {
  const auto* plan = &rows;
  while (plan->type == duckdb::PhysicalOperatorType::PROJECTION) {
    plan = &plan->children[0].get();
  }
  return plan->type == duckdb::PhysicalOperatorType::MERGE_ACTION_SOURCE;
}

WriteTarget TargetOf(const RemoteRelation& relation, WriteKind kind,
                     const duckdb::PhysicalOperator& child) {
  return {
    .source = &SourceKindOf(*relation.server),
    .server = relation.server->header.oid,
    .object = relation.object,
    .read =
      kind == WriteKind::Insert ? nullptr : FindRead(child, *relation.object),
    .kind = kind,
    .in_merge = ComesFromMerge(child),
  };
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

duckdb::PhysicalOperator& Cast(duckdb::ClientContext& context,
                               duckdb::PhysicalPlanGenerator& planner,
                               duckdb::PhysicalOperator& child,
                               const RemoteObject& object) {
  const auto& types = child.GetTypes();
  std::vector<std::unique_ptr<duckdb::Expression>> expressions;
  expressions.reserve(types.size());
  for (duckdb::idx_t i = 0; i != types.size(); ++i) {
    std::unique_ptr<duckdb::Expression> value =
      std::make_unique<duckdb::BoundReferenceExpression>(types[i], i);
    if (const auto& type = object.columns[i].type; type != types[i]) {
      value = duckdb::BoundCastExpression::AddCastToType(
        context, std::move(value), type);
    }
    expressions.push_back(std::move(value));
  }
  return Project(planner, child, std::move(expressions));
}

duckdb::PhysicalOperator& Fill(duckdb::ClientContext& context,
                               duckdb::PhysicalPlanGenerator& planner,
                               WriteToRemote& write,
                               duckdb::PhysicalOperator& rows) {
  const auto layout = write.target.Layout(context, *write.target.object);
  if (!layout) {
    write.children.push_back(rows);
    return write;
  }
  auto& copy =
    irs::utils::downCast<CopyToRemoteFiles>(planner
      .Make<CopyToRemoteFiles>(write.target, std::move(layout->function),
                               rows.estimated_cardinality));
  PlanFiles(context, planner, write, copy, *layout, rows);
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
  auto target = TargetOf(relation, WriteKind::Insert, child);
  target.given =
    target.source->fill ? AllOf(*relation.object) : Positions(insert.columns);
  target.on_conflict = std::move(insert.on_conflict);
  auto& write =
    irs::utils::downCast<WriteToRemote>(planner.Make<WriteToRemote>(std::move(target)));
  return Fill(context, planner, write, child);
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
  auto target = TargetOf(relation, WriteKind::Update, child);
  std::vector<duckdb::idx_t> row_ids;
  row_ids.reserve(ids);
  for (auto i = width - ids; i != width; ++i) {
    row_ids.push_back(i);
  }
  std::vector<duckdb::idx_t> values;
  values.reserve(update.columns.size());
  const auto value_of = [&](size_t i) {
    return irs::utils::downCast<duckdb::BoundReferenceExpression>(*update.expressions[i])
      .Index();
  };
  if (!target.source->update_needs_whole_row) {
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
      irs::utils::downCast<WriteToRemote>(planner.Make<WriteToRemote>(std::move(target)));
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
    irs::utils::downCast<WriteToRemote>(planner.Make<WriteToRemote>(std::move(target)));
  auto& passed =
    irs::utils::downCast<PassToRemote>(planner
      .Make<PassToRemote>(write.target, std::move(types), std::move(values),
                          std::move(row_ids), child.estimated_cardinality));
  passed.children.push_back(child);
  write.passed = &passed;
  return Fill(context, planner, write, passed);
}

duckdb::PhysicalOperator& PlanDelete(duckdb::PhysicalPlanGenerator& planner,
                                     const RemoteRelation& relation,
                                     duckdb::LogicalDelete& remove,
                                     duckdb::PhysicalOperator& child) {
  RefuseReturning(remove.return_chunk, relation);
  auto& write =
    irs::utils::downCast<WriteToRemote>(planner.Make<WriteToRemote>(TargetOf(relation, WriteKind::Delete, child)));
  const auto ids = relation.object->row_id_columns.size();
  write.columns.reserve(ids);
  for (size_t i = 0; i != ids; ++i) {
    write.columns.push_back(
      irs::utils::downCast<duckdb::BoundReferenceExpression>(*remove.expressions[i]).Index());
  }
  write.parallel = write.target.source->parallel_deletes;
  write.children.push_back(child);
  return write;
}

}  // namespace

duckdb::PhysicalOperator& WriteRemote(duckdb::ClientContext& context,
                                      duckdb::PhysicalPlanGenerator& planner,
                                      const RemoteRelation& relation,
                                      duckdb::LogicalOperator& write,
                                      duckdb::PhysicalOperator& child) {
  switch (write.type) {
    case duckdb::LogicalOperatorType::LOGICAL_INSERT:
      return PlanInsert(context, planner, relation,
                        irs::utils::downCast<duckdb::LogicalInsert>(write), child);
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
                        irs::utils::downCast<duckdb::LogicalUpdate>(write), child)
           : PlanDelete(planner, relation, irs::utils::downCast<duckdb::LogicalDelete>(write),
                        child);
}

duckdb::PhysicalOperator& CreateRemote(
  duckdb::ClientContext& context, duckdb::PhysicalPlanGenerator& planner,
  const Object& server, std::shared_ptr<const duckdb::SQLStatement> create,
  RemotePath target, duckdb::PhysicalOperator& child) {
  auto& session = context.Transaction().Remote(context, server);
  auto call = CallOf(context, server);
  auto planned = std::make_shared<const RemoteObject>(
    session.Planned(call, *create, target));
  auto& rows = Cast(context, planner, child, *planned);
  auto given = AllOf(*planned);
  auto& write = irs::utils::downCast<WriteToRemote>(planner
                  .Make<WriteToRemote>(WriteTarget{
                    .source = &SourceKindOf(server),
                    .server = server.header.oid,
                    .object = std::move(planned),
                    .creation =
                      Creation{
                        .statement = std::move(create),
                        .target = std::move(target),
                      },
                    .given = std::move(given),
                  }));
  return Fill(context, planner, write, rows);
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
