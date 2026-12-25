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

#include "connector/functions/es_write.h"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <simdjson.h>

#include <iresearch/common/enums/merge_action_type.hpp>
#include <iresearch/common/vector/unified_vector_format.hpp>
#include <iresearch/common/vector_operations/vector_operations.hpp>
#include <iresearch/execution/executor.hpp>
#include <iresearch/execution/operator/helper/physical_result_sink.hpp>
#include <iresearch/execution/physical_plan_generator.hpp>
#include <iresearch/main/buffered_data/simple_buffered_data.hpp>
#include <iresearch/main/client_data.hpp>
#include <iresearch/main/prepared_statement_data.hpp>
#include <iresearch/main/query_profiler.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/comparison_expression.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/parser/expression/operator_expression.hpp>
#include <iresearch/parser/expression/parameter_expression.hpp>
#include <iresearch/parser/expression/star_expression.hpp>
#include <iresearch/parser/expression/subquery_expression.hpp>
#include <iresearch/parser/query_node/select_node.hpp>
#include <iresearch/parser/statement/delete_statement.hpp>
#include <iresearch/parser/statement/insert_statement.hpp>
#include <iresearch/parser/tableref/basetableref.hpp>
#include <iresearch/parser/tableref/table_function_ref.hpp>
#include <iresearch/planner/planner.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/error_mapping.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <yaclib/coro/await.hpp>

#include "connector/functions/es_alias.h"
#include "connector/functions/es_mapping.h"
#include "connector/functions/es_vector.h"
#include "pg/connection_context.h"
#include "utils/simdjson_sink.h"

namespace sdb::connector {
namespace {

constexpr std::string_view kIds = "1";

std::unique_ptr<duckdb::BaseTableRef> Target(std::string_view index) {
  auto table = std::make_unique<duckdb::BaseTableRef>();
  table->SetQualifiedName(duckdb::Identifier{}, duckdb::Identifier{"es"},
                          duckdb::Identifier{index});
  return table;
}

auto Column(std::string_view name) {
  return std::make_unique<duckdb::ColumnRefExpression>(
    duckdb::Identifier{name});
}

bool BindsIds(const EsBulkInput* input) {
  constexpr size_t kMinListSize = 32;
  return !input || input->group.size() >= kMinListSize;
}

template<typename... Args>
auto Call(std::string_view name, Args... args) {
  std::vector<std::unique_ptr<duckdb::ParsedExpression>> list;
  (list.emplace_back(std::move(args)), ...);
  return duckdb::FunctionExpression::Builtin(duckdb::Identifier{name},
                                             std::move(list));
}

std::unique_ptr<duckdb::ParsedExpression> HasGivenId(const EsStatement& write,
                                                     const EsBulkInput* input) {
  if (!BindsIds(input)) {
    std::vector<std::unique_ptr<duckdb::ParsedExpression>> operands;
    operands.reserve(input->group.size() + 1);
    operands.emplace_back(Column("_id"));
    for (const auto* item : input->group) {
      operands.emplace_back(
        duckdb::ConstantExpression::String(std::string{item->id}));
    }
    return std::make_unique<duckdb::OperatorExpression>(
      duckdb::ExpressionType::COMPARE_IN, std::move(operands));
  }
  auto ids = std::make_unique<duckdb::ParameterExpression>();
  ids->IdentifierMutable() = duckdb::Identifier{kIds};
  if (write.single) {
    return std::make_unique<duckdb::ComparisonExpression>(
      duckdb::ExpressionType::COMPARE_EQUAL, Column("_id"), std::move(ids));
  }
  return Call(
    "list_contains",
    Call("cast_to_type", std::move(ids), Call("list_value", Column("_id"))),
    Column("_id"));
}

auto Select(std::unique_ptr<duckdb::SelectNode> node) {
  auto select = std::make_unique<duckdb::SelectStatement>();
  select->node = std::move(node);
  return select;
}

auto StoredDocuments(const EsStatement& write, const EsBulkInput* input) {
  auto node = std::make_unique<duckdb::SelectNode>();
  node->select_list.emplace_back(Column("_id"));
  node->select_list.emplace_back(Call(kEsWholeSourceFunction, Column(kEsRow)));
  node->from_table = Target(write.index);
  node->from_table->alias = duckdb::Identifier{kEsRow};
  node->where_clause = HasGivenId(write, input);
  auto query = std::make_unique<duckdb::SubqueryExpression>();
  query->GetSubqueryTypeMutable() = duckdb::SubqueryType::SCALAR;
  query->SubqueryMutable() = Select(std::move(node));
  return query;
}

std::unique_ptr<duckdb::SQLStatement> DeleteGiven(const EsStatement& write,
                                                  const EsBulkInput* input) {
  auto node = std::make_unique<duckdb::DeleteQueryNode>();
  node->table = Target(write.index);
  node->condition = HasGivenId(write, input);
  if (!write.single) {
    node->returning_list.emplace_back(Column("_id"));
  }
  auto statement = std::make_unique<duckdb::DeleteStatement>();
  statement->node = std::move(node);
  return statement;
}

std::unique_ptr<duckdb::SQLStatement> InsertGiven(const EsStatement& write,
                                                  const EsBulkInput* input) {
  const auto kind = write.kind;
  const bool update = kind == EsWriteKind::Update;
  std::vector<std::unique_ptr<duckdb::ParsedExpression>> args;
  args.emplace_back(
    duckdb::ConstantExpression::String(std::string{write.index}));
  if (update) {
    args.emplace_back(StoredDocuments(write, input));
  } else if (write.parallel) {
    args.emplace_back(duckdb::ConstantExpression::Boolean(true));
  }
  auto source = std::make_unique<duckdb::TableFunctionRef>();
  if (input) {
    source->bind_info = std::make_shared<EsGroupedSource>(*input);
  }
  source->function = duckdb::FunctionExpression::Builtin(
    duckdb::Identifier{update ? "es_update_source" : "es_bulk_source"},
    std::move(args));
  auto rows = std::make_unique<duckdb::SelectNode>();
  rows->select_list.emplace_back(std::make_unique<duckdb::StarExpression>());
  rows->from_table = std::move(source);
  auto node = std::make_unique<duckdb::InsertQueryNode>();
  node->SetQualifiedName(duckdb::Identifier{}, duckdb::Identifier{"es"},
                         duckdb::Identifier{write.index});
  node->column_order = duckdb::InsertColumnOrder::INSERT_BY_POSITION;
  node->select_statement = Select(std::move(rows));
  if (kind != EsWriteKind::Insert) {
    node->table_ref = Target(write.index);
    node->on_conflict_info = std::make_unique<duckdb::OnConflictInfo>();
    node->on_conflict_info->indexed_columns.emplace_back("_id");
    node->on_conflict_info->action_type = kind == EsWriteKind::Ignore
                                            ? duckdb::OnConflictAction::NOTHING
                                            : duckdb::OnConflictAction::REPLACE;
  }
  auto& returning = node->returning_list;
  if (kind == EsWriteKind::Ignore || kind == EsWriteKind::Replace) {
    returning.emplace_back(Column("_id"));
  }
  if (kind == EsWriteKind::Replace) {
    returning.emplace_back(std::make_unique<duckdb::ComparisonExpression>(
      duckdb::ExpressionType::COMPARE_EQUAL,
      Column(duckdb::MERGE_ACTION_COLUMN),
      duckdb::ConstantExpression::String(std::string{
        duckdb::MergeActionName(duckdb::MergeActionType::MERGE_UPDATE)})));
  }
  auto statement = std::make_unique<duckdb::InsertStatement>();
  statement->node = std::move(node);
  return statement;
}

std::string FirstActionIndex(std::string_view body, size_t capacity) {
  const auto line = body.substr(0, body.find('\n'));
  try {
    utils::JsonParser json;
    if (json.Parse(line, capacity) != simdjson::SUCCESS) {
      return {};
    }
    for (auto action : json.Document().get_object()) {
      for (auto param : action.value().get_object()) {
        std::string_view key;
        if (param.unescaped_key().get(key) != simdjson::SUCCESS) {
          return {};
        }
        if (key == "_index") {
          std::string_view index;
          if (param.value().get_string().get(index) == simdjson::SUCCESS) {
            return std::string{index};
          }
          return {};
        }
      }
    }
  } catch (const std::exception&) {
  }
  return {};
}

void FailGroup(std::span<EsWriteItem*> items, const duckdb::ErrorData& error) {
  auto failure = std::make_shared<duckdb::ErrorData>(error);
  for (auto* item : items) {
    if (!item->error && !item->returned) {
      item->error = failure;
    }
  }
}

duckdb::ErrorData AlreadyExists() {
  return irs::SqlException{SQL_ERROR_DATA(ERR_CODE(ERRCODE_UNIQUE_VIOLATION),
                                          ERR_MSG("document already exists")),
                           std::source_location::current()};
}

void MarkReturned(const EsBulkInput& input, duckdb::QueryResult& result) {
  const bool actions = result.ColumnCount() > 1;
  if (!actions && result.RowCount() == input.group.size()) {
    for (auto* item : input.group) {
      item->returned = true;
    }
    return;
  }
  EsItemFinder items{input.group, *input.ids};
  for (auto& chunk : result.Collection().Chunks()) {
    const auto* column = &chunk.data[0];
    std::optional<duckdb::Vector> text;
    if (column->GetType().id() != duckdb::LogicalTypeId::VARCHAR) {
      text.emplace(duckdb::LogicalType::VARCHAR, chunk.size());
      duckdb::VectorOperations::DefaultCast(chunk.data[0], *text, chunk.size());
      column = &*text;
    }
    duckdb::UnifiedVectorFormat ids;
    column->ToUnifiedFormat(ids);
    duckdb::UnifiedVectorFormat updates;
    if (actions) {
      chunk.data[1].ToUnifiedFormat(updates);
    }
    for (size_t row = 0; row < chunk.size(); ++row) {
      auto* item = items.Find(
        ids.GetData<duckdb::string_t>()[ids.sel->get_index(row)].AsView());
      if (!item) {
        continue;
      }
      item->returned = true;
      if (actions && updates.GetData<bool>()[updates.sel->get_index(row)]) {
        item->result = EsResult::Updated;
      }
    }
  }
}

class SqlWriter final : public EsWriter {
 public:
  SqlWriter(duckdb::ClientContext& context, const duckdb::RoleAccess& role)
    : EsWriter{context, false}, _context{context}, _role{role} {}

 private:
  Query Execute(EsStatement write, const EsBulkInput& input) final {
    auto statement = write.Build(&input);
    duckdb::PreparedStatementData data{statement->type};
    duckdb::Planner planner{_context};
    planner.binder->BindAsFunctionBody(_role);
    try {
      planner.CreatePlan(std::move(statement));
    } catch (const std::exception& ex) {
      duckdb::ErrorData error{ex};
      switch (irs::pg::ToSqlError(error).errcode) {
        case ERRCODE_UNDEFINED_TABLE:
        case ERRCODE_UNDEFINED_COLUMN:
        case ERRCODE_WRONG_OBJECT_TYPE:
        case ERRCODE_INVALID_NAME:
        case ERRCODE_INVALID_PARAMETER_VALUE:
        case ERRCODE_INSUFFICIENT_PRIVILEGE:
          co_return std::make_unique<duckdb::QueryResult>(std::move(error));
        default:
          throw;
      }
    }
    _context.OnBoundPlan(*planner.binder, *planner.plan);
    planner.Optimize();
    data.properties = std::move(planner.properties);
    data.names = std::move(planner.names);
    data.types = std::move(planner.types);
    data.value_map = std::move(planner.value_map);
    if (!data.value_map.empty()) {
      data.Bind(_context, write.Values(input));
    }
    duckdb::PhysicalPlanGenerator physical{_context};
    data.physical_plan = physical.Plan(std::move(planner.plan));
    auto sink = std::make_unique<duckdb::PhysicalResultSink>(
      *data.physical_plan, data, duckdb::ResultOrdering::UNORDERED);
    auto buffer = std::make_shared<duckdb::SimpleBufferedData>(
      _context, duckdb::ResultLifetime::RETAINED,
      duckdb::ResultFormatContext{
        data.types, data.names, _context.GetClientProperties(), sink->ordering},
      nullptr);
    sink->SetResultBuffer(buffer);
    duckdb::Executor executor{_context};
    const absl::Cleanup cancel = [&] { executor.CancelTasks(); };
    executor.SetCallerDrives(true);
    executor.SetDriverOnly(true);
    executor.SetResultBuffer(std::move(buffer));
    executor.Initialize(std::move(sink));
    duckdb::QueryResultState state;
    while (!duckdb::IsTerminal(state = executor.ExecuteTask())) {
      if (state != duckdb::QueryResultState::NOT_READY) {
        executor.WaitForTask();
      }
    }
    if (state == duckdb::QueryResultState::EXECUTION_ERROR) {
      executor.ThrowException();
    }
    auto result = executor.GetResult();
    _context.OnStatementEnd();
    ConnectionContext::Get(_context).Transaction().ResetSearchPins(false);
    co_return result;
  }

  std::string Resolve(std::string_view name, bool require_alias) final {
    duckdb::CatalogEntryRetriever retriever{_context, _role};
    return ResolveEsWriteIndex(retriever, name, require_alias);
  }

  void ChangeMapping(
    std::string_view,
    absl::FunctionRef<void(const duckdb::RoleAccess&)> change) final {
    change(_role);
  }

  duckdb::ClientContext& _context;
  const duckdb::RoleAccess& _role;
};

}  // namespace

EsWriteItem* EsItemFinder::Find(std::string_view id) {
  if (const auto it = _known.find(id); it != _known.end()) {
    return it->second;
  }
  while (_next != _items.size()) {
    if (auto* item = _items[_next++]; item->id == id) {
      return item;
    }
  }
  if (_all.empty()) {
    _all.reserve(_items.size());
    for (auto* item : _items) {
      _all.emplace(item->id, item);
    }
  }
  const auto it = _all.find(id);
  return it == _all.end() ? nullptr : it->second;
}

std::string EsStatement::Key() const {
  return absl::StrCat(std::to_underlying(kind), parallel, single, ":", index);
}

std::unique_ptr<duckdb::SQLStatement> EsStatement::Build(
  const EsBulkInput* input) const {
  auto statement = kind == EsWriteKind::Delete ? DeleteGiven(*this, input)
                                               : InsertGiven(*this, input);
  if (ById() && BindsIds(input)) {
    statement->named_param_map.emplace(duckdb::Identifier{kIds}, 1);
  }
  return statement;
}

EsStatement::ArgTypes EsStatement::Types() const {
  if (!ById()) {
    return {};
  }
  const auto id = duckdb::LogicalType::VARCHAR;
  return {{std::string{kIds}, single ? id : duckdb::LogicalType::LIST(id)}};
}

EsStatement::Args EsStatement::Values(const EsBulkInput& input) const {
  Args args;
  if (single) {
    args.try_emplace(duckdb::Identifier{kIds},
                     duckdb::Value{input.group.front()->id},
                     duckdb::LogicalType::VARCHAR);
  } else if (ById()) {
    std::vector<duckdb::Value> ids;
    ids.reserve(input.group.size());
    for (const auto* item : input.group) {
      ids.emplace_back(item->id);
    }
    args.try_emplace(
      duckdb::Identifier{kIds},
      duckdb::Value::LIST(duckdb::LogicalType::VARCHAR, std::move(ids)));
  }
  return args;
}

int ResultErrcode(duckdb::QueryResult& result) {
  return result.HasError()
           ? irs::pg::ToSqlError(result.GetErrorObject()).errcode
           : ERRCODE_SUCCESSFUL_COMPLETION;
}

bool MissesEsIndex(int errcode) {
  return errcode == ERRCODE_UNDEFINED_TABLE ||
         errcode == ERRCODE_UNDEFINED_COLUMN ||
         errcode == ERRCODE_WRONG_OBJECT_TYPE;
}

EsWriter::Query EsWriter::Run(EsStatement statement, const EsBulkInput& input) {
  const auto name = statement.index;
  std::optional<EsBulkInput> aliased;
  const auto use = [&](std::string_view target) {
    statement.index = target;
    if (target != name && !aliased) {
      aliased = input;
      aliased->alias = name;
    }
  };
  if (const auto it = _targets.find(name); it != _targets.end()) {
    use(it->second);
  }
  constexpr int kAttempts = 8;
  for (int attempt = 1;; ++attempt) {
    auto result = co_await Execute(statement, aliased ? *aliased : input);
    if (attempt == kAttempts || !MissesEsIndex(ResultErrcode(*result))) {
      co_return result;
    }
    std::string target;
    try {
      target = Resolve(name, false);
    } catch (const std::exception& ex) {
      _targets.erase(name);
      co_return std::make_unique<duckdb::QueryResult>(duckdb::ErrorData{ex});
    }
    if (target == statement.index) {
      co_return result;
    }
    auto& known = _targets[std::string{name}];
    known = std::move(target);
    use(known);
  }
}

// Items that name one index in different ways are written together, under a
// name that is resolved again when that index is gone: the index's own, if one
// of them uses it, or an alias.
void EsWriter::ResolveItems(std::span<EsWriteItem> items) {
  struct Name {
    std::string_view target;
    std::shared_ptr<const duckdb::ErrorData> error;
    std::shared_ptr<const duckdb::ErrorData> not_alias;
  };
  irs::containers::FlatHashMap<std::string_view, Name> names;
  irs::containers::FlatHashMap<std::string_view, std::string_view> written_as;
  const auto resolve = [&](std::string_view name, bool require_alias,
                           std::string& target) {
    try {
      target = Resolve(name, require_alias);
      return std::shared_ptr<const duckdb::ErrorData>{};
    } catch (const std::exception& ex) {
      return std::make_shared<const duckdb::ErrorData>(ex);
    }
  };
  for (const auto& item : items) {
    if (item.error) {
      continue;
    }
    auto [it, added] = names.try_emplace(item.index);
    auto& name = it->second;
    if (added) {
      std::string target;
      name.error = resolve(item.index, false, target);
      name.target = item.index;
      if (!name.error && target != item.index) {
        name.target =
          _targets.insert_or_assign(std::string{item.index}, std::move(target))
            .first->second;
      } else {
        _targets.erase(item.index);
        written_as.emplace(item.index, item.index);
      }
    }
    if (item.require_alias && !name.not_alias && name.target == item.index) {
      std::string target;
      name.not_alias = resolve(item.index, true, target);
    }
  }
  for (auto& [name, resolved] : names) {
    if (resolved.target != name) {
      written_as.try_emplace(resolved.target, name);
    } else if (resolved.error && !resolved.not_alias &&
               irs::pg::ToSqlError(*resolved.error).errcode ==
                 ERRCODE_UNDEFINED_TABLE) {
      // Its first write creates it.
      resolved.error = nullptr;
    }
  }
  for (auto& item : items) {
    if (item.error) {
      continue;
    }
    const auto& name = names.find(item.index)->second;
    item.error =
      item.require_alias && name.not_alias ? name.not_alias : name.error;
    item.index = written_as.find(name.target)->second;
    item.require_alias &= _targets.contains(item.index);
  }
}

void EsWriter::NameTargets(std::span<EsWriteItem> items) const {
  if (_targets.empty()) {
    return;
  }
  for (auto& item : items) {
    if (const auto it = _targets.find(item.index); it != _targets.end()) {
      item.index = it->second;
    }
  }
}

void EsWriter::Fail(std::span<EsWriteItem*> items,
                    const duckdb::ErrorData& error) {
  if (irs::pg::ToSqlError(error).errcode != ERRCODE_UNDEFINED_TABLE) {
    FailGroup(items, error);
    return;
  }
  for (auto* item : items) {
    if (!item->error) {
      _unmapped.Add(*item);
    }
  }
}

yaclib::Task<> EsWriter::ApplyInserts(const EsBulkInput& input) {
  const auto items = input.group;
  const auto run = [&](EsWriteKind kind) {
    return Run({items.front()->index, kind, EsBulkIsParallel(input.bytes)},
               input);
  };
  const bool create = items.front()->action == EsAction::Create;
  if (_insert_first) {
    const auto inserted = co_await run(EsWriteKind::Insert);
    if (!inserted->HasError()) {
      co_return {};
    }
    if (ResultErrcode(*inserted) != ERRCODE_UNIQUE_VIOLATION ||
        (create && items.size() == 1)) {
      Fail(items, inserted->GetErrorObject());
      co_return {};
    }
  }
  std::optional<duckdb::ErrorData> refused;
  auto written =
    co_await run(create ? EsWriteKind::Ignore : EsWriteKind::Replace);
  if (!create && ResultErrcode(*written) == ERRCODE_INSUFFICIENT_PRIVILEGE) {
    refused = written->GetErrorObject();
    written = co_await run(EsWriteKind::Ignore);
  }
  if (written->HasError()) {
    Fail(items, written->GetErrorObject());
    co_return {};
  }
  MarkReturned(input, *written);
  if (written->RowCount() != items.size()) {
    Fail(items, refused ? *refused : AlreadyExists());
  }
  co_return {};
}

yaclib::Task<> EsWriter::ApplyDeletes(const EsBulkInput& input) {
  const auto items = input.group;
  const auto deleted = co_await Run({.index = items.front()->index,
                                     .kind = EsWriteKind::Delete,
                                     .single = items.size() == 1},
                                    input);
  if (deleted->HasError()) {
    Fail(items, deleted->GetErrorObject());
    co_return {};
  }
  if (items.size() == 1) {
    items.front()->returned =
      deleted->Collection().GetValue(0, 0).GetValue<int64_t>() != 0;
  } else {
    MarkReturned(input, *deleted);
  }
  for (auto* item : items) {
    item->result = item->returned ? EsResult::Deleted : EsResult::NotFound;
  }
  co_return {};
}

yaclib::Task<> EsWriter::ApplyUpdates(const EsBulkInput& input) {
  const auto items = input.group;
  const auto updated = co_await Run({.index = items.front()->index,
                                     .kind = EsWriteKind::Update,
                                     .single = items.size() == 1},
                                    input);
  if (updated->HasError()) {
    Fail(items, updated->GetErrorObject());
  }
  co_return {};
}

yaclib::Task<> EsWriter::Apply(EsBulkInput input) {
  const auto action = input.group.front()->action;
  if (action == EsAction::Index || action == EsAction::Create) {
    co_await ApplyInserts(input);
    co_return {};
  }
  for (auto rest = input.group; !rest.empty();
       rest = rest.subspan(input.group.size())) {
    input.group =
      rest.first(std::min<size_t>(rest.size(), STANDARD_VECTOR_SIZE));
    if (action == EsAction::Delete) {
      co_await ApplyDeletes(input);
    } else {
      co_await ApplyUpdates(input);
    }
  }
  co_return {};
}

void EsWriter::MapFields(std::span<EsWriteItem*> items, const char* limit,
                         bool last) {
  const auto name = items.front()->index;
  for (auto* item : items) {
    item->error = nullptr;
  }
  auto target = _targets.find(name);
  if (target == _targets.end()) {
    const auto end = absl::c_stable_partition(
      items, [](const auto* item) { return !item->require_alias; });
    const auto refused = items.subspan(end - items.begin());
    if (!refused.empty()) {
      try {
        target =
          _targets.insert_or_assign(std::string{name}, Resolve(name, true))
            .first;
      } catch (const std::exception& ex) {
        FailGroup(refused, duckdb::ErrorData{ex});
        items = items.first(items.size() - refused.size());
        if (items.empty()) {
          return;
        }
      }
    }
  }
  const bool aliased = target != _targets.end();
  const std::string index{aliased ? std::string_view{target->second} : name};
  std::vector<EsUnmappedDoc> docs;
  docs.reserve(items.size());
  for (auto* item : items) {
    if (item->action == EsAction::Delete) {
      continue;
    }
    const auto resolved = _unmapped.updated.find(item);
    if (resolved == _unmapped.updated.end()) {
      docs.push_back({.item = item,
                      .source = item->source,
                      .limit = limit,
                      .update = item->action == EsAction::Update});
      continue;
    }
    const auto& [source, size] = resolved->second;
    docs.push_back({.item = item,
                    .source = {source.data(), size},
                    .limit = source.data() + source.size()});
  }
  try {
    if (!aliased && docs.empty() &&
        absl::c_none_of(_items, [&](const auto& item) {
          return item.action != EsAction::Delete && item.index == name &&
                 !item.error;
        })) {
      ThrowNoSuchIndex(index);
    }
    ChangeMapping(index, [&](const duckdb::RoleAccess& role) {
      MapEsFields(_context, role, index, docs, !aliased);
    });
  } catch (const std::exception& ex) {
    const duckdb::ErrorData error{ex};
    const auto code = irs::pg::ToSqlError(error).errcode;
    if (_own_transactions && !last && IsEsMappingRace(code) &&
        AwaitEsConflict(_context, index)) {
      AwaitEsCommits();
      for (auto* item : items) {
        _unmapped.Add(*item);
      }
      return;
    }
    switch (code) {
      case ERRCODE_UNDEFINED_TABLE:
      case ERRCODE_INVALID_NAME:
      case ERRCODE_INSUFFICIENT_PRIVILEGE:
        break;
      default:
        if (!_own_transactions) {
          throw;
        }
    }
    FailGroup(items, error);
  }
}

yaclib::Task<> EsWriter::MapAndRetry(std::vector<EsWriteItem*> items,
                                     const EsItemsById& ids,
                                     const char* limit) {
  constexpr int kAttempts = 64;
  absl::c_sort(items);
  for (int attempt = 1; attempt <= kAttempts && !items.empty(); ++attempt) {
    _unmapped.any.store(false, std::memory_order_relaxed);
    MapFields(items, limit, attempt == kAttempts);
    _unmapped.updated.clear();
    std::array<EsWriteGroup::Part, magic_enum::enum_count<EsAction>()> parts;
    for (auto* item : items) {
      if (!item->error) {
        auto& part = parts[std::to_underlying(item->action)];
        part.items.push_back(item);
        part.bytes += item->source.size();
      }
    }
    co_await ApplyParts(parts, ids, limit);
    if (!_unmapped.any.load(std::memory_order_relaxed)) {
      co_return {};
    }
    std::erase_if(items,
                  [](const auto* item) { return !EsUnmapped::Has(*item); });
  }
  co_return {};
}

yaclib::Task<> EsWriter::ApplyParts(std::span<EsWriteGroup::Part> parts,
                                    const EsItemsById& ids, const char* limit) {
  for (auto& part : parts) {
    if (!part.items.empty()) {
      co_await Apply({.body = _body,
                      .limit = limit,
                      .group = part.items,
                      .ids = &ids,
                      .unmapped = &_unmapped,
                      .sources = _sources,
                      .bytes = part.bytes});
    }
  }
  co_return {};
}

yaclib::Task<> EsWriter::ApplyBatch(EsBatch& batch, const char* limit) {
  if (batch.needs_resolving) {
    ResolveItems(batch.items);
  }
  _items = batch.items;
  EsWriteGroups groups{batch.items};
  while (auto* group = groups.Next()) {
    co_await ApplyParts(group->parts, group->ids, limit);
    if (_unmapped.any.load(std::memory_order_relaxed)) [[unlikely]] {
      std::vector<EsWriteItem*> unmapped;
      for (const auto& part : group->parts) {
        absl::c_copy_if(
          part.items, std::back_inserter(unmapped),
          [](const auto* item) { return EsUnmapped::Has(*item); });
      }
      co_await MapAndRetry(std::move(unmapped), group->ids, limit);
    }
  }
  NameTargets(batch.items);
  batch.targets = std::move(_targets);
  co_return {};
}

yaclib::Task<> EsWriter::ApplyDocument(EsWriteItem& item, const char* limit) {
  if (item.require_alias) {
    ResolveItems({&item, 1});
    if (item.error) {
      co_return {};
    }
  }
  _items = {&item, 1};
  const EsItemsById ids;
  EsWriteItem* ptr = &item;
  co_await Apply({.limit = limit,
                  .group = {&ptr, 1},
                  .ids = &ids,
                  .unmapped = &_unmapped,
                  .sources = _sources,
                  .bytes = item.source.size()});
  if (EsUnmapped::Has(item)) [[unlikely]] {
    co_await MapAndRetry({&item}, ids, limit);
  }
  NameTargets({&item, 1});
  co_return {};
}

yaclib::Task<> EsWriter::ApplyBulk(
  std::string_view index, bool require_alias,
  const std::shared_ptr<const std::string>& padded, EsBulkResult& output) {
  const auto capacity = padded->size();
  const std::string_view body{padded->data(),
                              capacity - simdjson::SIMDJSON_PADDING};
  output.index =
    index.empty() ? FirstActionIndex(body, capacity) : std::string{index};
  const auto* limit = body.data() + capacity;
  if (!require_alias && !output.index.empty() && body.ends_with('\n') &&
      !body.starts_with(R"({"delete":)") &&
      !body.starts_with(R"({"update":)")) {
    const EsBulkInput input{.body = padded,
                            .limit = limit,
                            .items = &output.created,
                            .bytes = body.size(),
                            .require_index = index.empty()};
    auto result = co_await Run(
      {output.index, EsWriteKind::Insert, EsBulkIsParallel(body.size())},
      input);
    if (!result->HasError()) {
      if (!_targets.empty()) {
        output.index = std::move(_targets.begin()->second);
      }
      co_return {};
    }
    switch (ResultErrcode(*result)) {
      case ERRCODE_UNIQUE_VIOLATION:
        _insert_first = false;
        [[fallthrough]];
      case ERRCODE_DATA_EXCEPTION:
      case ERRCODE_INVALID_PARAMETER_VALUE:
      case ERRCODE_INVALID_TEXT_REPRESENTATION:
      case ERRCODE_UNDEFINED_TABLE:
      case ERRCODE_UNDEFINED_COLUMN:
      case ERRCODE_INVALID_COLUMN_DEFINITION:
      case ERRCODE_INVALID_NAME:
      case ERRCODE_INSUFFICIENT_PRIVILEGE:
        output.created.clear();
        break;
      default:
        result->ThrowError();
    }
  }
  output.batch.Parse(_context, index, body, capacity, require_alias);
  _body = padded;
  co_await ApplyBatch(output.batch, limit);
  co_return {};
}

void ApplyEsWrites(duckdb::ClientContext& context,
                   const duckdb::RoleAccess& role, EsBatch& batch,
                   const char* limit) {
  auto& profiler = duckdb::ClientData::Get(context).profiler;
  auto nested = std::make_shared<duckdb::QueryProfiler>(context);
  profiler.swap(nested);
  const absl::Cleanup restore = [&] { profiler.swap(nested); };
  SqlWriter writer{context, role};
  ConnectionContext::Get(context)
    .Transaction()
    .SearchTxn()
    .WithNestedStatements(
      context, [&] { (void)writer.ApplyBatch(batch, limit).Get().Ok(); });
}

}  // namespace sdb::connector
