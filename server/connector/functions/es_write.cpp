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
  node->select_list.emplace_back(Column("_source"));
  node->from_table = Target(write.index);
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

void EsWriter::ResolveItems(std::span<EsWriteItem> items) {
  using Failures =
    irs::containers::FlatHashMap<std::string_view,
                                 std::shared_ptr<const duckdb::ErrorData>>;
  std::array<Failures, 2> failures;
  for (auto& item : items) {
    if (item.error) {
      continue;
    }
    if (const auto it = _targets.find(item.index);
        it != _targets.end() &&
        (!item.require_alias || it->second != it->first)) {
      item.index = it->second;
      continue;
    }
    auto& failure = failures[item.require_alias][item.index];
    if (!failure) {
      try {
        const auto [it, _] = _targets.insert_or_assign(
          std::string{item.index}, Resolve(item.index, item.require_alias));
        item.index = it->second;
        continue;
      } catch (const std::exception& ex) {
        failure = std::make_shared<const duckdb::ErrorData>(ex);
      }
    }
    item.error = failure;
  }
}

void EsWriter::NameTarget(EsWriteItem& item) const {
  if (const auto it = _targets.find(item.index); it != _targets.end()) {
    item.index = it->second;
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
      FailGroup(items, inserted->GetErrorObject());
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
    FailGroup(items, written->GetErrorObject());
    co_return {};
  }
  MarkReturned(input, *written);
  if (written->RowCount() != items.size()) {
    FailGroup(items, refused ? *refused : AlreadyExists());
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
    FailGroup(items, deleted->GetErrorObject());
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
    FailGroup(items, updated->GetErrorObject());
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

yaclib::Task<> EsWriter::ApplyBatch(EsBatch& batch, const char* limit) {
  if (batch.needs_resolving) {
    ResolveItems(batch.items);
  }
  EsWriteGroups groups{batch.items};
  while (auto* group = groups.Next()) {
    for (auto& part : group->parts) {
      if (!part.items.empty()) {
        co_await Apply({.body = _body,
                        .limit = limit,
                        .group = part.items,
                        .ids = &group->ids,
                        .bytes = part.bytes});
      }
    }
  }
  if (!_targets.empty() && !batch.needs_resolving) {
    for (auto& item : batch.items) {
      NameTarget(item);
    }
  }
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
  const EsItemsById ids;
  EsWriteItem* ptr = &item;
  co_await Apply({.limit = limit,
                  .group = {&ptr, 1},
                  .ids = &ids,
                  .bytes = item.source.size()});
  if (!_targets.empty()) {
    NameTarget(item);
  }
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
