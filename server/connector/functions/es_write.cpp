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
#include <iresearch/parser/expression/cast_expression.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/comparison_expression.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/parser/expression/operator_expression.hpp>
#include <iresearch/parser/expression/parameter_expression.hpp>
#include <iresearch/parser/expression/star_expression.hpp>
#include <iresearch/parser/parsed_data/transaction_info.hpp>
#include <iresearch/parser/query_node/select_node.hpp>
#include <iresearch/parser/statement/transaction_statement.hpp>
#include <iresearch/parser/tableref/basetableref.hpp>
#include <iresearch/parser/tableref/table_function_ref.hpp>
#include <iresearch/planner/planner.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/error_mapping.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <yaclib/coro/await.hpp>

#include "connector/functions/es_update.h"
#include "pg/connection_context.h"
#include "utils/simdjson_sink.h"

namespace sdb::connector {
namespace {

std::unique_ptr<duckdb::BaseTableRef> Target(std::string_view index) {
  auto table = std::make_unique<duckdb::BaseTableRef>();
  table->SetQualifiedName(duckdb::Identifier{}, duckdb::Identifier{"es"},
                          duckdb::Identifier{index});
  return table;
}

auto IdColumn() {
  return std::make_unique<duckdb::ColumnRefExpression>(
    duckdb::Identifier{"_id"});
}

std::unique_ptr<duckdb::ParsedExpression> MatchIds(
  std::span<EsWriteItem*> items, duckdb::SQLStatement& stmt,
  EsWriter::Args& values, bool reusable) {
  constexpr size_t kMinListSize = 32;
  if (!reusable && items.size() < kMinListSize) {
    std::vector<std::unique_ptr<duckdb::ParsedExpression>> args;
    args.reserve(items.size() + 1);
    args.emplace_back(IdColumn());
    for (const auto* item : items) {
      args.emplace_back(
        duckdb::ConstantExpression::String(std::string{item->id}));
    }
    return std::make_unique<duckdb::OperatorExpression>(
      duckdb::ExpressionType::COMPARE_IN, std::move(args));
  } else {
    std::vector<duckdb::Value> keys;
    keys.reserve(items.size());
    for (const auto* item : items) {
      keys.emplace_back(item->id);
    }
    auto parameter = std::make_unique<duckdb::ParameterExpression>();
    const duckdb::Identifier name{"1"};
    parameter->IdentifierMutable() = name;
    stmt.named_param_map.emplace(name, 1);
    values.try_emplace(
      name, duckdb::Value::LIST(duckdb::LogicalType::VARCHAR, std::move(keys)));
    std::vector<std::unique_ptr<duckdb::ParsedExpression>> args;
    if (reusable) {
      args.emplace_back(std::make_unique<duckdb::CastExpression>(
        duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR),
        std::move(parameter)));
    } else {
      args.emplace_back(std::move(parameter));
    }
    args.emplace_back(IdColumn());
    return duckdb::FunctionExpression::Builtin(
      duckdb::Identifier{"list_contains"}, std::move(args));
  }
}

auto Transaction(duckdb::TransactionType type) {
  return std::make_unique<duckdb::TransactionStatement>(
    std::make_unique<duckdb::TransactionInfo>(type));
}

auto LoadSources(std::span<EsWriteItem*> items, EsWriter::Args& values,
                 bool reusable) {
  auto stmt = std::make_unique<duckdb::SelectStatement>();
  auto node = std::make_unique<duckdb::SelectNode>();
  node->select_list.emplace_back(IdColumn());
  node->select_list.emplace_back(std::make_unique<duckdb::ColumnRefExpression>(
    duckdb::Identifier{"_source"}));
  node->from_table = Target(items.front()->index);
  node->where_clause = MatchIds(items, *stmt, values, reusable);
  stmt->node = std::move(node);
  return stmt;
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
  const irs::SqlException error{
    SQL_ERROR_DATA(ERR_CODE(ERRCODE_UNIQUE_VIOLATION),
                   ERR_MSG("document already exists")),
    std::source_location::current()};
  return {error, std::make_exception_ptr(error)};
}

void MatchReturnedIds(std::span<EsWriteItem*> items, EsWriteGroup::Ids& lookup,
                      duckdb::QueryResult& result,
                      EsUpdateBatch* batch = nullptr) {
  if (result.RowCount() == 0) {
    return;
  }
  const bool actions = result.ColumnCount() > 1;
  if (!actions && result.RowCount() == items.size()) {
    for (auto* item : items) {
      item->returned = true;
    }
    return;
  }
  const bool indexed = !lookup.empty();
  if (indexed) {
    for (auto* item : items) {
      if (item->generated) {
        lookup.emplace(item->id, item);
      }
    }
  }
  size_t next = 0;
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
    const auto* data =
      duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(ids);
    duckdb::UnifiedVectorFormat updates;
    if (actions) {
      chunk.data[1].ToUnifiedFormat(updates);
    }
    const auto returned = [&](size_t row, EsWriteItem& item) {
      item.returned = true;
      if (!actions) {
        return;
      }
      const auto at = updates.sel->get_index(row);
      if (batch) {
        batch->Add(item, updates.validity.RowIsValid(at)
                           ? updates.GetData<duckdb::string_t>()[at].AsView()
                           : std::string_view{});
      } else if (duckdb::UnifiedVectorFormat::GetData<bool>(updates)[at]) {
        item.result = EsResult::Updated;
      }
    };
    for (size_t i = 0; i < chunk.size(); ++i) {
      const auto id = data[ids.sel->get_index(i)].AsView();
      if (lookup.empty()) {
        while (next < items.size() && items[next]->id != id) {
          ++next;
        }
        if (next < items.size()) {
          returned(i, *items[next++]);
          continue;
        }
        lookup.reserve(items.size());
        for (auto* item : items) {
          lookup.emplace(item->id, item);
        }
      }
      if (const auto it = lookup.find(id); it != lookup.end()) {
        returned(i, *it->second);
      }
    }
  }
  if (!indexed) {
    lookup.clear();
  }
}

class SqlWriter final : public EsWriter {
 public:
  SqlWriter(duckdb::ClientContext& context, const duckdb::RoleAccess& role)
    : EsWriter{context, false}, _context{context}, _role{role} {}

 private:
  Query ExecuteInsert(EsInsert insert, const EsBulkInput& input) final {
    return Execute(insert.Statement(&input), {}, {});
  }

  Query ExecuteDelete(Group items) final {
    Args args;
    auto statement = DeleteStatement(items, args, false);
    return Execute(std::move(statement), std::move(args), {});
  }

  Query Execute(std::unique_ptr<duckdb::SQLStatement> statement, Args args,
                std::string_view) final {
    duckdb::PreparedStatementData data{statement->type};
    duckdb::Planner planner{_context};
    planner.binder->BindAsFunctionBody(_role);
    planner.parameter_data = args;
    try {
      planner.CreatePlan(std::move(statement));
    } catch (const std::exception& ex) {
      duckdb::ErrorData error{ex};
      switch (irs::pg::ToSqlError(error).errcode) {
        case ERRCODE_UNDEFINED_TABLE:
        case ERRCODE_UNDEFINED_COLUMN:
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
    if (!args.empty()) {
      data.Bind(_context, args);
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
    auto result = executor.GetResult();
    _context.OnStatementEnd();
    ConnectionContext::Get(_context).Transaction().ResetSearchPins(false);
    co_return result;
  }

  duckdb::ClientContext& _context;
  const duckdb::RoleAccess& _role;
};

}  // namespace

std::string EsInsert::Key() const {
  return absl::StrCat(std::to_underlying(mode), parallel, ":", index);
}

std::unique_ptr<duckdb::InsertStatement> EsInsert::Statement(
  const EsBulkInput* input) const {
  auto node = std::make_unique<duckdb::InsertQueryNode>();
  node->SetQualifiedName(duckdb::Identifier{}, duckdb::Identifier{"es"},
                         duckdb::Identifier{index});
  node->column_order = duckdb::InsertColumnOrder::INSERT_BY_POSITION;
  std::vector<std::unique_ptr<duckdb::ParsedExpression>> args;
  args.emplace_back(duckdb::ConstantExpression::String(std::string{index}));
  if (parallel) {
    args.emplace_back(duckdb::ConstantExpression::Boolean(true));
  }
  auto source = std::make_unique<duckdb::TableFunctionRef>();
  if (input) {
    source->bind_info = std::make_shared<EsGroupedSource>(*input);
  }
  source->function = duckdb::FunctionExpression::Builtin(
    duckdb::Identifier{"es_bulk_source"}, std::move(args));
  auto select = std::make_unique<duckdb::SelectNode>();
  select->select_list.emplace_back(std::make_unique<duckdb::StarExpression>());
  select->from_table = std::move(source);
  node->select_statement = std::make_unique<duckdb::SelectStatement>();
  node->select_statement->node = std::move(select);
  if (mode != EsInsertMode::Insert) {
    node->table_ref = Target(index);
    node->on_conflict_info = std::make_unique<duckdb::OnConflictInfo>();
    node->on_conflict_info->indexed_columns.emplace_back("_id");
    auto& returning = node->returning_list;
    returning.emplace_back(IdColumn());
    if (mode == EsInsertMode::Ignore) {
      node->on_conflict_info->action_type = duckdb::OnConflictAction::NOTHING;
    } else {
      node->on_conflict_info->action_type = duckdb::OnConflictAction::REPLACE;
      returning.emplace_back(std::make_unique<duckdb::ComparisonExpression>(
        duckdb::ExpressionType::COMPARE_EQUAL,
        std::make_unique<duckdb::ColumnRefExpression>(
          duckdb::Identifier{duckdb::MERGE_ACTION_COLUMN}),
        duckdb::ConstantExpression::String(std::string{
          duckdb::MergeActionName(duckdb::MergeActionType::MERGE_UPDATE)})));
    }
  }
  auto stmt = std::make_unique<duckdb::InsertStatement>();
  stmt->node = std::move(node);
  return stmt;
}

int ResultErrcode(duckdb::QueryResult& result) {
  return result.HasError()
           ? irs::pg::ToSqlError(result.GetErrorObject()).errcode
           : ERRCODE_SUCCESSFUL_COMPLETION;
}

yaclib::Task<> EsWriter::ApplyInserts(Group items, EsWriteGroup::Ids& pending,
                                      const char* limit, size_t bytes) {
  const EsBulkInput input{
    .body = _body, .limit = limit, .group = items, .bytes = bytes};
  const auto run = [&](EsInsertMode mode) {
    return ExecuteInsert({items.front()->index, mode, EsBulkIsParallel(bytes)},
                         input);
  };
  const bool create = items.front()->action == EsAction::Create;
  if (_insert_first) {
    const auto inserted = co_await run(EsInsertMode::Insert);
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
    co_await run(create ? EsInsertMode::Ignore : EsInsertMode::Replace);
  if (!create && ResultErrcode(*written) == ERRCODE_INSUFFICIENT_PRIVILEGE) {
    refused = written->GetErrorObject();
    written = co_await run(EsInsertMode::Ignore);
  }
  if (written->HasError()) {
    FailGroup(items, written->GetErrorObject());
    co_return {};
  }
  MatchReturnedIds(items, pending, *written);
  if (written->RowCount() != items.size()) {
    FailGroup(items, refused ? *refused : AlreadyExists());
  }
  co_return {};
}

std::unique_ptr<duckdb::DeleteStatement> EsWriter::DeleteStatement(
  Group items, Args& args, bool reusable) {
  auto stmt = std::make_unique<duckdb::DeleteStatement>();
  auto node = std::make_unique<duckdb::DeleteQueryNode>();
  node->table = Target(items.front()->index);
  node->condition = MatchIds(items, *stmt, args, reusable);
  node->returning_list.emplace_back(IdColumn());
  stmt->node = std::move(node);
  return stmt;
}

yaclib::Task<> EsWriter::ApplyDeletes(Group items, EsWriteGroup::Ids& pending) {
  const auto deleted = co_await ExecuteDelete(items);
  if (deleted->HasError()) {
    FailGroup(items, deleted->GetErrorObject());
    co_return {};
  }
  MatchReturnedIds(items, pending, *deleted);
  for (auto* item : items) {
    item->result = item->returned ? EsResult::Deleted : EsResult::NotFound;
  }
  co_return {};
}

yaclib::Task<> EsWriter::ApplyUpdates(Group items, EsWriteGroup::Ids& pending) {
  using enum duckdb::TransactionType;
  if (_standalone) {
    auto begin =
      co_await Execute(Transaction(BEGIN_TRANSACTION), {}, "begin");
    if (begin->HasError()) {
      FailGroup(items, begin->GetErrorObject());
      co_return {};
    }
  }
  std::unique_ptr<duckdb::QueryResult> result;
  try {
    Args values;
    auto stmt = LoadSources(items, values, _standalone);
    const auto key =
      _standalone ? absl::StrCat("read:", items.front()->index) : std::string{};
    result = co_await Execute(std::move(stmt), std::move(values), key);
    if (!result->HasError()) {
      EsUpdateBatch batch{items.size()};
      MatchReturnedIds(items, pending, *result, &batch);
      for (auto* item : items) {
        if (!item->returned) {
          batch.Add(*item, std::nullopt);
        }
      }
      const auto input = batch.Input();
      if (!input.group.empty()) {
        const EsInsert insert{items.front()->index, EsInsertMode::Replace,
                              EsBulkIsParallel(input.bytes)};
        result = co_await ExecuteInsert(insert, input);
      }
    }
  } catch (const std::exception& ex) {
    if (!_standalone) {
      throw;
    }
    result = std::make_unique<duckdb::QueryResult>(duckdb::ErrorData{ex});
  }
  if (_standalone) {
    const auto rollback = result->HasError();
    auto end = co_await Execute(Transaction(rollback ? ROLLBACK : COMMIT),
                                {}, rollback ? "rollback" : "commit");
    if (end->HasError()) {
      FailGroup(items, end->GetErrorObject());
      co_return {};
    }
  }
  if (result->HasError()) {
    FailGroup(items, result->GetErrorObject());
  }
  co_return {};
}

yaclib::Task<> EsWriter::ApplyBatch(std::span<EsWriteItem> items,
                                    const char* limit) {
  EsWriteGroups groups{items};
  while (auto* group = groups.Next()) {
    for (auto* inserts : {&group->inserts, &group->creates}) {
      if (!inserts->items.empty()) {
        co_await ApplyInserts(inserts->items, group->ids, limit,
                              inserts->bytes);
      }
    }
    for (Group remaining : {Group{group->deletes}, Group{group->updates}}) {
      while (!remaining.empty()) {
        const auto count =
          std::min<size_t>(remaining.size(), STANDARD_VECTOR_SIZE);
        const auto chunk = remaining.first(count);
        if (chunk.front()->action == EsAction::Update) {
          co_await ApplyUpdates(chunk, group->ids);
        } else {
          co_await ApplyDeletes(chunk, group->ids);
        }
        remaining = remaining.subspan(count);
      }
    }
  }
  co_return {};
}

yaclib::Task<> EsWriter::ApplyDocument(EsWriteItem& item, const char* limit) {
  EsWriteGroup::Ids pending;
  EsWriteItem* ptr = &item;
  if (item.action == EsAction::Delete) {
    co_await ApplyDeletes({&ptr, 1}, pending);
  } else if (item.action == EsAction::Update) {
    co_await ApplyUpdates({&ptr, 1}, pending);
  } else {
    co_await ApplyInserts({&ptr, 1}, pending, limit, item.source.size());
  }
  co_return {};
}

yaclib::Task<> EsWriter::ApplyBulk(
  std::string_view index, const std::shared_ptr<const std::string>& padded,
  EsBulkResult& output) {
  const auto capacity = padded->size();
  const std::string_view body{padded->data(),
                              capacity - simdjson::SIMDJSON_PADDING};
  output.index =
    index.empty() ? FirstActionIndex(body, capacity) : std::string{index};
  const auto* limit = body.data() + capacity;
  if (!output.index.empty() && body.ends_with('\n') &&
      !body.starts_with(R"({"delete":)") &&
      !body.starts_with(R"({"update":)")) {
    const EsBulkInput input{.body = padded,
                            .limit = limit,
                            .items = &output.created,
                            .bytes = body.size(),
                            .require_index = index.empty()};
    const EsInsert insert{output.index, EsInsertMode::Insert,
                          EsBulkIsParallel(body.size())};
    auto result = co_await ExecuteInsert(insert, input);
    if (!result->HasError()) {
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
  output.batch.Parse(_context, index, body, capacity);
  _body = padded;
  co_await ApplyBatch(output.batch.items, limit);
  co_return {};
}

void ApplyEsWrites(duckdb::ClientContext& context,
                   const duckdb::RoleAccess& role, std::span<EsWriteItem> items,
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
      context, [&] { (void)writer.ApplyBatch(items, limit).Get().Ok(); });
}

}  // namespace sdb::connector
