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
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/parser/expression/operator_expression.hpp>
#include <iresearch/parser/expression/parameter_expression.hpp>
#include <iresearch/parser/expression/star_expression.hpp>
#include <iresearch/parser/parsed_data/transaction_info.hpp>
#include <iresearch/parser/query_node/select_node.hpp>
#include <iresearch/parser/statement/delete_statement.hpp>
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
    if (!item->error) {
      item->error = failure;
    }
  }
}

void MatchReturnedIds(std::span<EsWriteItem*> items, EsWriteGroup::Ids& lookup,
                      duckdb::QueryResult& result,
                      EsUpdateBatch* updates = nullptr) {
  if (result.RowCount() == 0) {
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
    duckdb::UnifiedVectorFormat sources;
    const duckdb::string_t* values = nullptr;
    if (updates) {
      chunk.data[1].ToUnifiedFormat(sources);
      values = sources.GetData<duckdb::string_t>();
    }
    const auto match = [&](EsWriteItem& item, size_t i) {
      item.returned = true;
      if (updates) {
        const auto row = sources.sel->get_index(i);
        updates->Add(item, sources.validity.RowIsValid(row)
                             ? values[row].AsView()
                             : std::string_view{});
      }
    };
    for (size_t i = 0; i < chunk.size(); ++i) {
      const auto id = data[ids.sel->get_index(i)].AsView();
      if (lookup.empty()) {
        while (next < items.size() && items[next]->id != id) {
          ++next;
        }
        if (next < items.size()) {
          match(*items[next++], i);
          continue;
        }
        lookup.reserve(items.size());
        for (auto* item : items) {
          lookup.emplace(item->id, item);
        }
      }
      if (const auto it = lookup.find(id); it != lookup.end()) {
        match(*it->second, i);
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
    return Execute(insert.Statement(&input), nullptr);
  }

  Query Execute(std::unique_ptr<duckdb::SQLStatement> statement, Args* args,
                std::string_view = {}) final {
    duckdb::PreparedStatementData data{statement->type};
    duckdb::Planner planner{_context};
    planner.binder->BindAsFunctionBody(_role);
    if (args) {
      planner.parameter_data = *args;
    }
    try {
      planner.CreatePlan(std::move(statement));
    } catch (const std::exception& ex) {
      duckdb::ErrorData error{ex};
      switch (irs::pg::ToSqlError(error).errcode) {
        case ERRCODE_UNDEFINED_TABLE:
        case ERRCODE_INVALID_NAME:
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
    if (args) {
      data.Bind(_context, *args);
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
    if (mode == EsInsertMode::Ignore) {
      node->on_conflict_info->action_type = duckdb::OnConflictAction::NOTHING;
      node->returning_list.emplace_back(IdColumn());
    } else {
      node->on_conflict_info->action_type = duckdb::OnConflictAction::REPLACE;
    }
  }
  auto stmt = std::make_unique<duckdb::InsertStatement>();
  stmt->node = std::move(node);
  return stmt;
}

yaclib::Task<> EsWriter::ApplyInserts(Group items, EsWriteGroup::Ids& pending,
                                      const char* limit, size_t bytes) {
  const auto index = items.front()->index;
  const auto run = [&](EsInsertMode mode, const EsBulkInput& input) {
    return ExecuteInsert({index, mode, EsBulkIsParallel(input.bytes)}, input);
  };
  std::unique_ptr<duckdb::QueryResult> attempt;
  if (_standalone) {
    attempt = co_await run(EsInsertMode::Insert,
                           {.limit = limit, .group = items, .bytes = bytes});
    if (!attempt->HasError()) {
      co_return {};
    }
    const auto& error = attempt->GetErrorObject();
    if (irs::pg::ToSqlError(error).errcode != ERRCODE_UNIQUE_VIOLATION) {
      FailGroup(items, error);
      co_return {};
    }
  }
  if (!attempt || items.size() > 1) {
    auto inserted = co_await run(
      EsInsertMode::Ignore, {.limit = limit, .group = items, .bytes = bytes});
    if (inserted->HasError()) {
      FailGroup(items, inserted->GetErrorObject());
      co_return {};
    }
    if (inserted->RowCount() == items.size()) {
      co_return {};
    }
    MatchReturnedIds(items, pending, *inserted);
    size_t conflicts = 0;
    bytes = 0;
    for (auto* item : items) {
      if (!item->error && !item->returned) {
        items[conflicts++] = item;
        bytes += item->wire_bytes;
      }
    }
    items = items.first(conflicts);
    if (items.empty()) {
      co_return {};
    }
  }
  if (items.front()->action == EsAction::Create) {
    if (attempt) {
      FailGroup(items, attempt->GetErrorObject());
    } else {
      FailGroup(items, duckdb::ErrorData{irs::SqlException{
                         SQL_ERROR_DATA(ERR_CODE(ERRCODE_UNIQUE_VIOLATION),
                                        ERR_MSG("document already exists")),
                         std::source_location::current()}});
    }
    co_return {};
  }
  auto replaced = co_await run(
    EsInsertMode::Replace, {.limit = limit, .group = items, .bytes = bytes});
  if (replaced->HasError()) {
    FailGroup(items, replaced->GetErrorObject());
    co_return {};
  }
  for (auto* item : items) {
    item->result = EsResult::Updated;
  }
  co_return {};
}

yaclib::Task<> EsWriter::ApplyDeletes(Group items, EsWriteGroup::Ids& pending) {
  auto stmt = std::make_unique<duckdb::DeleteStatement>();
  auto node = std::make_unique<duckdb::DeleteQueryNode>();
  node->table = Target(items.front()->index);
  Args values;
  node->condition = MatchIds(items, *stmt, values, _standalone);
  node->returning_list.emplace_back(IdColumn());
  stmt->node = std::move(node);
  const auto key =
    _standalone ? absl::StrCat("delete:", items.front()->index) : std::string{};
  auto result =
    co_await Execute(std::move(stmt), values.empty() ? nullptr : &values, key);
  if (result->HasError()) {
    FailGroup(items, result->GetErrorObject());
    co_return {};
  }
  if (result->RowCount() == 0) {
    for (auto* item : items) {
      item->result = EsResult::NotFound;
    }
    co_return {};
  }
  if (result->RowCount() == items.size()) {
    for (auto* item : items) {
      item->result = EsResult::Deleted;
    }
    co_return {};
  }
  MatchReturnedIds(items, pending, *result);
  for (auto* item : items) {
    item->result = item->returned ? EsResult::Deleted : EsResult::NotFound;
  }
  co_return {};
}

yaclib::Task<> EsWriter::ApplyUpdates(Group items, EsWriteGroup::Ids& pending) {
  using enum duckdb::TransactionType;
  if (_standalone) {
    auto begin =
      co_await Execute(Transaction(BEGIN_TRANSACTION), nullptr, "begin");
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
    result = co_await Execute(std::move(stmt),
                              values.empty() ? nullptr : &values, key);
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
                                nullptr, rollback ? "rollback" : "commit");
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
    switch (irs::pg::ToSqlError(result->GetErrorObject()).errcode) {
      case ERRCODE_UNIQUE_VIOLATION:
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
      [&] { (void)writer.ApplyBatch(items, limit).Get().Ok(); });
}

}  // namespace sdb::connector
