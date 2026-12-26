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

#include "connector/functions/es_write.hpp"

#include <absl/strings/str_cat.h>
#include <simdjson.h>

#include <iresearch/common/enums/merge_action_type.hpp>
#include <iresearch/common/vector/unified_vector_format.hpp>
#include <iresearch/common/vector_operations/vector_operations.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/comparison_expression.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/parser/expression/operator_expression.hpp>
#include <iresearch/parser/expression/parameter_expression.hpp>
#include <iresearch/parser/expression/star_expression.hpp>
#include <iresearch/parser/query_node/select_node.hpp>
#include <iresearch/parser/tableref/basetableref.hpp>
#include <iresearch/parser/tableref/table_function_ref.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/binder/statement/ddl.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/error_mapping.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <yaclib/coro/await.hpp>

#include "catalog/kind.hpp"
#include "catalog/transaction.hpp"
#include "connector/functions/es_common.hpp"
#include "search/writes.hpp"
#include "utils/simdjson_sink.hpp"

namespace sdb::connector {
namespace {

std::unique_ptr<duckdb::BaseTableRef> Target(std::string_view index) {
  return std::make_unique<duckdb::BaseTableRef>(InEsSchema(index));
}

auto IdColumn() {
  return std::make_unique<duckdb::ColumnRefExpression>(
    duckdb::Identifier{kEsIdColumn});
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
                      duckdb::QueryResult& result) {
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
      if (actions && duckdb::UnifiedVectorFormat::GetData<bool>(
                       updates)[updates.sel->get_index(row)]) {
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

bool IsStaleMapping(const duckdb::ErrorData& error) {
  switch (irs::pg::ToSqlError(error).errcode) {
    case ERRCODE_UNDEFINED_TABLE:
    case ERRCODE_UNDEFINED_SCHEMA:
    case ERRCODE_UNDEFINED_COLUMN:
    case ERRCODE_T_R_SERIALIZATION_FAILURE:
      return true;
    default:
      return false;
  }
}

class SqlWriter final : public EsWriter {
 public:
  SqlWriter(duckdb::ClientContext& context, const catalog::RunScope* scope)
    : EsWriter{context, false}, _context{context}, _scope{scope} {}

 private:
  Query ExecuteInsert(EsInsert insert, const EsBulkInput& input) final {
    return Execute(insert.Statement(&input), {});
  }

  Query ExecuteDelete(Group items) final {
    Args args;
    auto statement = DeleteStatement(items, args);
    return Execute(std::move(statement), std::move(args));
  }

  bool MapFields(const EsBulkInput&) final { return false; }

  Query Execute(std::unique_ptr<duckdb::SQLStatement> statement, Args args) {
    const auto binder = duckdb::BinderToRun(_context, _scope);
    duckdb::BoundParameterMap parameters{args};
    binder->SetParameters(parameters);
    duckdb::BoundStatement bound;
    try {
      bound = binder->Bind(*statement);
      binder->CheckPrivileges();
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
    binder->GetStatementProperties().parallel_unsafe = true;
    auto result = _context.RunBound(*binder, std::move(bound));
    _context.Transaction().EndStatement(_context);
    co_return result;
  }

  duckdb::ClientContext& _context;
  const catalog::RunScope* _scope;
};

}  // namespace

std::string EsInsert::Key() const {
  return absl::StrCat(std::to_underlying(mode), parallel, ":", index);
}

std::unique_ptr<duckdb::InsertStatement> EsInsert::Statement(
  const EsBulkInput* input) const {
  auto node = std::make_unique<duckdb::InsertQueryNode>();
  node->qualified_name = InEsSchema(index);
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
    duckdb::Identifier{"es_bulk_source"}, std::move(args),
    catalog::Kind::TableFunction);
  auto select = std::make_unique<duckdb::SelectNode>();
  select->select_list.emplace_back(std::make_unique<duckdb::StarExpression>());
  select->from_table = std::move(source);
  node->select_statement = std::make_unique<duckdb::SelectStatement>();
  node->select_statement->node = std::move(select);
  if (mode != EsInsertMode::Insert) {
    node->on_conflict_info = std::make_unique<duckdb::OnConflictInfo>();
    node->on_conflict_info->target.emplace_back(IdColumn());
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

yaclib::Task<std::optional<duckdb::ErrorData>> EsWriter::TryInserts(
  const EsBulkInput& input, EsWriteGroup::Ids& pending) {
  const auto items = input.group;
  const auto run = [&](EsInsertMode mode) {
    return ExecuteInsert(
      {items.front()->index, mode, EsBulkIsParallel(input.bytes)}, input);
  };
  const bool create = items.front()->action == EsAction::Create;
  if (_insert_first) {
    const auto inserted = co_await run(EsInsertMode::Insert);
    if (!inserted->HasError()) {
      co_return std::nullopt;
    }
    if (ResultErrcode(*inserted) != ERRCODE_UNIQUE_VIOLATION ||
        (create && items.size() == 1)) {
      co_return inserted->GetErrorObject();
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
    co_return written->GetErrorObject();
  }
  MatchReturnedIds(items, pending, *written);
  if (written->RowCount() != items.size()) {
    co_return refused ? *refused : AlreadyExists();
  }
  co_return std::nullopt;
}

yaclib::Task<> EsWriter::ApplyInserts(Group items, EsWriteGroup::Ids& pending,
                                      const char* limit, size_t bytes) {
  const EsBulkInput input{
    .body = _body, .limit = limit, .group = items, .bytes = bytes};
  constexpr int kMappingChanges = 4;
  for (int change = 0;; ++change) {
    const auto error = co_await TryInserts(input, pending);
    if (!error) {
      co_return {};
    }
    try {
      if (change == kMappingChanges || !IsStaleMapping(*error) ||
          !MapFields(input)) {
        FailGroup(items, *error);
        co_return {};
      }
    } catch (const std::exception& ex) {
      FailGroup(items, duckdb::ErrorData{ex});
      co_return {};
    }
  }
}

std::unique_ptr<duckdb::DeleteStatement> EsWriter::DeleteStatement(Group items,
                                                                   Args& args) {
  auto stmt = std::make_unique<duckdb::DeleteStatement>();
  auto node = std::make_unique<duckdb::DeleteQueryNode>();
  node->table = Target(items.front()->index);
  constexpr size_t kMinListSize = 32;
  std::vector<std::unique_ptr<duckdb::ParsedExpression>> operands;
  if (items.size() < kMinListSize) {
    operands.reserve(items.size() + 1);
    operands.emplace_back(IdColumn());
    for (const auto* item : items) {
      operands.emplace_back(
        duckdb::ConstantExpression::String(std::string{item->id}));
    }
    node->condition = std::make_unique<duckdb::OperatorExpression>(
      duckdb::ExpressionType::COMPARE_IN, std::move(operands));
  } else {
    std::vector<duckdb::Value> keys;
    keys.reserve(items.size());
    for (const auto* item : items) {
      keys.emplace_back(item->id);
    }
    auto parameter = std::make_unique<duckdb::ParameterExpression>();
    const duckdb::Identifier name{"1"};
    parameter->IdentifierMutable() = name;
    stmt->named_param_map.emplace(name, 1);
    args.try_emplace(
      name, duckdb::Value::LIST(duckdb::LogicalType::VARCHAR, std::move(keys)));
    operands.emplace_back(std::move(parameter));
    operands.emplace_back(IdColumn());
    node->condition = duckdb::FunctionExpression::Builtin(
      duckdb::Identifier{"list_contains"}, std::move(operands));
  }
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
    Group remaining{group->deletes};
    while (!remaining.empty()) {
      const auto count =
        std::min<size_t>(remaining.size(), STANDARD_VECTOR_SIZE);
      co_await ApplyDeletes(remaining.first(count), group->ids);
      remaining = remaining.subspan(count);
    }
  }
  co_return {};
}

yaclib::Task<> EsWriter::ApplyDocument(EsWriteItem& item, const char* limit) {
  EsWriteGroup::Ids pending;
  EsWriteItem* ptr = &item;
  if (item.action == EsAction::Delete) {
    co_await ApplyDeletes({&ptr, 1}, pending);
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
      !body.starts_with(R"({"delete":)")) {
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
      case ERRCODE_INVALID_COLUMN_DEFINITION:
      case ERRCODE_UNDEFINED_COLUMN:
      case ERRCODE_UNDEFINED_SCHEMA:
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
                   const catalog::RunScope* scope, std::span<EsWriteItem> items,
                   const char* limit) {
  SqlWriter writer{context, scope};
  context.Transaction().Writes().WithNestedStatements(
    context, [&] { (void)writer.ApplyBatch(items, limit).Get().Ok(); });
}

}  // namespace sdb::connector
