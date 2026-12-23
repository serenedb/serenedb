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

#include "iresearch/clickhouse/clickhouse_scanner.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/btree_set.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/strip.h>

#include <atomic>

#include "iresearch/clickhouse/clickhouse_filter_pushdown.hpp"
#include "iresearch/clickhouse/storage/clickhouse_catalog.hpp"
#include "iresearch/common/random_engine.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/formats/pushed_filters.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

constexpr idx_t kSplitRows = 1 << 18;

struct ClickHouseGlobalState final : GlobalTableFunctionState {
  ClickHouseGlobalState(const ClickHouseBindData& bind,
                        std::vector<column_t> ids)
    : read{bind, std::move(ids)} {}

  ClickHouseRead read;
  std::string sql;
  std::string where;
  std::vector<std::string> tasks;
  std::atomic<idx_t> next = 0;
  TableFilterSet local_filters;
  std::atomic<idx_t> rows = 0;

  idx_t MaxThreads() const final { return std::max<idx_t>(tasks.size(), 1); }
};

struct ClickHouseLocalState final : LocalTableFunctionState {
  std::unique_ptr<ClickHouseResult> result;
  PushedFilters filters;
};

struct ClickHouseLookupState final : GlobalTableFunctionState {
  ClickHouseLookupState(const ClickHouseBindData& bind,
                        std::vector<column_t> ids)
    : read{bind, std::move(ids)} {}

  ClickHouseRead read;
  std::string sql;
  std::vector<column_t> key;
};

struct ClickHouseLookupLocalState final : LocalTableFunctionState {
  std::unique_ptr<ClickHouseArrowWriter> keys;
  std::string structure;
  DataChunk sent;
  DataChunk found;
  std::vector<bool> seen;
};

bool BinaryAsBlob(ClientContext& context) {
  Value value;
  return context.TryGetCurrentSetting("ch_binary_as_blob", value) &&
         BooleanValue::Get(value);
}

std::string_view TrimStatement(std::string_view sql) {
  while (true) {
    sql = absl::StripTrailingAsciiWhitespace(sql);
    if (!sql.ends_with(';')) {
      return sql;
    }
    sql.remove_suffix(1);
  }
}

void Output(const ClickHouseColumns& columns, std::vector<LogicalType>& types,
            std::vector<Identifier>& names) {
  types = columns.types;
  irs::containers::ReserveMore(names, columns.names.size());
  for (const auto& name : columns.names) {
    names.emplace_back(name);
  }
}

std::string TableName(const ClickHouseBindData& bind) {
  return absl::StrCat(ClickHouseQuoteIdentifier(bind.database), ".",
                      ClickHouseQuoteIdentifier(bind.table));
}

std::string SelectList(const ClickHouseRead& read, std::string_view row_id) {
  const auto& columns = read.bind.columns;
  std::string_view checks = read.checks;
  std::string result;
  for (const auto id : read.ids) {
    absl::StrAppend(&result, result.empty() ? "" : ", ");
    if (id == COLUMN_IDENTIFIER_ROW_ID) {
      absl::StrAppend(&result, row_id);
    } else if (checks.empty() || columns.type_checks[id].empty()) {
      absl::StrAppend(&result, columns.selects[id]);
    } else {
      absl::StrAppend(&result, "if(toUInt8(multiIf(", checks, "'1')), ",
                      columns.selects[id], ", ", columns.selects[id], ")");
      checks = {};
    }
  }
  return result;
}

std::string ScanSql(const ClickHouseRead& read, std::string_view where) {
  const auto& bind = read.bind;
  const auto row_id = bind.rowid_column.empty()
                        ? std::string{}
                        : ClickHouseQuoteIdentifier(bind.rowid_column);
  const auto select =
    SelectList(read, row_id.empty() ? "CAST(NULL AS Nullable(Int64))"
                                    : absl::StrCat("toInt64(", row_id, ")"));
  auto from = absl::StrCat(
    bind.table.empty() ? absl::StrCat("(", bind.sql, ")") : TableName(bind),
    where.empty() ? "" : " WHERE ", where,
    bind.order_by_and_limit.order_by_clause,
    bind.order_by_and_limit.limit_clause);
  if (!read.checks.empty() && !bind.table.empty() && !bind.merge_tree) {
    absl::btree_set<std::string> columns;
    for (const auto id : read.ids) {
      columns.insert(id == COLUMN_IDENTIFIER_ROW_ID
                       ? row_id
                       : ClickHouseQuoteIdentifier(bind.columns.names[id]));
    }
    columns.erase("");
    from = absl::StrCat("(SELECT ", absl::StrJoin(columns, ", "), " FROM ",
                        from, ")");
  }
  return absl::StrCat("SELECT ", select.empty() ? "0" : select, " FROM ", from);
}

std::string SplitKey(const ClickHouseColumns& columns,
                     std::string_view primary_key) {
  auto key =
    absl::StripAsciiWhitespace(primary_key.substr(0, primary_key.find(',')));
  if (key.size() > 1 && key.front() == '`' && key.back() == '`') {
    key = key.substr(1, key.size() - 2);
  }
  const auto column = absl::c_find(columns.names, key);
  if (key.empty() || key.find('(') != std::string_view::npos ||
      column == columns.names.end()) {
    return {};
  }
  constexpr std::string_view kSplittable[] = {
    "Int8",   "Int16",  "Int32", "Int64",  "UInt8",  "UInt16",
    "UInt32", "UInt64", "Date",  "Date32", "String", "LowCardinality(String)",
  };
  const auto& type =
    columns
      .clickhouse_types[static_cast<idx_t>(column - columns.names.begin())];
  return absl::c_linear_search(kSplittable, type) ||
             type.starts_with("DateTime")
           ? std::string{key}
           : std::string{};
}

std::pair<std::string, std::vector<std::string>> SplitScan(
  ClientContext& context, const ClickHouseBindData& bind, idx_t parts) {
  const auto key = SplitKey(bind.columns, bind.primary_key);
  if (key.empty()) {
    return {};
  }
  auto quoted = ClickHouseQuoteIdentifier(key);
  std::vector<std::string> marks;
  try {
    ReadClickHouse(
      context, bind.params, "splitting a scan",
      absl::StrCat("SELECT toString(", quoted, ") FROM mergeTreeIndex(",
                   ClickHouseStringLiteral(bind.database), ", ",
                   ClickHouseStringLiteral(bind.table), ") ORDER BY ", quoted),
      [&](DataChunk& chunk) {
        const auto* values = FlatVector::GetData<string_t>(chunk.data[0]);
        irs::containers::ReserveMore(marks, chunk.size());
        for (idx_t row = 0; row < chunk.size(); ++row) {
          marks.emplace_back(values[row].AsView());
        }
      });
  } catch (const IOException&) {
    return {};
  }
  std::vector<std::string> bounds;
  for (idx_t i = 1; i < parts && !marks.empty(); ++i) {
    const auto& bound = marks[marks.size() * i / parts];
    if (bounds.empty() || bounds.back() != bound) {
      bounds.push_back(bound);
    }
  }
  return {std::move(quoted), std::move(bounds)};
}

std::vector<std::string> ScanTasks(ClientContext& context,
                                   const ClickHouseGlobalState& state) {
  const auto& bind = state.read.bind;
  const auto rows =
    bind.cardinality.IsValid() ? bind.cardinality.GetIndex() : idx_t{0};
  const auto parts =
    std::min<idx_t>(TaskScheduler::QueryThreads(context), rows / kSplitRows);
  const auto [key, bounds] =
    bind.table.empty() || parts < 2 ||
        !bind.order_by_and_limit.order_by_clause.empty() ||
        !bind.order_by_and_limit.limit_clause.empty()
      ? std::pair<std::string, std::vector<std::string>>{}
      : SplitScan(context, bind, parts);
  if (bounds.empty()) {
    return {state.sql};
  }
  std::vector<std::string> tasks;
  tasks.reserve(bounds.size() + 1);
  for (idx_t i = 0; i <= bounds.size(); ++i) {
    std::string range;
    if (i != 0) {
      absl::StrAppend(&range, key,
                      " >= ", ClickHouseStringLiteral(bounds[i - 1]));
    }
    if (i != bounds.size()) {
      absl::StrAppend(&range, i != 0 ? " AND " : "", key, " < ",
                      ClickHouseStringLiteral(bounds[i]));
    }
    tasks.push_back(
      ScanSql(state.read, state.where.empty()
                            ? range
                            : absl::StrCat("(", state.where, ") AND ", range)));
  }
  return tasks;
}

std::unique_ptr<ClickHouseGlobalState> InitState(ClientContext& context,
                                                 TableFunctionInitInput& input,
                                                 bool filter_pushdown) {
  const auto& bind = input.bind_data->Cast<ClickHouseBindData>();
  auto state = std::make_unique<ClickHouseGlobalState>(bind, input.column_ids);
  std::vector<idx_t> inexact;
  if (filter_pushdown && input.filters) {
    state->where =
      ClickHouseWhere(input.column_ids, *input.filters, bind.columns, inexact);
  }
  state->sql = ScanSql(state->read, state->where);
  if (!inexact.empty()) {
    for (auto& entry : *input.filters) {
      if (absl::c_linear_search(inexact, entry.GetIndex().GetIndex())) {
        state->local_filters.PushFilter(
          entry.GetIndex(),
          ExpressionFilter::GetExpressionFilter(entry.Filter(), "clickhouse")
            .Copy());
      }
    }
  }
  return state;
}

std::unique_ptr<GlobalTableFunctionState> InitScan(
  ClientContext& context, TableFunctionInitInput& input, bool filter_pushdown) {
  auto state = InitState(context, input, filter_pushdown);
  state->tasks = ScanTasks(context, *state);
  return state;
}

std::unique_ptr<LocalTableFunctionState> InitScanLocal(
  ExecutionContext& context, TableFunctionInitInput&,
  GlobalTableFunctionState* global) {
  auto local = std::make_unique<ClickHouseLocalState>();
  auto& state = global->Cast<ClickHouseGlobalState>();
  if (state.local_filters.HasFilters()) {
    local->filters.Initialize(context.client, &state.local_filters);
  }
  return local;
}

void Scan(ClientContext& context, TableFunctionInput& data, DataChunk& output) {
  auto& state = data.global_state->Cast<ClickHouseGlobalState>();
  auto& local = data.local_state->Cast<ClickHouseLocalState>();
  while (true) {
    if (!local.result) {
      const auto task = state.next.fetch_add(1, std::memory_order_relaxed);
      if (task >= state.tasks.size()) {
        return;
      }
      local.result = std::make_unique<ClickHouseResult>(
        context, data.bind_data->Cast<ClickHouseBindData>().params,
        ClickHouseRequest{.op = "running a scan",
                          .sql = state.tasks[task],
                          .timed = true,
                          .bulk = true,
                          .read = &state.read});
    }
    if (!local.result->Next(output)) {
      local.result.reset();
      continue;
    }
    state.rows.fetch_add(output.size(), std::memory_order_relaxed);
    if (local.filters.Empty()) {
      return;
    }
    const auto count = output.size();
    const auto approved = local.filters.Scan(output, count);
    if (approved == count) {
      return;
    }
    if (approved != 0) {
      local.filters.SliceRest(output, approved);
      output.SetChildCardinality(approved);
      return;
    }
    output.Reset();
  }
}

std::string LookupSql(const ClickHouseRead& read,
                      std::span<const column_t> key) {
  const auto& bind = read.bind;
  std::string fetched;
  for (const auto id : std::span{read.ids}.subspan(1)) {
    absl::StrAppend(&fetched, ", t.",
                    ClickHouseQuoteIdentifier(bind.columns.names[id]));
  }
  std::string key_columns;
  std::string sent;
  std::string condition;
  for (size_t k = 0; k < key.size(); ++k) {
    const auto column =
      absl::StrCat("t.", ClickHouseQuoteIdentifier(bind.columns.names[key[k]]));
    absl::StrAppend(&key_columns, k == 0 ? "" : ", ", column);
    absl::StrAppend(&sent, k == 0 ? "k" : ", k", k);
    absl::StrAppend(&condition, k == 0 ? "" : " AND ", column, " = e.k", k);
  }
  return absl::StrCat(
    "SELECT ", SelectList(read, "__sdb_ord"),
    " FROM (SELECT toInt64(e.__sdb_ord) AS __sdb_ord", fetched, " FROM ",
    TableName(bind),
    " AS t INNER JOIN (SELECT *, row_number() OVER () AS __sdb_ord FROM "
    "`lookup`) AS e ON ",
    condition, " WHERE (", key_columns, ") IN (SELECT ", sent,
    " FROM `lookup`))");
}

std::unique_ptr<GlobalTableFunctionState> InitLookup(
  ClientContext&, TableFunctionInitInput& input) {
  const auto columns = input.OutputColumns();
  std::vector<column_t> ids{COLUMN_IDENTIFIER_ROW_ID};
  irs::containers::ReserveMore(ids, columns.size());
  for (const auto& column : columns) {
    ids.push_back(column.GetPrimaryIndex());
  }
  auto state = std::make_unique<ClickHouseLookupState>(
    input.bind_data->Cast<ClickHouseBindData>(), std::move(ids));
  state->sql = LookupSql(state->read, input.lookup_key);
  state->key = input.lookup_key;
  return state;
}

std::unique_ptr<LocalTableFunctionState> InitLookupLocal(
  ExecutionContext&, TableFunctionInitInput&, GlobalTableFunctionState*) {
  return std::make_unique<ClickHouseLookupLocalState>();
}

std::string Multipart(std::string_view boundary, bool head) {
  return head ? absl::StrCat("--", boundary,
                             "\r\nContent-Disposition: form-data; "
                             "name=\"lookup\"; filename=\"lookup\"\r\n"
                             "Content-Type: application/octet-stream\r\n\r\n")
              : absl::StrCat("\r\n--", boundary, "--\r\n");
}

[[noreturn]] void ThrowRepeatedKey(const ClickHouseBindData& bind,
                                   std::span<const column_t> key) {
  const auto columns =
    absl::StrJoin(key, ", ", [&](std::string* out, column_t column) {
      absl::StrAppend(out, bind.columns.names[column]);
    });
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_CARDINALITY_VIOLATION),
                  ERR_MSG("several rows of \"", bind.table,
                          "\" have the same key (", columns, ")"),
                  ERR_HINT("Name columns that identify a single row in CREATE "
                           "INDEX ... WITH (key_columns = '...')."));
}

OperatorResultType Lookup(ExecutionContext& context, TableFunctionInput& data,
                          DataChunk& keys, DataChunk& output) {
  auto& client = context.client;
  const auto& bind = data.bind_data->Cast<ClickHouseBindData>();
  const auto& lookup = data.global_state->Cast<ClickHouseLookupState>();
  auto& state = data.local_state->Cast<ClickHouseLookupLocalState>();
  const auto count = keys.size();
  if (!state.keys) {
    std::vector<LogicalType> sent;
    std::vector<Identifier> names;
    names.reserve(keys.ColumnCount());
    sent.reserve(keys.ColumnCount());
    for (idx_t i = 0; i < keys.ColumnCount(); ++i) {
      const auto& type = keys.data[i].GetType();
      auto name = absl::StrCat("k", i);
      absl::StrAppend(&state.structure, i == 0 ? "" : ", ", name, " ",
                      LogicalTypeToClickHouseType(type, true));
      sent.push_back(ClickHouseSendType(type));
      names.emplace_back(std::move(name));
    }
    state.sent.Initialize(client, sent);
    state.keys = std::make_unique<ClickHouseArrowWriter>(
      client, sent, names, bind.params.compression);
  }
  state.sent.Reset();
  ClickHouseCast(client, keys, state.sent, count);
  state.keys->Clear();
  state.keys->Append(state.sent);
  RandomEngine random;
  const auto boundary = absl::StrCat("sdb", random.NextRandomInteger64(),
                                     random.NextRandomInteger64());
  const auto head = Multipart(boundary, true);
  const auto tail = Multipart(boundary, false);
  ClickHouseRequest request{
    .op = "running a lookup",
    .sql = lookup.sql,
    .params = absl::StrCat("&query=", StringUtil::URLEncode(lookup.sql),
                           "&lookup_format=ArrowStream&lookup_structure=",
                           StringUtil::URLEncode(state.structure)),
    .content_type = "",
    .timed = true,
    .bulk = true,
    .read = &lookup.read};
  const auto pieces = state.keys->Body();
  request.body.reserve(pieces.size() + 2);
  request.body.emplace_back(head);
  for (const auto piece : pieces) {
    request.body.push_back(piece);
  }
  request.body.emplace_back(tail);
  const auto content_type =
    absl::StrCat("multipart/form-data; boundary=", boundary);
  request.content_type = content_type;
  ClickHouseResult result{client, bind.params, request};
  if (state.found.ColumnCount() == 0) {
    state.found.Initialize(client, lookup.read.types);
  }
  state.seen.assign(count, false);
  SelectionVector selection{STANDARD_VECTOR_SIZE};
  auto total = output.size();
  while (result.Next(state.found)) {
    UnifiedVectorFormat format;
    state.found.data[0].ToUnifiedFormat(format);
    const auto* ordinals = UnifiedVectorFormat::GetData<int64_t>(format);
    idx_t kept = 0;
    for (idx_t row = 0; row < state.found.size(); ++row) {
      const auto index = format.sel->get_index(row);
      if (!format.validity.RowIsValid(index)) {
        continue;
      }
      const auto ordinal = ordinals[index];
      if (ordinal < 1 || static_cast<idx_t>(ordinal) > count) {
        continue;
      }
      if (state.seen[ordinal - 1]) [[unlikely]] {
        ThrowRepeatedKey(bind, lookup.key);
      }
      state.seen[ordinal - 1] = true;
      data.pk_survivors[total + kept] = static_cast<idx_t>(ordinal - 1);
      selection.set_index(kept++, row);
    }
    for (idx_t i = 0; i < output.ColumnCount(); ++i) {
      VectorOperations::Copy(state.found.data[i + 1], output.data[i], selection,
                             kept, 0, total);
    }
    total += kept;
    state.found.Reset();
  }
  output.SetChildCardinality(total);
  return OperatorResultType::NEED_MORE_INPUT;
}

std::unique_ptr<FunctionData> BindScan(ClientContext& context,
                                       TableFunctionBindInput& input,
                                       std::vector<LogicalType>& types,
                                       std::vector<Identifier>& names) {
  auto bind = std::make_unique<ClickHouseBindData>();
  bind->params =
    ClickHouseConnectionParams::Parse(input.inputs[0].GetValue<std::string>());
  bind->database = input.inputs[1].GetValue<std::string>();
  bind->table = input.inputs[2].GetValue<std::string>();
  DescribeClickHouse(
    context, bind->params,
    absl::StrCat("DESCRIBE TABLE ", ClickHouseQuoteIdentifier(bind->database),
                 ".", ClickHouseQuoteIdentifier(bind->table)),
    bind->columns);
  auto stats =
    ClickHouseStats(context, bind->params, bind->database, bind->table);
  bind->cardinality = stats.rows;
  bind->primary_key = std::move(stats.primary_key);
  bind->merge_tree = stats.merge_tree;
  Output(bind->columns, types, names);
  return bind;
}

std::unique_ptr<FunctionData> BindQuery(ClientContext& context,
                                        TableFunctionBindInput& input,
                                        std::vector<LogicalType>& types,
                                        std::vector<Identifier>& names) {
  auto bind = std::make_unique<ClickHouseBindData>();
  const auto target = input.inputs[0].GetValue<std::string>();
  optional_ptr<ClickHouseCatalog> catalog;
  if (auto db =
        DatabaseManager::Get(context).GetDatabase(context, Identifier{target});
      db && db->GetCatalog().GetCatalogType() == "clickhouse") {
    catalog = &db->GetCatalog().Cast<ClickHouseCatalog>();
    bind->params = catalog->params;
  } else {
    bind->params = ClickHouseConnectionParams::Parse(target);
  }
  bind->sql = TrimStatement(input.inputs[1].GetValue<std::string>());
  const auto describe = absl::StrCat("DESCRIBE (", bind->sql, ")");
  if (!catalog) {
    DescribeClickHouse(context, bind->params, describe, bind->columns);
  } else {
    const auto key =
      absl::StrCat(BinaryAsBlob(context) ? "1:" : "0:", describe);
    if (!catalog->TryGetDescribe(key, bind->columns)) {
      DescribeClickHouse(context, bind->params, describe, bind->columns);
      catalog->StoreDescribe(key, bind->columns);
    }
  }
  Output(bind->columns, types, names);
  return bind;
}

TableFunction GetLookupFunction(ClientContext&, const LogicalGet&) {
  TableFunction lookup;
  lookup.init_global = InitLookup;
  lookup.init_local = InitLookupLocal;
  lookup.in_out_function = Lookup;
  return lookup;
}

BindInfo ScanBindInfo(const optional_ptr<FunctionData> bind_data) {
  BindInfo info{ScanType::EXTERNAL};
  info.table = bind_data->Cast<ClickHouseBindData>().table_entry;
  return info;
}

void SerializeScan(Serializer&, const optional_ptr<FunctionData>,
                   const BoundTableFunction&) {
  throw NotImplementedException("ClickHouseScanSerialize");
}

std::unique_ptr<FunctionData> DeserializeScan(Deserializer&,
                                              BoundTableFunction&) {
  throw NotImplementedException("ClickHouseScanDeserialize");
}

std::unique_ptr<NodeStatistics> ScanCardinality(ClientContext&,
                                                const FunctionData* bind_data) {
  const auto& bind = bind_data->Cast<ClickHouseBindData>();
  if (!bind.cardinality.IsValid()) {
    return nullptr;
  }
  return std::make_unique<NodeStatistics>(bind.cardinality.GetIndex());
}

double ScanProgress(ClientContext&, const FunctionData* bind_data,
                    const GlobalTableFunctionState* state) {
  const auto& bind = bind_data->Cast<ClickHouseBindData>();
  if (!bind.cardinality.IsValid() || bind.cardinality.GetIndex() == 0) {
    return -1;
  }
  const auto rows =
    state->Cast<ClickHouseGlobalState>().rows.load(std::memory_order_relaxed);
  return std::min<double>(100.0 * static_cast<double>(rows) /
                            static_cast<double>(bind.cardinality.GetIndex()),
                          100);
}

InsertionOrderPreservingMap<std::string> ScanToString(
  TableFunctionToStringInput& input) {
  InsertionOrderPreservingMap<std::string> result;
  result["Function"] =
    absl::AsciiStrToUpper(input.table_function.GetName().GetIdentifierName());
  if (!input.bind_data) {
    return result;
  }
  const auto& bind = input.bind_data->Cast<ClickHouseBindData>();
  if (!bind.table.empty()) {
    result["Table"] = absl::StrCat(bind.database, ".", bind.table);
  }
  if (const auto& order = bind.order_by_and_limit.order_by_clause;
      !order.empty()) {
    result["Pushed Order"] =
      std::string{absl::StripLeadingAsciiWhitespace(order)};
  }
  if (const auto& limit = bind.order_by_and_limit.limit_clause;
      !limit.empty()) {
    result["Pushed Limit"] =
      std::string{absl::StripLeadingAsciiWhitespace(limit)};
  }
  return result;
}

void SetScanCallbacks(TableFunction& function) {
  function.init_local = InitScanLocal;
  function.required_capability = RoleCapability::Superuser;
  function.serialize = SerializeScan;
  function.deserialize = DeserializeScan;
  function.get_bind_info = ScanBindInfo;
  function.cardinality = ScanCardinality;
  function.table_scan_progress = ScanProgress;
  function.to_string = ScanToString;
  function.projection_pushdown = true;
}

struct ExecuteData final : TableFunctionData {
  ClickHouseConnectionParams params;
  std::string sql;
};

struct DoneState final : GlobalTableFunctionState {
  bool done = false;
};

std::unique_ptr<FunctionData> BindExecute(ClientContext&,
                                          TableFunctionBindInput& input,
                                          std::vector<LogicalType>& types,
                                          std::vector<Identifier>& names) {
  auto bind = std::make_unique<ExecuteData>();
  bind->params =
    ClickHouseConnectionParams::Parse(input.inputs[0].GetValue<std::string>());
  bind->sql = TrimStatement(input.inputs[1].GetValue<std::string>());
  types.push_back(LogicalType::BOOLEAN);
  names.emplace_back("Success");
  return bind;
}

std::unique_ptr<FunctionData> BindDone(ClientContext&, TableFunctionBindInput&,
                                       std::vector<LogicalType>& types,
                                       std::vector<Identifier>& names) {
  types.push_back(LogicalType::BOOLEAN);
  names.emplace_back("Success");
  return std::make_unique<TableFunctionData>();
}

std::unique_ptr<GlobalTableFunctionState> InitDone(ClientContext&,
                                                   TableFunctionInitInput&) {
  return std::make_unique<DoneState>();
}

template<typename Action>
void RunOnce(TableFunctionInput& data, DataChunk& output, Action&& action) {
  auto& state = data.global_state->Cast<DoneState>();
  if (state.done) {
    return;
  }
  action();
  state.done = true;
  output.data[0].SetValue(0, Value::BOOLEAN(true));
  output.SetCardinalityUnsafe(1);
}

void Execute(ClientContext& context, TableFunctionInput& data,
             DataChunk& output) {
  RunOnce(data, output, [&] {
    const auto& bind = data.bind_data->Cast<ExecuteData>();
    ClickHouseExecute(
      &context, bind.params,
      {.op = "executing statement", .sql = bind.sql, .timed = true});
  });
}

void ClearCache(ClientContext& context, TableFunctionInput& data,
                DataChunk& output) {
  RunOnce(data, output, [&] { ClearClickHouseCaches(context); });
}

}  // namespace

ClickHouseRead::ClickHouseRead(const ClickHouseBindData& bind,
                               std::vector<column_t> ids)
  : bind{bind}, ids{std::move(ids)} {
  types.reserve(this->ids.size());
  sources.reserve(this->ids.size());
  for (const auto id : this->ids) {
    if (id == COLUMN_IDENTIFIER_ROW_ID) {
      types.push_back(LogicalType::BIGINT);
      sources.push_back(nullptr);
      continue;
    }
    const auto& source = bind.columns.parsed[id];
    types.push_back(bind.columns.types[id]);
    sources.push_back(source ? &*source : nullptr);
    absl::StrAppend(&checks, bind.columns.type_checks[id]);
  }
}

std::unique_ptr<FunctionData> ClickHouseBindData::Copy() const {
  return std::make_unique<ClickHouseBindData>(*this);
}

bool ClickHouseBindData::Equals(const FunctionData& other_p) const {
  const auto& other = other_p.Cast<ClickHouseBindData>();
  return database == other.database && table == other.table &&
         sql == other.sql && columns.names == other.columns.names;
}

void DescribeClickHouse(ClientContext& context,
                        const ClickHouseConnectionParams& params,
                        std::string_view sql, ClickHouseColumns& columns) {
  const bool blob = BinaryAsBlob(context);
  ReadClickHouse(context, params, "describing", sql, [&](DataChunk& chunk) {
    const auto* names = FlatVector::GetData<string_t>(chunk.data[0]);
    const auto* types = FlatVector::GetData<string_t>(chunk.data[1]);
    for (idx_t row = 0; row < chunk.size(); ++row) {
      columns.Add(std::string{names[row].AsView()},
                  std::string{types[row].AsView()}, blob);
    }
  });
}

ClickHouseTableStats ClickHouseStats(ClientContext& context,
                                     const ClickHouseConnectionParams& params,
                                     std::string_view database,
                                     std::string_view table) {
  ClickHouseTableStats result;
  try {
    ReadClickHouse(
      context, params, "counting rows",
      absl::StrCat(
        "SELECT total_rows, primary_key, engine LIKE '%MergeTree' FROM "
        "system.tables WHERE database = ",
        ClickHouseStringLiteral(database),
        " AND name = ", ClickHouseStringLiteral(table)),
      [&](DataChunk& chunk) {
        if (chunk.size() == 0) {
          return;
        }
        if (!FlatVector::IsNull(chunk.data[0], 0)) {
          result.rows = FlatVector::GetData<uint64_t>(chunk.data[0])[0];
        }
        result.primary_key =
          FlatVector::GetData<string_t>(chunk.data[1])[0].AsView();
        result.merge_tree = FlatVector::GetData<uint8_t>(chunk.data[2])[0] != 0;
      });
  } catch (const std::exception&) {
    return {};
  }
  return result;
}

TableFunction ClickHouseScanFunction(bool filter_pushdown) {
  TableFunction function{
    Identifier{filter_pushdown ? "clickhouse_scan_pushdown"
                               : "clickhouse_scan"},
    {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR},
    Scan,
    BindScan,
    filter_pushdown
      ? +[](ClientContext& context,
            TableFunctionInitInput&
              input) { return InitScan(context, input, true); }
      : +[](ClientContext& context, TableFunctionInitInput& input) {
          return InitScan(context, input, false);
        }};
  SetScanCallbacks(function);
  function.filter_pushdown = filter_pushdown;
  function.get_lookup_function = GetLookupFunction;
  return function;
}

TableFunction ClickHouseQueryFunction() {
  TableFunction function{
    Identifier{"clickhouse_query"},
    FunctionSignature()
      .AddParameter("database", LogicalType::VARCHAR)
      .AddParameter("sql", LogicalType::VARCHAR),
    Scan, BindQuery, [](ClientContext& context, TableFunctionInitInput& input) {
      return InitScan(context, input, false);
    }};
  SetScanCallbacks(function);
  function.get_bind_info = nullptr;
  function.cardinality = nullptr;
  function.table_scan_progress = nullptr;
  return function;
}

TableFunction ClickHouseExecuteFunction() {
  TableFunction function{Identifier{"clickhouse_execute"},
                         {LogicalType::VARCHAR, LogicalType::VARCHAR},
                         Execute,
                         BindExecute,
                         InitDone};
  function.required_capability = RoleCapability::Superuser;
  return function;
}

TableFunction ClickHouseClearCacheFunction() {
  TableFunction function{
    Identifier{"clickhouse_clear_cache"}, {}, ClearCache, BindDone, InitDone};
  function.required_capability = RoleCapability::Superuser;
  return function;
}

void ClearClickHouseCaches(ClientContext& context) {
  for (auto& db : DatabaseManager::Get(context).GetDatabases(context)) {
    if (auto& catalog = db->GetCatalog();
        catalog.GetCatalogType() == "clickhouse") {
      catalog.Cast<ClickHouseCatalog>().ClearCache();
    }
  }
  context.BumpBindingGeneration();
}

void ThrowClickHouseTypeChanged(ClientContext& context, std::string_view column,
                                std::string_view table) {
  ClearClickHouseCaches(context);
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
                  ERR_MSG("the type of column \"", column,
                          table.empty() ? "" : "\" of \"", table, "\" changed"),
                  ERR_HINT("Repeat the query."));
}

}  // namespace duckdb
