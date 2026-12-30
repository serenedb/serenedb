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

#include "server/remote/scan.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <simdutf.h>

#include <algorithm>
#include <atomic>
#include <ranges>
#include <utility>

#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/lookup.hpp"
#include "server/catalog/role_capability.hpp"
#include "server/catalog/session.hpp"
#include "server/catalog/transaction.hpp"
#include "server/execution/partition_info.hpp"
#include "server/optimizer/column_lifetime_analyzer.hpp"
#include "server/parser/peg/compiled_grammar.hpp"
#include "server/parser/peg/tokenizer/highlight.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/node_statistics.hpp"
#include "server/planner/operator/get.hpp"
#include "server/remote/plan.hpp"
#include "server/remote/sql/session.hpp"
#include "server/session/connection_context.hpp"

namespace sdb::catalog {
namespace {

struct RemoteFunctionInfo final : duckdb::TableFunctionInfo {
  RemoteFunctionInfo(const SourceKind& kind, bool plain) noexcept
    : kind{kind}, plain{plain} {}

  const SourceKind& kind;
  const bool plain;
};

struct ScanState final : duckdb::GlobalTableFunctionState {
  explicit ScanState(Source& source) noexcept : source{source} {}

  duckdb::idx_t MaxThreads() const final { return readers.size(); }

  Source& source;
  std::vector<std::unique_ptr<RemoteRows>> readers;
  std::atomic<size_t> next{0};
  std::atomic<uint64_t> rows{0};
};

struct ReaderState final : duckdb::LocalTableFunctionState {
  std::unique_ptr<RemoteRows> rows;
  uint64_t batch = 0;
};

struct FetchState final : duckdb::GlobalTableFunctionState {
  duckdb::idx_t MaxThreads() const final { return threads; }

  const RemoteScanData* data = nullptr;
  std::vector<uint32_t> columns;
  std::vector<duckdb::LogicalType> types;
  duckdb::idx_t threads = 1;
};

struct FetchedState final : duckdb::LocalTableFunctionState {
  duckdb::DataChunk found;
  duckdb::DataChunk more;
};

const RemoteScanData& DataOf(const duckdb::FunctionData& data) {
  return irs::utils::downCast<RemoteScanData>(data);
}

const Object& ServerOf(duckdb::ClientContext& context,
                       const RemoteScanData& data) {
  return data.unnamed ? *data.unnamed
                      : ConnectionContext::Get(context).View().Get(data.server);
}

RemoteSession& SessionOf(duckdb::ClientContext& context,
                         const RemoteScanData& data) {
  return ConnectionContext::Get(context).Transaction().Remote(
    context, ServerOf(context, data));
}

RemoteSession& BeginUnnamed(duckdb::ClientContext& context,
                            const ObjectPtr& server) {
  auto& session =
    ConnectionContext::Get(context).Transaction().Remote(context, *server);
  session.State().unnamed = server;
  return session;
}

std::unique_ptr<duckdb::GlobalTableFunctionState> InitScan(
  duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input) {
  const auto& data = DataOf(*input.bind_data);
  auto& session = data.unnamed ? BeginUnnamed(context, data.unnamed)
                               : SessionOf(context, data);
  auto call = CallOf(context, *session.State().server);
  auto state = std::make_unique<ScanState>(*session.State().source);
  std::vector<duckdb::column_t> columns;
  if (data.query && data.query->plain) {
    RequireWritable(session);
    columns.resize(std::max<size_t>(data.object->columns.size(), 1));
    absl::c_iota(columns, duckdb::column_t{0});
  } else {
    columns.reserve(input.projection_ids.size());
    for (const auto position : input.projection_ids) {
      columns.push_back(input.column_ids[position]);
    }
  }
  absl::Cleanup failed = [&] {
    ForgetRemote(context, state->source, *data.object);
  };
  state->readers = session.Read(
    call, *data.object,
    {
      .columns = columns.empty() ? input.column_ids : columns,
      .filter_columns = input.column_ids,
      .filters = data.filters ? input.filters.get() : nullptr,
      .order = data.order,
      .limit = data.limit,
      .offset = data.offset,
      .query = data.query ? &*data.query : nullptr,
      .readers =
        static_cast<uint32_t>(duckdb::TaskScheduler::QueryThreads(context)),
    });
  std::move(failed).Cancel();
  return state;
}

std::unique_ptr<duckdb::LocalTableFunctionState> InitReader(
  duckdb::ExecutionContext&, duckdb::TableFunctionInitInput&,
  duckdb::GlobalTableFunctionState* global) {
  auto& state = irs::utils::downCast<ScanState>(*global);
  auto reader = std::make_unique<ReaderState>();
  const auto next = state.next.fetch_add(1, std::memory_order_relaxed);
  if (next < state.readers.size()) {
    reader->rows = std::move(state.readers[next]);
  }
  return reader;
}

void Scan(duckdb::ClientContext& context, duckdb::TableFunctionInput& input,
          duckdb::DataChunk& output) {
  auto& reader = irs::utils::downCast<ReaderState>(*input.local_state);
  if (!reader.rows) {
    return;
  }
  auto& state = irs::utils::downCast<ScanState>(*input.global_state);
  const auto& data = DataOf(*input.bind_data);
  const absl::Cleanup changed = [&] {
    if (data.query && data.query->plain) {
      RemoteChanged(SessionOf(context, data), {});
    }
  };
  absl::Cleanup failed = [&] {
    ForgetRemote(context, state.source, *data.object);
  };
  const bool more = reader.rows->Next(output);
  std::move(failed).Cancel();
  if (!more) {
    reader.rows.reset();
    return;
  }
  reader.batch = reader.rows->Batch();
  state.rows.fetch_add(output.size(), std::memory_order_relaxed);
}

duckdb::OperatorPartitionData BatchOf(
  duckdb::ClientContext&, duckdb::TableFunctionGetPartitionInput& input) {
  return duckdb::OperatorPartitionData{
    irs::utils::downCast<ReaderState>(*input.local_state).batch};
}

std::unique_ptr<duckdb::NodeStatistics> RowsOf(
  duckdb::ClientContext&, const duckdb::FunctionData* bind_data) {
  const auto& data = DataOf(*bind_data);
  if (!data.object->rows) {
    return nullptr;
  }
  return std::make_unique<duckdb::NodeStatistics>(
    data.limit ? std::min(*data.object->rows, *data.limit)
               : *data.object->rows);
}

double ProgressOf(duckdb::ClientContext&, const duckdb::FunctionData* bind_data,
                  const duckdb::GlobalTableFunctionState* global) {
  const auto& rows = DataOf(*bind_data).object->rows;
  if (!rows || *rows == 0) {
    return -1;
  }
  const auto read = irs::utils::downCast<ScanState>(*global).rows.load(
    std::memory_order_relaxed);
  return std::min(
    100.0 * static_cast<double>(read) / static_cast<double>(*rows), 100.0);
}

bool Renders(const RemoteScanData& data, duckdb::column_t column,
             const duckdb::Expression& filter) {
  std::string text;
  return data.filters &&
         remote::AppendColumnFilter(*data.kind->dialect, text, *data.object,
                                    column, filter);
}

duckdb::TableFilterPushdown Pushes(duckdb::FunctionData& bind_data,
                                   duckdb::idx_t column,
                                   duckdb::TableFilter& filter) {
  return duckdb::ExpressionFilter::IsOptionalFilter(filter) ||
             Renders(
               DataOf(bind_data), column,
               *duckdb::ExpressionFilter::GetExpressionFilter(filter, "remote")
                  .expr)
           ? duckdb::TableFilterPushdown::BeforeLimit
           : duckdb::TableFilterPushdown::Reject;
}

bool PushesExpression(duckdb::ClientContext&, const duckdb::LogicalGet& get,
                      duckdb::Expression& filter) {
  std::vector<duckdb::ColumnBinding> bindings;
  duckdb::ColumnLifetimeAnalyzer::ExtractColumnBindings(filter, bindings);
  return Renders(DataOf(*get.bind_data),
                 get.GetColumnIndex(bindings.front()).GetPrimaryIndex(),
                 filter);
}

duckdb::virtual_column_map_t VirtualColumns(
  duckdb::ClientContext&, duckdb::optional_ptr<duckdb::FunctionData> data) {
  auto columns = DataOf(*data).object->virtual_columns;
  columns.try_emplace(duckdb::COLUMN_IDENTIFIER_EMPTY, duckdb::Identifier{},
                      duckdb::LogicalType::BOOLEAN);
  return columns;
}

std::vector<duckdb::column_t> RowIdColumns(
  duckdb::ClientContext&, duckdb::optional_ptr<duckdb::FunctionData> data) {
  return DataOf(*data).object->row_id_columns;
}

duckdb::InsertionOrderPreservingMap<std::string> Describe(
  duckdb::TableFunctionToStringInput& input) {
  duckdb::InsertionOrderPreservingMap<std::string> result;
  if (!input.bind_data) {
    return result;
  }
  const auto& data = DataOf(*input.bind_data);
  if (!data.object->path.empty()) {
    result["Table"] = absl::StrJoin(data.object->path, ".");
  }
  if (!data.order.empty()) {
    result["Pushed Order"] =
      remote::OrderText(*data.kind->dialect, *data.object, data.order);
  }
  if (auto limit = remote::LimitText(data.limit, data.offset); !limit.empty()) {
    result["Pushed Limit"] = std::move(limit);
  }
  return result;
}

bool SupportsFetch(duckdb::ClientContext& context,
                   const duckdb::LogicalGet& get,
                   duckdb::TableFunctionLookupInfo& info) {
  const auto& data = DataOf(*get.bind_data);
  info.row_storage = true;
  info.applies_limit = data.limit || data.offset != 0;
  if (data.object->path.empty() || info.applies_limit) {
    return false;
  }
  auto call = CallOf(context, ServerOf(context, data));
  const auto cost = SessionOf(context, data).Fetches(call, *data.object);
  if (cost == FetchCost::None) {
    return false;
  }
  for (const auto column : data.object->row_id_columns) {
    info.row_id_names.emplace_back(
      data.object->virtual_columns.at(column).name);
  }
  info.remote = cost == FetchCost::Far;
  return true;
}

std::unique_ptr<duckdb::GlobalTableFunctionState> InitFetch(
  duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input) {
  auto state = std::make_unique<FetchState>();
  state->data = &DataOf(*input.bind_data);
  const bool all = input.projection_ids.empty();
  const auto count =
    all ? input.column_ids.size() : input.projection_ids.size();
  state->columns.reserve(count);
  state->types.reserve(count + 1);
  state->types.push_back(duckdb::LogicalType::BIGINT);
  for (duckdb::idx_t i = 0; i != count; ++i) {
    const auto column = input.column_ids[all ? i : input.projection_ids[i]];
    state->columns.push_back(static_cast<uint32_t>(column));
    state->types.push_back(state->data->object->columns[column].type);
  }
  state->threads = duckdb::TaskScheduler::QueryThreads(context);
  return state;
}

std::unique_ptr<duckdb::LocalTableFunctionState> InitFetched(
  duckdb::ExecutionContext& context, duckdb::TableFunctionInitInput&,
  duckdb::GlobalTableFunctionState* global) {
  auto state = std::make_unique<FetchedState>();
  const auto& types = irs::utils::downCast<FetchState>(*global).types;
  state->found.Initialize(context.client, types);
  state->more.Initialize(context.client, types);
  return state;
}

duckdb::OperatorResultType Fetch(duckdb::ExecutionContext& context,
                                 duckdb::TableFunctionInput& input,
                                 duckdb::DataChunk& row_ids,
                                 duckdb::DataChunk& output) {
  const auto& state = irs::utils::downCast<FetchState>(*input.global_state);
  auto& fetched = irs::utils::downCast<FetchedState>(*input.local_state);
  auto& client = context.client;
  auto call = CallOf(client, ServerOf(client, *state.data));
  auto& session = SessionOf(client, *state.data);
  const auto& object = *state.data->object;
  absl::Cleanup failed = [&] {
    ForgetRemote(client, *session.State().source, object);
  };
  const auto rows = session.Fetch(call, object, {}, row_ids, state.columns);
  auto total = output.size();
  const auto note = [&](const duckdb::DataChunk& found) {
    const auto* positions =
      duckdb::FlatVector::GetData<int64_t>(found.data.front());
    for (duckdb::idx_t i = 0; i != found.size(); ++i) {
      input.pk_survivors[total + i] = static_cast<duckdb::idx_t>(positions[i]);
    }
  };
  const auto append = [&](const duckdb::DataChunk& found) {
    note(found);
    for (duckdb::idx_t i = 0; i != output.ColumnCount(); ++i) {
      duckdb::VectorOperations::Copy(found.data[i + 1], output.data[i],
                                     found.size(), 0, total);
    }
    total += found.size();
  };
  fetched.found.Reset();
  if (!rows->Next(fetched.found)) {
    std::move(failed).Cancel();
    return duckdb::OperatorResultType::NEED_MORE_INPUT;
  }
  fetched.more.Reset();
  bool more = rows->Next(fetched.more);
  if (total == 0 && !more) {
    note(fetched.found);
    for (duckdb::idx_t i = 0; i != output.ColumnCount(); ++i) {
      output.data[i].Reference(fetched.found.data[i + 1]);
    }
    total = fetched.found.size();
  } else {
    append(fetched.found);
    while (more) {
      append(fetched.more);
      fetched.more.Reset();
      more = rows->Next(fetched.more);
    }
  }
  std::move(failed).Cancel();
  output.SetChildCardinality(total);
  return duckdb::OperatorResultType::NEED_MORE_INPUT;
}

duckdb::TableFunction FetchFunction(duckdb::ClientContext&,
                                    const duckdb::LogicalGet&) {
  duckdb::TableFunction function;
  function.init_global = InitFetch;
  function.init_local = InitFetched;
  function.in_out_function = Fetch;
  return function;
}

bool Flag(const duckdb::TableFunctionBindInput& input, std::string_view name,
          bool otherwise) {
  const auto it = input.named_parameters.find(name);
  return it == input.named_parameters.end() || it->second.IsNull()
           ? otherwise
           : duckdb::BooleanValue::Get(it->second);
}

std::string_view StatementOf(std::string_view text,
                             const remote::SqlDialect& dialect) {
  text = text.substr(0, text.find_last_not_of(" \t\n\v\f\r;") + 1);
  if (dialect.escape != remote::Escape::Double ||
      (!text.contains(';') &&
       simdutf::validate_ascii(text.data(), text.size()))) {
    return text;
  }
  std::vector<duckdb::MatcherToken> tokens;
  duckdb::HighlightTokenizerBehavior behavior{text, tokens};
  duckdb::CompiledGrammar::Base().GetTokenizer().TokenizeInput(behavior);
  for (const auto& token : tokens | std::views::reverse | std::views::drop(1)) {
    if (token.type == duckdb::TokenType::TERMINATOR ||
        (token.type == duckdb::TokenType::COMMENT &&
         token.token_class != duckdb::TokenClass::UNTERMINATED)) {
      continue;
    }
    return text.substr(0, token.offset + token.text.size());
  }
  return {};
}

std::vector<duckdb::Value> ParametersOf(
  const duckdb::TableFunctionBindInput& input) {
  const auto it = input.named_parameters.find("params");
  if (it == input.named_parameters.end()) {
    return {};
  }
  const auto& value = it->second;
  if (value.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                    ERR_MSG("params must not be null"));
  }
  if (value.type().id() != duckdb::LogicalTypeId::STRUCT &&
      value.type().id() != duckdb::LogicalTypeId::TUPLE) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                    ERR_MSG("params must be a row"),
                    ERR_HINT("Write params := row(1, 'x')."));
  }
  return duckdb::StructValue::GetChildren(value);
}

ObjectPtr UnnamedServer(duckdb::ClientContext& context, const SourceKind& kind,
                        std::string_view attached, bool read_only) {
  Options options;
  options.emplace("type", duckdb::Value{std::string{kind.name}});
  options.emplace("read_only", duckdb::Value::BOOLEAN(read_only));
  auto server = std::make_shared<Object>();
  server->header = {
    .oid = ConnectionContext::Get(context).Session().NextOid(),
    .owner = ConnectionContext::Get(context).Role().role,
    .kind = Kind::Server,
    .name = std::string{kind.name},
  };
  server->definition = AttachedServer(context, attached, std::move(options));
  server->running = std::make_shared<RunningServer>();
  BeginUnnamed(context, server);
  return server;
}

bool NamesNoServer(std::string_view text) {
  return !text.starts_with('"') &&
         (absl::StrContains(text, '=') || absl::StrContains(text, "://"));
}

const Object& NamedServer(duckdb::Binder& binder, const SourceKind& kind,
                          std::string_view text) {
  const auto& server = binder.GetNamed(NameSet::Places, text, AclMode::Usage);
  if (server.header.kind != Kind::Server || &SourceKindOf(server) != &kind) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                    ERR_MSG("\"", text, "\" is not a server of foreign-data ",
                            "wrapper ", kind.name, "_fdw"));
  }
  return server;
}

std::unique_ptr<RemoteScanData> DataFor(
  duckdb::ClientContext& context, const Object& server,
  std::shared_ptr<const RemoteObject> object) {
  auto data = std::make_unique<RemoteScanData>();
  data->kind = &SourceKindOf(server);
  data->server = server.header.oid;
  data->object = std::move(object);
  data->filters = data->kind->dialect->pushes_filters(context);
  return data;
}

void ColumnsOf(const RemoteObject& object,
               std::vector<duckdb::LogicalType>& types,
               std::vector<duckdb::Identifier>& names) {
  types.reserve(object.columns.size());
  names.reserve(object.columns.size());
  for (const auto& column : object.columns) {
    types.push_back(column.type);
    names.emplace_back(column.name);
  }
}

void RequireArguments(const duckdb::TableFunctionBindInput& input) {
  if (absl::c_any_of(input.inputs, [](const duckdb::Value& argument) {
        return argument.IsNull();
      })) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                    ERR_MSG("the arguments of ", input.table_function.GetName(),
                            "() must not be null"));
  }
}

std::unique_ptr<duckdb::FunctionData> BindScan(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& types,
  std::vector<duckdb::Identifier>& names) {
  RequireArguments(input);
  const auto& info = irs::utils::downCast<RemoteFunctionInfo>(*input.info);
  auto server = UnnamedServer(context, info.kind,
                              duckdb::StringValue::Get(input.inputs[0]), true);
  const RemotePath path{duckdb::StringValue::Get(input.inputs[1]),
                        duckdb::StringValue::Get(input.inputs[2])};
  const auto& object = GetRemote(context, *server, path);
  ColumnsOf(*object, types, names);
  auto data = DataFor(context, *server, object);
  data->unnamed = std::move(server);
  return data;
}

std::unique_ptr<duckdb::FunctionData> BindQuery(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& types,
  std::vector<duckdb::Identifier>& names) {
  RequireArguments(input);
  const auto& info = irs::utils::downCast<RemoteFunctionInfo>(*input.info);
  const std::string_view name = duckdb::StringValue::Get(input.inputs[0]);
  auto unnamed = NamesNoServer(name)
                   ? UnnamedServer(context, info.kind, name, !info.plain)
                   : nullptr;
  const auto& server =
    unnamed ? *unnamed : NamedServer(*input.binder, info.kind, name);
  std::string text{
    StatementOf(duckdb::StringValue::Get(input.inputs[1]), *info.kind.dialect)};
  RemoteQuery query{
    .parameters = ParametersOf(input),
    .in_transaction = Flag(input, "use_transaction", true),
    .plain = info.plain,
  };
  auto object = [&] {
    if (Flag(input, "prepare",
             !info.plain || info.kind.dialect->describes_commands)) {
      return DescribeRemoteQuery(context, server, text, query.in_transaction);
    }
    if (!query.parameters.empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("a statement with parameters has to be prepared"));
    }
    return std::make_shared<const RemoteObject>(
      RemoteObject{.text = std::move(text)});
  }();
  if (object->parameters != query.parameters.size()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_PARAMETER),
      ERR_MSG("the statement has ", object->parameters, " parameters, but ",
              query.parameters.size(), " values are given"));
  }
  if (object->columns.empty()) {
    query.plain = true;
    types.push_back(duckdb::LogicalType::BIGINT);
    names.emplace_back("rowcount");
  } else {
    ColumnsOf(*object, types, names);
  }
  if (query.plain) {
    input.binder->GetStatementProperties().Writes(server.header.oid);
  }
  auto data = DataFor(context, server, std::move(object));
  data->unnamed = std::move(unnamed);
  data->query = std::move(query);
  return data;
}

duckdb::TableFunction Reading(std::string name,
                              duckdb::FunctionSignature signature,
                              duckdb::table_function_bind_t bind) {
  duckdb::TableFunction function{duckdb::Identifier{std::move(name)},
                                 std::move(signature),
                                 Scan,
                                 bind,
                                 InitScan,
                                 InitReader};
  function.required_capability = duckdb::RoleCapability::Superuser;
  function.verify_serialization = false;
  function.get_partition_data = BatchOf;
  function.cardinality = RowsOf;
  function.table_scan_progress = ProgressOf;
  function.to_string = Describe;
  function.get_virtual_columns = VirtualColumns;
  function.projection_pushdown = true;
  function.global_initialization =
    duckdb::TableFunctionInitialization::INITIALIZE_ON_SCHEDULE;
  return function;
}

duckdb::FunctionSignature QuerySignature() {
  duckdb::FunctionSignature signature;
  signature.AddParameter("server", duckdb::LogicalType::VARCHAR)
    .AddParameter("sql", duckdb::LogicalType::VARCHAR)
    .WithTypedKwargs("options", [](duckdb::TypedKwargs& options) {
      options.Add("use_transaction", duckdb::LogicalType::BOOLEAN)
        .Add("params", duckdb::LogicalType::ANY)
        .Add("prepare", duckdb::LogicalType::BOOLEAN);
    });
  return signature;
}

duckdb::TableFunction ScanFunction(const SourceKind& kind,
                                   duckdb::FunctionSignature signature = {}) {
  auto function =
    Reading(absl::StrCat(kind.name, "_scan"), std::move(signature), BindScan);
  function.stability = duckdb::FunctionStability::CONSISTENT_WITHIN_QUERY;
  function.filter_pushdown = true;
  function.filter_prune = true;
  function.supports_pushdown_filter = Pushes;
  function.pushdown_expression = PushesExpression;
  function.get_row_id_columns = RowIdColumns;
  function.supports_lookup = SupportsFetch;
  function.get_lookup_function = FetchFunction;
  return function;
}

}  // namespace

std::unique_ptr<duckdb::FunctionData> RemoteScanData::Copy() const {
  return std::make_unique<RemoteScanData>(*this);
}

bool RemoteScanData::Equals(const duckdb::FunctionData& other_data) const {
  const auto& other = DataOf(other_data);
  return !query && !other.query && object == other.object &&
         server == other.server && limit == other.limit &&
         offset == other.offset && order == other.order;
}

bool IsRemoteScan(const duckdb::BaseTableFunction& function) noexcept {
  return function.function == Scan;
}

void RegisterRemoteFunctions(duckdb::BuiltinFunctions& loader,
                             const SourceKind& kind) {
  duckdb::FunctionSignature signature;
  signature.AddPositionalOnly("dsn", duckdb::LogicalType::VARCHAR)
    .AddPositionalOnly("schema_name", duckdb::LogicalType::VARCHAR)
    .AddPositionalOnly("table_name", duckdb::LogicalType::VARCHAR);
  const auto reads = std::make_shared<RemoteFunctionInfo>(kind, false);
  auto scan = ScanFunction(kind, std::move(signature));
  scan.function_info = reads;
  loader.AddFunction(std::move(scan));
  auto query =
    Reading(absl::StrCat(kind.name, "_query"), QuerySignature(), BindQuery);
  query.function_info = reads;
  loader.AddFunction(std::move(query));
  auto execute =
    Reading(absl::StrCat(kind.name, "_execute"), QuerySignature(), BindQuery);
  execute.function_info = std::make_shared<RemoteFunctionInfo>(kind, true);
  execute.projection_pushdown = false;
  execute.get_virtual_columns = nullptr;
  loader.AddFunction(std::move(execute));
}

connector::RelationScan ScanRemote(duckdb::ClientContext& context,
                                   const RemoteRelation& relation,
                                   const duckdb::BoundAtClause* at) {
  const auto& kind = SourceKindOf(*relation.server);
  const auto& object = *relation.object;
  if (!object.refused.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("cannot query view \"", absl::StrJoin(object.path, "."),
              "\" on server \"", relation.server->header.name, "\""),
      ERR_DETAIL("The reason is: ", object.refused, "."));
  }
  connector::RelationScan scan{.location = object.location};
  if (kind.reads_files) {
    if (auto* reads = context.ReadsOfPlan()) {
      reads->files = true;
    }
    auto call = CallOf(context, *relation.server);
    scan.function = ConnectionContext::Get(context)
                      .Transaction()
                      .Remote(context, *relation.server)
                      .Files(call, relation.object, at, scan.bind_data);
    return scan;
  }
  if (at) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("server \"", relation.server->header.name,
                            "\" does not keep older versions of its tables"));
  }
  auto data = DataFor(context, *relation.server, relation.object);
  scan.function = ScanFunction(kind);
  scan.function.filter_pushdown = data->filters;
  scan.bind_data = std::move(data);
  return scan;
}

}  // namespace sdb::catalog
