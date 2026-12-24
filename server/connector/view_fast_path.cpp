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

#include "connector/view_fast_path.h"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>

#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/file_system.hpp>
#include <iresearch/common/multi_file/multi_file_reader.hpp>
#include <iresearch/common/multi_file/table_function_multi_file.hpp>
#include <iresearch/execution/expression_executor.hpp>
#include <iresearch/function/function_binder.hpp>
#include <iresearch/parser/expression/cast_expression.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/comparison_expression.hpp>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/parser/expression/star_expression.hpp>
#include <iresearch/parser/query_node/select_node.hpp>
#include <iresearch/parser/result_modifier.hpp>
#include <iresearch/parser/tableref/basetableref.hpp>
#include <iresearch/parser/tableref/table_function_ref.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression_binder/table_function_binder.hpp>
#include <iresearch/planner/tableref/bound_at_clause.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/system_compiler.hpp>
#include <iterator>
#include <string_view>

#include "catalog/builtin.h"
#include "catalog/relation.h"
#include "catalog/remote_plan.h"
#include "catalog/transaction.h"
#include "catalog/view.h"

namespace sdb::connector {
namespace {

constexpr std::string_view kIcebergScan = "iceberg_scan";
constexpr std::string_view kKeyColumnsOption = "key_columns";

constexpr std::string_view kReaders[] = {
  "read_parquet",
  "read_arrow",
  "read_csv",
  "read_json",
  "read_ndjson",
  "read_json_objects",
  "read_ndjson_objects",
  kIcebergScan,
  "read_text",
  "read_blob",
  "read_markdown",
  "read_markdown_sections",
  "read_markdown_blocks",
  "read_avro",
  "read_binary",
};

constexpr struct {
  std::string_view alias;
  std::string_view canonical;
} kFunctionAliases[] = {
  {"parquet_scan", "read_parquet"},
  {"read_csv_auto", "read_csv"},
  {"read_json_auto", "read_json"},
  {"read_json_objects_auto", "read_json_objects"},
  {"read_ndjson_auto", "read_ndjson"},
};

constexpr PkSpec GlobPkSpec(PkSpec single) noexcept {
  switch (single) {
    case PkSpec::FileRowNumber:
      return PkSpec::FileIndexPlusRowNumber;
    case PkSpec::FileOffset:
      return PkSpec::FileIndexPlusOffset;
    case PkSpec::FileIndexPlusRowNumber:
    case PkSpec::FileIndexPlusOffset:
    case PkSpec::ExternalRowId:
    case PkSpec::ExternalColumnKey:
      return single;
  }
}

struct ReaderRowIds {
  PkSpec single_pk_spec;
  bool supports_filters;
};

ReaderRowIds DeriveReaderRowIds(const duckdb::TableFunction& reader) {
  ReaderRowIds out{.single_pk_spec = PkSpec::FileRowNumber,
                   .supports_filters = reader.filter_pushdown};
  if (!reader.get_row_id_columns) {
    return out;
  }
  if (const auto* wrapper =
        dynamic_cast<const duckdb::TableFunctionMultiFileInfo*>(
          reader.function_info.get())) {
    const auto& names = wrapper->settings.row_id_names;
    if (!names.empty() && names.back() == "file_offset") {
      out.single_pk_spec = PkSpec::FileOffset;
    }
  }
  return out;
}

std::vector<ExternalKeyColumn> NamedKey(const catalog::RemoteObject& remote,
                                        std::string_view names) {
  std::vector<ExternalKeyColumn> key;
  for (std::string_view name :
       absl::StrSplit(names, ',', absl::SkipWhitespace())) {
    name = absl::StripAsciiWhitespace(name);
    const auto column = absl::c_find_if(
      remote.columns, [&](const auto& column) { return column.name == name; });
    if (column == remote.columns.end()) {
      return {};
    }
    key.emplace_back(column->name,
                     static_cast<uint32_t>(column - remote.columns.begin()),
                     column->type);
  }
  return key;
}

duckdb::LogicalType ExternalKeyStructType(
  std::span<const ExternalKeyColumn> keys) {
  duckdb::child_list_t<duckdb::LogicalType> fields;
  fields.reserve(keys.size());
  for (const auto& key : keys) {
    fields.emplace_back(key.name, key.type);
  }
  return duckdb::LogicalType::STRUCT(std::move(fields));
}

struct ViewBody {
  const duckdb::TableRef& source;
  std::vector<std::string> projection_columns;
  bool has_limit = false;
};

bool IsWholeRow(const duckdb::ParsedExpression& item) {
  if (item.GetExpressionClass() != duckdb::ExpressionClass::STAR) {
    return false;
  }
  const auto& star = item.Cast<duckdb::StarExpression>();
  return !star.IsColumns() && star.ExcludeList().empty() &&
         star.ReplaceList().empty() && star.RenameList().empty();
}

std::optional<ViewBody> GetViewBody(const catalog::ViewDefinition& view) {
  if (view.query->type != duckdb::QueryNodeType::SELECT_NODE) {
    return std::nullopt;
  }
  const auto& select_node = view.query->Cast<duckdb::SelectNode>();
  if (select_node.select_list.empty() || select_node.having ||
      select_node.qualify || select_node.sample ||
      !select_node.groups.group_expressions.empty() ||
      !select_node.cte_map.map.empty()) {
    return std::nullopt;
  }
  bool has_limit = false;
  for (const auto& mod : select_node.modifiers) {
    switch (mod->type) {
      case duckdb::ResultModifierType::ORDER_MODIFIER:
        break;
      case duckdb::ResultModifierType::LIMIT_MODIFIER:
        has_limit = true;
        break;
      case duckdb::ResultModifierType::DISTINCT_MODIFIER:
        return std::nullopt;
    }
  }
  std::vector<std::string> projection_columns;
  if (select_node.select_list.size() != 1 ||
      !IsWholeRow(*select_node.select_list[0])) {
    for (const auto& item : select_node.select_list) {
      const duckdb::ParsedExpression* cur = item.get();
      while (cur->GetExpressionClass() == duckdb::ExpressionClass::CAST) {
        cur = &cur->Cast<duckdb::CastExpression>().Child();
      }
      if (cur->GetExpressionClass() != duckdb::ExpressionClass::COLUMN_REF) {
        return std::nullopt;
      }
      const auto& colref = cur->Cast<duckdb::ColumnRefExpression>();
      if (colref.IsQualified()) {
        return std::nullopt;
      }
      projection_columns.emplace_back(
        colref.GetColumnName().GetIdentifierName());
    }
  }
  return ViewBody{.source = *select_node.from_table,
                  .projection_columns = std::move(projection_columns),
                  .has_limit = has_limit};
}

std::optional<ViewFastPath> ExternalFastPath(
  ViewFastPath out, const catalog::Options& index_options) {
  const auto& remote = *out.remote;
  if (const auto it = index_options.find(kKeyColumnsOption);
      it != index_options.end()) {
    out.key_columns =
      NamedKey(remote, it->second.DefaultCastAs(duckdb::LogicalType::VARCHAR)
                         .GetValue<std::string>());
  } else if (!remote.keys.empty()) {
    for (const auto position : remote.keys.front()) {
      const auto& column = remote.columns[position];
      out.key_columns.emplace_back(column.name, position, column.type);
    }
  } else if (remote.row_identity != catalog::RowIdentity::None) {
    out.pk_spec = PkSpec::ExternalRowId;
    return out;
  }
  if (out.key_columns.empty()) {
    return std::nullopt;
  }
  out.pk_spec = PkSpec::ExternalColumnKey;
  return out;
}

std::optional<ViewFastPath> ResolveTableSource(
  duckdb::ClientContext& context, ViewBody body,
  const catalog::Options& index_options) {
  const auto& source = body.source.Cast<duckdb::BaseTableRef>();
  if (source.reference.remote.empty() || source.at_clause) {
    return std::nullopt;
  }
  SDB_IF_FAILURE("view_index_source_lookup") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  const auto& server = context.View().Find(source.reference.oid);
  ViewFastPath out;
  out.server = source.reference.oid;
  out.remote = catalog::DescribeRemote(context, server, source.reference.remote,
                                       nullptr);
  if (!out.remote) {
    return std::nullopt;
  }
  out.projection_columns = std::move(body.projection_columns);
  const auto& kind = catalog::Builtins::Get()
                       .Version()
                       .Find(server->As<catalog::ServerDefinition>().wrapper)
                       ->As<catalog::WrapperDefinition>()
                       .source;
  if (!kind.reads_files) {
    return ExternalFastPath(std::move(out), index_options);
  }
  out.function_name = kIcebergScan;
  out.is_glob = true;
  out.pk_spec = PkSpec::FileIndexPlusRowNumber;
  out.supports_filters = true;
  out.supports_delta = !body.has_limit;
  return out;
}

std::optional<ViewFastPath> ResolveFunctionSource(
  duckdb::ClientContext& context, ViewBody body) {
  const auto& fn_expr = body.source.Cast<duckdb::TableFunctionRef>()
                          .function->Cast<duckdb::FunctionExpression>();
  std::string_view name = fn_expr.FunctionName().GetIdentifierName();
  if (const auto* alias = absl::c_find_if(
        kFunctionAliases, [&](const auto& a) { return a.alias == name; });
      alias != std::end(kFunctionAliases)) {
    name = alias->canonical;
  }
  if (!absl::c_linear_search(kReaders, name)) {
    return std::nullopt;
  }
  ReaderRowIds row_ids{.single_pk_spec = PkSpec::FileIndexPlusRowNumber,
                       .supports_filters = true};
  if (name != kIcebergScan) {
    const auto* reader =
      catalog::Builtins::Get().Find(catalog::Kind::TableFunction, name);
    if (!reader) {
      return std::nullopt;
    }
    row_ids =
      DeriveReaderRowIds(*reader->As<catalog::TableFunctionDefinition>()
                            .functions.GetFunctionByOffset(0));
  }
  auto binder = duckdb::Binder::CreateBinder(context);
  std::vector<duckdb::Value> args;
  duckdb::named_parameter_map_t named_params;
  for (const auto& arg : fn_expr.GetArguments()) {
    auto child = arg.GetExpression().Copy();
    duckdb::Identifier param_name;
    if (child->GetExpressionType() == duckdb::ExpressionType::COMPARE_EQUAL) {
      auto& comp = child->Cast<duckdb::ComparisonExpression>();
      if (comp.Left().GetExpressionType() ==
          duckdb::ExpressionType::COLUMN_REF) {
        const auto& colref = comp.Left().Cast<duckdb::ColumnRefExpression>();
        if (!colref.IsQualified()) {
          param_name = colref.GetColumnName();
          child = std::move(comp.RightMutable());
        }
      }
    } else if (arg.HasName()) {
      param_name = arg.GetName();
    }
    duckdb::TableFunctionBinder arg_binder(*binder, context, std::string{name});
    auto bound = arg_binder.Bind(child);
    if (bound->HasParameter() || !bound->IsScalar()) {
      return std::nullopt;
    }
    auto value =
      duckdb::ExpressionExecutor::EvaluateScalar(context, *bound, true);
    if (param_name.empty()) {
      args.emplace_back(std::move(value));
    } else {
      named_params[param_name] = std::move(value);
    }
  }
  if (args.size() != 1 ||
      args[0].type().id() != duckdb::LogicalTypeId::VARCHAR) {
    return std::nullopt;
  }
  ViewFastPath out;
  out.function_name = name;
  out.args = std::move(args);
  out.named_params = std::move(named_params);
  out.is_glob =
    duckdb::FileSystem::HasGlob(out.args[0].GetValue<std::string>());
  out.projection_columns = std::move(body.projection_columns);
  out.pk_spec =
    out.is_glob ? GlobPkSpec(row_ids.single_pk_spec) : row_ids.single_pk_spec;
  out.supports_filters = row_ids.supports_filters;
  out.supports_delta = IsGlobPK(out.pk_spec) &&
                       !out.named_params.contains("union_by_name") &&
                       !body.has_limit;
  return out;
}

std::unique_ptr<duckdb::LogicalGet> MakeSourceGet(
  duckdb::ClientContext& context, duckdb::BoundTableFunction function,
  std::unique_ptr<duckdb::FunctionData> bind_data,
  std::vector<duckdb::LogicalType> types,
  std::vector<duckdb::Identifier> names) {
  auto virtual_columns =
    function.get_virtual_columns
      ? function.get_virtual_columns(context, bind_data.get())
      : duckdb::virtual_column_map_t{};
  return std::make_unique<duckdb::LogicalGet>(
    duckdb::TableIndex(0), std::move(function), std::move(bind_data),
    std::move(types), std::move(names), std::move(virtual_columns));
}

std::unique_ptr<duckdb::LogicalGet> BindRemoteSource(
  duckdb::ClientContext& context, const ViewFastPath& fp) {
  SDB_IF_FAILURE("view_index_source_lookup") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  std::optional<duckdb::BoundAtClause> at;
  if (fp.pinned_snapshot != 0) {
    at.emplace("version", duckdb::Value::BIGINT(fp.pinned_snapshot));
  }
  const auto* version = at ? &*at : nullptr;
  const auto& server = context.View().Find(fp.server);
  const catalog::RemoteRelation relation{
    .server = server,
    .object = version ? catalog::DescribeRemote(context, server,
                                                fp.remote->path, version)
                      : fp.remote,
  };
  auto scan = catalog::ScanRemote(context, relation, version);
  std::vector<duckdb::LogicalType> types;
  std::vector<duckdb::Identifier> names;
  types.reserve(relation.object->columns.size());
  names.reserve(relation.object->columns.size());
  for (const auto& column : relation.object->columns) {
    types.push_back(column.type);
    names.emplace_back(column.name);
  }
  return MakeSourceGet(context, duckdb::BoundTableFunction{scan.function},
                       std::move(scan.bind_data), std::move(types),
                       std::move(names));
}

std::unique_ptr<duckdb::LogicalGet> BindReaderSource(
  duckdb::ClientContext& context, const ViewFastPath& fp) {
  SDB_ASSERT(!fp.args.empty());
  const auto& reader = catalog::Builtins::Get()
                         .Get<catalog::TableFunctionDefinition>(
                           fp.function_name)
                         .functions;
  const bool pin_snapshot =
    fp.pinned_snapshot != 0 && fp.function_name == kIcebergScan;
  const duckdb::Identifier snapshot_param{"snapshot_from_id"};
  std::vector<std::unique_ptr<duckdb::Expression>> positional;
  positional.reserve(fp.args.size());
  for (const auto& arg : fp.args) {
    positional.push_back(
      std::make_unique<duckdb::BoundConstantExpression>(arg));
  }
  std::vector<
    std::pair<duckdb::Identifier, std::unique_ptr<duckdb::Expression>>>
    named;
  named.reserve(fp.named_params.size() + 1);
  for (const auto& [name, value] : fp.named_params) {
    if (pin_snapshot && name == snapshot_param) {
      continue;
    }
    named.emplace_back(
      name, std::make_unique<duckdb::BoundConstantExpression>(value));
  }
  if (pin_snapshot) {
    named.emplace_back(
      snapshot_param,
      std::make_unique<duckdb::BoundConstantExpression>(
        duckdb::Value::UBIGINT(static_cast<uint64_t>(fp.pinned_snapshot))));
  }
  duckdb::FunctionBinder function_binder{context};
  std::vector<duckdb::Value> parameters;
  duckdb::named_argument_map_t named_parameters;
  duckdb::ErrorData error;
  const auto index = function_binder.BindFunction(
    duckdb::Identifier{fp.function_name}, reader, positional, named, parameters,
    named_parameters, error);
  if (!index.IsValid()) {
    error.Throw();
  }
  duckdb::BoundTableFunction function{
    reader.GetFunctionByOffset(index.GetIndex())};
  function.SetCallArguments(parameters, named_parameters);
  std::vector<duckdb::LogicalType> input_table_types;
  std::vector<duckdb::Identifier> input_table_names;
  duckdb::TableFunctionRef ref;
  duckdb::TableFunctionBindInput input(
    parameters, named_parameters, input_table_types, input_table_names,
    function.function_info.get(), nullptr, function, ref);
  std::vector<duckdb::LogicalType> types;
  std::vector<duckdb::Identifier> names;
  auto bind_data = function.bind(context, input, types, names);
  return MakeSourceGet(context, std::move(function), std::move(bind_data),
                       std::move(types), std::move(names));
}

}  // namespace

std::optional<ViewFastPath> ResolveViewFastPath(
  duckdb::ClientContext& context, const catalog::ViewDefinition& view,
  const catalog::Options& index_options) {
  auto body = GetViewBody(view);
  if (!body) {
    return std::nullopt;
  }
  switch (body->source.type) {
    case duckdb::TableReferenceType::BASE_TABLE:
      return ResolveTableSource(context, std::move(*body), index_options);
    case duckdb::TableReferenceType::TABLE_FUNCTION:
      return ResolveFunctionSource(context, std::move(*body));
    default:
      return std::nullopt;
  }
}

duckdb::LogicalType ViewFastPath::GeneratedPkType() const {
  switch (pk_spec) {
    case PkSpec::FileIndexPlusRowNumber:
    case PkSpec::FileIndexPlusOffset:
      return FileIndexRowNumberStructType();
    case PkSpec::FileRowNumber:
    case PkSpec::FileOffset:
      return duckdb::LogicalType::BIGINT;
    case PkSpec::ExternalRowId:
      return remote->row_id.front();
    case PkSpec::ExternalColumnKey:
      return ExternalKeyStructType(key_columns);
  }
  SDB_UNREACHABLE();
}

std::vector<duckdb::column_t> BackfillPkVirtualColumns(const ViewFastPath& fp) {
  switch (fp.pk_spec) {
    case PkSpec::ExternalRowId:
      return {duckdb::COLUMN_IDENTIFIER_ROW_ID};
    // Project the key columns in resolution order: the sink packs them into one
    // struct in that order, and the re-fetch matches on it positionally.
    case PkSpec::ExternalColumnKey: {
      std::vector<duckdb::column_t> columns;
      columns.reserve(fp.key_columns.size());
      absl::c_transform(
        fp.key_columns, std::back_inserter(columns),
        [](const ExternalKeyColumn& key) { return key.source_index; });
      return columns;
    }
    case PkSpec::FileIndexPlusRowNumber:
    case PkSpec::FileIndexPlusOffset:
      return {duckdb::MultiFileReader::COLUMN_IDENTIFIER_FILE_INDEX,
              duckdb::MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER};
    case PkSpec::FileRowNumber:
    case PkSpec::FileOffset:
      return {duckdb::MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER};
  }
  SDB_UNREACHABLE();
}

std::unique_ptr<duckdb::LogicalGet> BindFastPathSource(
  duckdb::ClientContext& context, const ViewFastPath& fp) {
  return fp.remote ? BindRemoteSource(context, fp)
                   : BindReaderSource(context, fp);
}

std::string FormatLookupLabel(const ViewFastPath& fp) {
  if (fp.function_name == kIcebergScan) {
    return "iceberg";
  }
  std::string_view name = fp.function_name;
  absl::ConsumePrefix(&name, "read_");
  if (name == "ndjson") {
    name = "json";
  }
  if (fp.is_glob) {
    return absl::StrCat("glob ", name);
  }
  return std::string{name};
}

std::string FormatSourceRowId(const ViewFastPath& fp) {
  switch (fp.pk_spec) {
    case PkSpec::FileRowNumber:
      return "file_row_number";
    case PkSpec::FileIndexPlusRowNumber:
      return "file_index, file_row_number";
    case PkSpec::FileOffset:
      return "file_offset";
    case PkSpec::FileIndexPlusOffset:
      return "file_index, file_offset";
    case PkSpec::ExternalRowId:
      return "ctid";
    case PkSpec::ExternalColumnKey:
      return absl::StrJoin(fp.key_columns, ", ",
                           [](std::string* out, const ExternalKeyColumn& key) {
                             absl::StrAppend(out, key.name);
                           });
  }
  SDB_UNREACHABLE();
}

}  // namespace sdb::connector
