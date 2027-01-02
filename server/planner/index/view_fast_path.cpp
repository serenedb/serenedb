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

#include "server/planner/index/view_fast_path.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>

#include <array>
#include <iterator>
#include <ranges>
#include <string_view>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/types/name/lookup.hpp"
#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/relation.hpp"
#include "server/catalog/transaction.hpp"
#include "server/catalog/view.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/formats/multi_file/reader.hpp"
#include "server/formats/multi_file/table_function.hpp"
#include "server/function/binder.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/comparison.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/star.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/result_modifier.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/tableref/base_table.hpp"
#include "server/parser/tableref/subquery.hpp"
#include "server/parser/tableref/table_function.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression_binder/table_function.hpp"
#include "server/remote/iceberg/planning/files_reader.hpp"
#include "server/remote/plan.hpp"
#include "server/session/connection_context.hpp"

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
  "read_osm",
  "read_flatgeobuf",
  "read_shapefile",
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
  bool samples_files = false;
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
    out.samples_files = wrapper->settings.maximum_sample_files > 1;
  }
  return out;
}

const catalog::RemoteColumn* FindColumn(const catalog::RemoteObject& remote,
                                        std::string_view name) {
  return irs::FindIf(remote.columns,
                     [&](const auto& column) { return column.name == name; });
}

duckdb::LogicalType RemoteKeyOf(const catalog::RemoteObject& remote,
                                const catalog::Options& index_options) {
  duckdb::child_list_t<duckdb::LogicalType> fields;
  if (const auto it = index_options.find(kKeyColumnsOption);
      it != index_options.end()) {
    const auto names = it->second.DefaultCastAs(duckdb::LogicalType::VARCHAR)
                         .GetValue<std::string>();
    for (const std::string_view name :
         absl::StrSplit(names, ',', absl::SkipWhitespace())) {
      const auto* column = FindColumn(remote, absl::StripAsciiWhitespace(name));
      if (!column) {
        return {};
      }
      fields.emplace_back(column->name, column->type);
    }
  } else if (remote.primary_key) {
    for (const auto position : remote.keys.front()) {
      const auto& column = remote.columns[position];
      fields.emplace_back(column.name, column.type);
    }
  } else if (remote.row_id.size() == 1) {
    return remote.row_id.front();
  }
  return fields.empty() ? duckdb::LogicalType{}
                        : duckdb::LogicalType::STRUCT(std::move(fields));
}

const duckdb::Identifier& NameOfSource(const duckdb::TableRef& source) {
  if (source.alias.empty()) {
    if (source.type == duckdb::TableReferenceType::BASE_TABLE) {
      return irs::utils::downCast<duckdb::BaseTableRef>(source).Table();
    }
    if (source.type == duckdb::TableReferenceType::TABLE_FUNCTION) {
      return irs::utils::downCast<duckdb::FunctionExpression>(
               *irs::utils::downCast<duckdb::TableFunctionRef>(source).function)
        .FunctionName();
    }
  }
  return source.alias;
}

const duckdb::StarExpression* StarOfSource(const duckdb::SelectNode& select) {
  const auto& item = *select.select_list.front();
  if (select.select_list.size() != 1 ||
      item.GetExpressionClass() != duckdb::ExpressionClass::STAR) {
    return nullptr;
  }
  const auto& star = irs::utils::downCast<duckdb::StarExpression>(item);
  const auto& relation = star.RelationName();
  return !star.IsColumns() && !star.Expression() &&
             (relation.empty() || relation == NameOfSource(*select.from_table))
           ? &star
           : nullptr;
}

const duckdb::ColumnRefExpression* ColumnIn(
  const duckdb::ParsedExpression& item) {
  const auto* shown = &item;
  if (shown->GetExpressionClass() == duckdb::ExpressionClass::CAST) {
    const auto& cast = irs::utils::downCast<duckdb::CastExpression>(*shown);
    if (cast.IsTryCast()) {
      return nullptr;
    }
    shown = &cast.Child();
  }
  if (shown->GetExpressionClass() != duckdb::ExpressionClass::COLUMN_REF) {
    return nullptr;
  }
  const auto& column =
    irs::utils::downCast<duckdb::ColumnRefExpression>(*shown);
  return column.IsQualified() ? nullptr : &column;
}

const duckdb::QueryNode* InnerQuery(const duckdb::TableRef& source) {
  return source.type == duckdb::TableReferenceType::SUBQUERY
           ? irs::utils::downCast<duckdb::SubqueryRef>(source)
               .subquery->node.get()
           : nullptr;
}

std::vector<const duckdb::SeenColumn*> ColumnsSeenIn(
  const duckdb::TableRef& source) {
  const auto& seen =
    source.type == duckdb::TableReferenceType::TABLE_FUNCTION
      ? irs::utils::downCast<duckdb::TableFunctionRef>(source).seen
      : irs::utils::downCast<duckdb::BaseTableRef>(source).seen;
  std::vector<const duckdb::SeenColumn*> columns;
  columns.reserve(seen.columns.size());
  for (const auto& column : seen.columns) {
    if (!column.is_virtual) {
      columns.push_back(&column);
    }
  }
  return columns;
}

struct ShownColumn {
  duckdb::Identifier name;
  duckdb::idx_t source = duckdb::DConstants::INVALID_INDEX;
};

std::vector<ShownColumn> ListedColumns(
  const duckdb::TableRef& source, std::span<const std::string_view> of_source) {
  const auto names = ColumnsSeenIn(source) |
                     std::views::transform([](const auto* column) {
                       return std::string_view{column->name};
                     }) |
                     std::ranges::to<std::vector>();
  const auto places = duckdb::MatchNames(names, of_source);
  std::vector<ShownColumn> columns;
  columns.reserve(names.size() + 1);
  for (size_t i = 0; i != names.size(); ++i) {
    columns.emplace_back(duckdb::Identifier{names[i]}, places[i]);
  }
  if (source.type == duckdb::TableReferenceType::TABLE_FUNCTION &&
      irs::utils::downCast<duckdb::TableFunctionRef>(source).with_ordinality ==
        duckdb::OrdinalityType::WITH_ORDINALITY) {
    columns.emplace_back();
  }
  return columns;
}

std::vector<ShownColumn> ShownBy(const duckdb::SelectNode& select,
                                 std::span<const std::string_view> of_source) {
  const auto& source = *select.from_table;
  const auto* inner = InnerQuery(source);
  auto columns =
    inner ? ShownBy(irs::utils::downCast<duckdb::SelectNode>(*inner), of_source)
          : ListedColumns(source, of_source);
  const auto& aliases = source.column_name_alias;
  SDB_ASSERT(aliases.size() <= columns.size());
  for (size_t i = 0; i != aliases.size(); ++i) {
    columns[i].name = aliases[i];
  }
  std::vector<std::string_view> names;
  names.reserve(columns.size());
  for (const auto& column : columns) {
    names.push_back(column.name);
  }
  const auto sources_of = [&](std::span<const std::string_view> wanted) {
    auto places = duckdb::MatchNames(wanted, names);
    for (auto& place : places) {
      place = place < columns.size() ? columns[place].source : place;
    }
    return places;
  };
  std::vector<ShownColumn> shown;
  const auto* star = StarOfSource(select);
  if (!star) {
    std::vector<std::string_view> read;
    read.reserve(select.select_list.size());
    for (const auto& item : select.select_list) {
      read.emplace_back(ColumnIn(*item)->GetColumnName());
    }
    const auto sources = sources_of(read);
    shown.reserve(read.size());
    for (size_t i = 0; i != read.size(); ++i) {
      shown.emplace_back(
        duckdb::Identifier{select.select_list[i]->GetColumnName()}, sources[i]);
    }
    return shown;
  }
  shown.reserve(columns.size());
  for (const auto& column : columns) {
    const duckdb::QualifiedColumnName listed{column.name};
    if (star->ExcludeList().contains(listed)) {
      continue;
    }
    auto& added = shown.emplace_back(column);
    if (const auto it = star->ReplaceList().find(column.name);
        it != star->ReplaceList().end()) {
      const auto* other = ColumnIn(*it->second);
      added.source =
        other ? sources_of(std::array{std::string_view{other->GetColumnName()}})
                  .front()
              : duckdb::DConstants::INVALID_INDEX;
    }
    if (const auto it = star->RenameList().find(listed);
        it != star->RenameList().end()) {
      added.name = it->second;
    }
  }
  return shown;
}

const duckdb::TableRef* SourceOf(const duckdb::QueryNode& query) {
  if (query.type != duckdb::QueryNodeType::SELECT_NODE) {
    return nullptr;
  }
  const auto& select = irs::utils::downCast<duckdb::SelectNode>(query);
  if (select.select_list.empty() || select.having || select.qualify ||
      select.sample || !select.groups.group_expressions.empty() ||
      !select.cte_map.map.empty() ||
      absl::c_any_of(select.modifiers, [](const auto& modifier) {
        return modifier->type == duckdb::ResultModifierType::DISTINCT_MODIFIER;
      })) {
    return nullptr;
  }
  const bool shows_columns =
    StarOfSource(select) ||
    absl::c_all_of(select.select_list,
                   [](const auto& item) { return ColumnIn(*item); });
  if (!shows_columns) {
    return nullptr;
  }
  const auto* inner = InnerQuery(*select.from_table);
  return inner ? SourceOf(*inner) : select.from_table.get();
}

std::optional<ViewFastPath> ExternalFastPath(
  ViewFastPath out, const catalog::Options& index_options,
  const duckdb::LogicalType& stored_key) {
  const auto& remote = *out.remote;
  out.remote_key = stored_key.id() == duckdb::LogicalTypeId::INVALID
                     ? RemoteKeyOf(remote, index_options)
                     : stored_key;
  switch (out.remote_key.id()) {
    case duckdb::LogicalTypeId::INVALID:
      return std::nullopt;
    case duckdb::LogicalTypeId::STRUCT:
      break;
    default:
      out.pk_spec = PkSpec::ExternalRowId;
      out.key_changed =
        remote.row_id.size() != 1 || remote.row_id.front() != out.remote_key;
      return out;
  }
  out.pk_spec = PkSpec::ExternalColumnKey;
  for (const auto& [name, type] :
       duckdb::StructType::GetChildTypes(out.remote_key)) {
    const auto* column = FindColumn(remote, name.GetIdentifierName());
    out.key_changed |= !column || column->type != type;
    out.key_columns.emplace_back(
      name.GetIdentifierName(),
      column ? static_cast<uint32_t>(column - remote.columns.data()) : 0, type);
  }
  return out;
}

std::optional<ViewFastPath> ResolveTableSource(
  duckdb::ClientContext& context, const duckdb::BaseTableRef& source,
  const catalog::Options& index_options,
  const duckdb::LogicalType& stored_key) {
  if (source.reference.remote.empty() || source.at_clause) {
    return std::nullopt;
  }
  const auto& server =
    ConnectionContext::Get(context).View().Get(source.reference.oid);
  ViewFastPath out;
  out.server = source.reference.oid;
  out.path = source.reference.remote;
  if (!catalog::SourceKindOf(server).reads_files) {
    out.remote = catalog::DescribeRemote(context, server, out.path, nullptr);
    return out.remote
             ? ExternalFastPath(std::move(out), index_options, stored_key)
             : std::nullopt;
  }
  out.function_name = kIcebergScan;
  out.is_glob = true;
  out.pk_spec = PkSpec::FileIndexPlusRowNumber;
  out.supports_filters = true;
  out.supports_delta = true;
  return out;
}

std::optional<ViewFastPath> ResolveFunctionSource(
  duckdb::ClientContext& context, const duckdb::TableFunctionRef& source) {
  const auto& fn_expr =
    irs::utils::downCast<duckdb::FunctionExpression>(*source.function);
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
    row_ids = DeriveReaderRowIds(*reader->As<catalog::TableFunctionDefinition>()
                                    .functions.GetFunctionByOffset(0));
  }
  auto binder = duckdb::Binder::CreateBinder(context);
  std::vector<duckdb::Value> args;
  duckdb::named_parameter_map_t named_params;
  for (const auto& arg : fn_expr.GetArguments()) {
    auto child = arg.GetExpression().Copy();
    duckdb::Identifier param_name;
    if (child->GetExpressionType() == duckdb::ExpressionType::COMPARE_EQUAL) {
      auto& comp = irs::utils::downCast<duckdb::ComparisonExpression>(*child);
      if (comp.Left().GetExpressionType() ==
          duckdb::ExpressionType::COLUMN_REF) {
        const auto& colref =
          irs::utils::downCast<duckdb::ColumnRefExpression>(comp.Left());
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
  out.samples_files = row_ids.samples_files;
  out.args = std::move(args);
  out.named_params = std::move(named_params);
  out.is_glob =
    duckdb::FileSystem::HasGlob(out.args[0].GetValue<std::string>());
  out.pk_spec =
    out.is_glob ? GlobPkSpec(row_ids.single_pk_spec) : row_ids.single_pk_spec;
  out.supports_filters = row_ids.supports_filters;
  out.supports_delta =
    IsGlobPK(out.pk_spec) && !out.named_params.contains("union_by_name");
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
  const auto& server = ConnectionContext::Get(context).View().Get(fp.server);
  const catalog::RemoteRelation relation{
    .server = &server,
    .object = catalog::DescribeRemote(context, server, fp.path, nullptr),
  };
  if (!relation.object) {
    irs::ThrowSqlError(catalog::NameMissing(catalog::NameSet::Relations,
                                            absl::StrJoin(fp.path, ".")));
  }
  auto scan = catalog::ScanRemote(context, relation, nullptr);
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

struct ReaderCall {
  duckdb::BoundTableFunction function;
  std::vector<duckdb::Value> parameters;
  duckdb::named_argument_map_t named_parameters;
};

ReaderCall BindReaderCall(duckdb::ClientContext& context,
                          const ViewFastPath& fp) {
  SDB_ASSERT(!fp.args.empty());
  const auto& reader =
    catalog::Builtins::Get()
      .Get<catalog::TableFunctionDefinition>(fp.function_name)
      .functions;
  std::vector<std::unique_ptr<duckdb::Expression>> positional;
  positional.reserve(fp.args.size());
  for (const auto& arg : fp.args) {
    positional.push_back(
      std::make_unique<duckdb::BoundConstantExpression>(arg));
  }
  std::vector<
    std::pair<duckdb::Identifier, std::unique_ptr<duckdb::Expression>>>
    named;
  named.reserve(fp.named_params.size());
  for (const auto& [name, value] : fp.named_params) {
    named.emplace_back(
      name, std::make_unique<duckdb::BoundConstantExpression>(value));
  }
  duckdb::FunctionBinder function_binder{context};
  std::vector<duckdb::Value> parameters;
  duckdb::named_argument_map_t named_parameters;
  std::unique_ptr<irs::pg::SqlErrorData> error;
  const auto index = function_binder.BindFunction(
    duckdb::Identifier{fp.function_name}, reader, positional, named, parameters,
    named_parameters, error);
  if (!index.IsValid()) {
    irs::ThrowSqlError(std::move(*error));
  }
  duckdb::BoundTableFunction function{
    reader.GetFunctionByOffset(index.GetIndex())};
  function.SetCallArguments(parameters, named_parameters);
  return {
    .function = std::move(function),
    .parameters = std::move(parameters),
    .named_parameters = std::move(named_parameters),
  };
}

std::unique_ptr<duckdb::LogicalGet> BindReaderSource(
  duckdb::ClientContext& context, ReaderCall call,
  std::shared_ptr<duckdb::MultiFileList> files) {
  auto& [function, parameters, named_parameters] = call;
  std::vector<duckdb::LogicalType> input_table_types;
  std::vector<duckdb::Identifier> input_table_names;
  duckdb::TableFunctionRef ref;
  duckdb::TableFunctionBindInput input(
    parameters, named_parameters, input_table_types, input_table_names,
    function.function_info.get(), nullptr, function, ref);
  input.add_generated_columns = !files;
  input.file_list = std::move(files);
  std::vector<duckdb::LogicalType> types;
  std::vector<duckdb::Identifier> names;
  auto bind_data = function.bind(context, input, types, names);
  return MakeSourceGet(context, std::move(function), std::move(bind_data),
                       std::move(types), std::move(names));
}

}  // namespace

std::optional<ViewFastPath> ResolveViewFastPath(
  duckdb::ClientContext& context, const catalog::ViewDefinition& view,
  const catalog::Options& index_options,
  const duckdb::LogicalType& stored_key) {
  const auto* source = SourceOf(*view.query);
  if (!source) {
    return std::nullopt;
  }
  auto found = [&] -> std::optional<ViewFastPath> {
    switch (source->type) {
      case duckdb::TableReferenceType::BASE_TABLE:
        return ResolveTableSource(
          context, irs::utils::downCast<duckdb::BaseTableRef>(*source),
          index_options, stored_key);
      case duckdb::TableReferenceType::TABLE_FUNCTION:
        return ResolveFunctionSource(
          context, irs::utils::downCast<duckdb::TableFunctionRef>(*source));
      default:
        return std::nullopt;
    }
  }();
  if (found) {
    found->view = &view;
  }
  return found;
}

void RequireStoredKey(const ViewFastPath& fp, std::string_view index) {
  if (!fp.key_changed) {
    return;
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
    ERR_MSG("index \"", index, "\" is out of date: the key of the rows of \"",
            fp.path.back(), "\" changed"),
    ERR_HINT("Run REINDEX INDEX \"", index, "\"."));
}

std::vector<duckdb::idx_t> SourceColumnsOf(
  const ViewFastPath& view, std::span<const std::string_view> of_source) {
  return ShownBy(irs::utils::downCast<duckdb::SelectNode>(*view.view->query),
                 of_source) |
         std::views::transform(&ShownColumn::source) |
         std::ranges::to<std::vector>();
}

std::vector<const duckdb::SeenColumn*> ColumnsSeenBy(const ViewFastPath& view) {
  return ColumnsSeenIn(*SourceOf(*view.view->query));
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
    case PkSpec::ExternalColumnKey:
      return remote_key;
  }
  SDB_UNREACHABLE();
}

std::vector<duckdb::column_t> BackfillPkVirtualColumns(const ViewFastPath& fp) {
  switch (fp.pk_spec) {
    case PkSpec::ExternalRowId:
      return fp.remote->row_id_columns;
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
  duckdb::ClientContext& context, const ViewFastPath& fp,
  std::shared_ptr<duckdb::MultiFileList> files) {
  return fp.server != 0 ? BindRemoteSource(context, fp)
                        : BindReaderSource(context, BindReaderCall(context, fp),
                                           std::move(files));
}

std::unique_ptr<duckdb::LogicalGet> BindIcebergFiles(
  duckdb::ClientContext& context, ViewFastPath fp,
  std::shared_ptr<duckdb::MultiFileList> files,
  std::shared_ptr<IcebergFilesInfo> info) {
  if (fp.server != 0) {
    BindRemoteSource(context, fp);
    fp.args = {duckdb::Value{files->GetFirstFile().path}};
  }
  auto call = BindReaderCall(context, fp);
  call.function.function_info = std::move(info);
  call.function.get_multi_file_reader = IcebergFilesReader::Create;
  call.function.get_virtual_columns = nullptr;
  return BindReaderSource(context, std::move(call), std::move(files));
}

duckdb::MultiFileOptions FileOptionsOf(duckdb::ClientContext& context,
                                       const ViewFastPath& fp) {
  duckdb::MultiFileOptions options;
  if (fp.server == 0) {
    duckdb::MultiFileReader reader;
    for (const auto& [name, value] :
         BindReaderCall(context, fp).named_parameters) {
      reader.ParseOption(name, value, options, context);
    }
  }
  return options;
}

std::string FormatLookupLabel(const ViewFastPath& fp) {
  if (fp.ReadsIceberg()) {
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
