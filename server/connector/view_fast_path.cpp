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
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/strip.h>

#include <iresearch/catalog/catalog.hpp>
#include <iresearch/catalog/catalog_entry/table_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/table_function_catalog_entry.hpp>
#include <iresearch/common/enums/file_compression_type.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/file_system.hpp>
#include <iresearch/common/multi_file/multi_file_reader.hpp>
#include <iresearch/common/multi_file/multi_file_states.hpp>
#include <iresearch/common/multi_file/table_function_multi_file.hpp>
#include <iresearch/execution/expression_executor.hpp>
#include <iresearch/function/function_binder.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/query_result.hpp>
#include <iresearch/parser/constraints/unique_constraint.hpp>
#include <iresearch/parser/expression/cast_expression.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/comparison_expression.hpp>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/parser/expression/star_expression.hpp>
#include <iresearch/parser/parsed_data/create_view_info.hpp>
#include <iresearch/parser/query_node/select_node.hpp>
#include <iresearch/parser/result_modifier.hpp>
#include <iresearch/parser/statement/select_statement.hpp>
#include <iresearch/parser/tableref/basetableref.hpp>
#include <iresearch/parser/tableref/table_function_ref.hpp>
#include <iresearch/pg/types/logical.hpp>
#include <iresearch/planner/bind_context.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression_binder/table_function_binder.hpp>
#include <iresearch/planner/tableref/bound_at_clause.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/system_compiler.hpp>
#include <iterator>

#include "connector/iceberg_files_reader.h"
#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "iresearch/iceberg/planning/iceberg_multi_file_list.hpp"

namespace sdb::connector {
namespace {

constexpr std::string_view kIcebergScan = "iceberg_scan";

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
    case PkSpec::ExternalPostgresCtid:
    case PkSpec::ExternalColumnKey:
      return single;
  }
}

struct ReaderRowIds {
  PkSpec single_pk_spec;
  bool supports_filters;
  bool samples_files = false;
  bool fixed_columns = false;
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
    out.fixed_columns = wrapper->settings.glob_input.AllowsEmpty();
  }
  return out;
}

// Resolve key column names against the source table, in order. Empty means no
// key: either `names` was empty or one of them is not a column of the table --
// both leave nothing to key on, so callers reject the same way. Takes the
// user's WITH (key_columns = ...) as std::string and the engine's PK metadata
// as duckdb::Identifier.
template<typename Names>
std::vector<ExternalKeyColumn> FindKeyColumns(
  const duckdb::TableCatalogEntry& entry, const Names& names) {
  const auto& columns = entry.GetColumns();
  std::vector<ExternalKeyColumn> cols;
  cols.reserve(names.size());
  for (const auto& name : names) {
    const duckdb::Identifier id{name};
    if (!columns.ColumnExists(id)) {
      return {};
    }
    const auto& col = columns.GetColumn(id);
    cols.emplace_back(id.GetIdentifierName(), col.Logical().index,
                      col.GetType());
  }
  return cols;
}

// The stored pk column's type for an ExternalColumnKey index: the key
// columns packed in resolution order, each field under its own column name.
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
  std::vector<ViewColumnKind> column_kinds;
  std::vector<std::vector<ViewCast>> column_casts;
  bool all_columns = false;
  bool has_limit = false;
};

const duckdb::Identifier& SourceName(const duckdb::TableRef& source) {
  if (source.alias.empty()) {
    if (source.type == duckdb::TableReferenceType::BASE_TABLE) {
      return source.Cast<duckdb::BaseTableRef>().Table();
    }
    if (source.type == duckdb::TableReferenceType::TABLE_FUNCTION) {
      return source.Cast<duckdb::TableFunctionRef>()
        .function->Cast<duckdb::FunctionExpression>()
        .FunctionName();
    }
  }
  return source.alias;
}

const duckdb::Identifier* SourceColumn(const duckdb::ParsedExpression& item) {
  const auto* cur = &item;
  while (cur->GetExpressionClass() == duckdb::ExpressionClass::CAST) {
    cur = &cur->Cast<duckdb::CastExpression>().Child();
  }
  if (cur->GetExpressionClass() != duckdb::ExpressionClass::COLUMN_REF) {
    return nullptr;
  }
  const auto& column = cur->Cast<duckdb::ColumnRefExpression>();
  return column.IsQualified() ? nullptr : &column.GetColumnName();
}

ViewColumnKind KindOf(const duckdb::ParsedExpression& item) {
  if (!SourceColumn(item)) {
    return ViewColumnKind::Computed;
  }
  return item.GetExpressionClass() == duckdb::ExpressionClass::CAST
           ? ViewColumnKind::Cast
           : ViewColumnKind::Plain;
}

std::vector<ViewCast> CastsOf(duckdb::Binder& binder,
                              const duckdb::ParsedExpression& item) {
  std::vector<ViewCast> casts;
  const auto* cur = &item;
  while (cur->GetExpressionClass() == duckdb::ExpressionClass::CAST) {
    const auto& cast = cur->Cast<duckdb::CastExpression>();
    auto& added = casts.emplace_back(std::nullopt, cast.IsTryCast());
    if (casts.size() > 1) {
      added.inner_type = binder.BindLogicalType(cast.TargetType());
    }
    cur = &cast.Child();
  }
  absl::c_reverse(casts);
  return casts;
}

bool TwoColumnsNamed(const duckdb::Identifier& name,
                     std::span<const duckdb::Identifier> view_columns) {
  std::vector<duckdb::Identifier> names{name, name};
  duckdb::QueryResult::DeduplicateColumns(names);
  return absl::c_linear_search(view_columns, names.back());
}

bool PickStarColumns(duckdb::Binder& binder, const duckdb::StarExpression& star,
                     std::span<const duckdb::Identifier> view_columns,
                     ViewBody& body) {
  const bool field_star = star.Expression() && !star.IsColumns();
  if (field_star || (!star.RelationName().empty() &&
                     star.RelationName() != SourceName(body.source))) {
    return false;
  }
  body.all_columns = star.ExcludeList().empty() && !star.Expression();
  if (!star.GetAlias().empty() ||
      absl::c_any_of(star.RenameList(), [&](const auto& rename) {
        return TwoColumnsNamed(rename.second, view_columns);
      })) {
    return body.all_columns && star.ReplaceList().empty();
  }
  body.projection_columns.reserve(view_columns.size());
  body.column_kinds.reserve(view_columns.size());
  body.column_casts.reserve(view_columns.size());
  for (const auto& view_column : view_columns) {
    const auto rename = absl::c_find_if(
      star.RenameList(),
      [&](const auto& candidate) { return candidate.second == view_column; });
    const auto& name =
      rename == star.RenameList().end() ? view_column : rename->first.column;
    const auto replace = star.ReplaceList().find(name);
    if (replace == star.ReplaceList().end()) {
      body.projection_columns.push_back(name.GetIdentifierName());
      body.column_kinds.push_back(ViewColumnKind::Plain);
      body.column_casts.emplace_back();
      continue;
    }
    const auto* column = SourceColumn(*replace->second);
    body.all_columns = body.all_columns && column && *column == name;
    body.projection_columns.push_back(column ? column->GetIdentifierName()
                                             : replace->second->ToString());
    body.column_kinds.push_back(KindOf(*replace->second));
    body.column_casts.push_back(CastsOf(binder, *replace->second));
  }
  return true;
}

std::optional<ViewBody> GetViewBody(duckdb::Binder& binder,
                                    const duckdb::CreateViewInfo& view) {
  if (view.query->node->type != duckdb::QueryNodeType::SELECT_NODE) {
    return std::nullopt;
  }
  const auto& select_node = view.query->node->Cast<duckdb::SelectNode>();
  if (select_node.select_list.empty() || select_node.having ||
      select_node.qualify || select_node.sample ||
      !select_node.groups.group_expressions.empty() ||
      !select_node.cte_map.map.empty()) {
    return std::nullopt;
  }
  ViewBody body{.source = *select_node.from_table};
  // DISTINCT would collapse base rows -- we'd lose dedupe at materialisation.
  for (const auto& mod : select_node.modifiers) {
    switch (mod->type) {
      case duckdb::ResultModifierType::ORDER_MODIFIER:
        break;
      case duckdb::ResultModifierType::LIMIT_MODIFIER:
        body.has_limit = true;
        break;
      case duckdb::ResultModifierType::DISTINCT_MODIFIER:
        return std::nullopt;
    }
  }
  const auto& first = *select_node.select_list[0];
  if (select_node.select_list.size() == 1 &&
      first.GetExpressionClass() == duckdb::ExpressionClass::STAR) {
    if (!PickStarColumns(binder, first.Cast<duckdb::StarExpression>(),
                         view.names, body)) {
      return std::nullopt;
    }
    return body;
  }
  body.projection_columns.reserve(select_node.select_list.size());
  body.column_kinds.reserve(select_node.select_list.size());
  body.column_casts.reserve(select_node.select_list.size());
  for (const auto& item : select_node.select_list) {
    const auto* column = SourceColumn(*item);
    if (!column) {
      return std::nullopt;
    }
    body.projection_columns.push_back(column->GetIdentifierName());
    body.column_kinds.push_back(KindOf(*item));
    body.column_casts.push_back(CastsOf(binder, *item));
  }
  return body;
}

ViewFastPath CatalogFastPath(const duckdb::Catalog& catalog,
                             const duckdb::Identifier& schema,
                             const duckdb::Identifier& table, ViewBody& body) {
  ViewFastPath out;
  out.catalog_ref =
    CatalogTableRef{.catalog = catalog.GetName().GetIdentifierName(),
                    .schema = schema.GetIdentifierName(),
                    .table = table.GetIdentifierName()};
  out.projection_columns = std::move(body.projection_columns);
  out.column_kinds = std::move(body.column_kinds);
  out.column_casts = std::move(body.column_casts);
  return out;
}

ViewFastPath IcebergFastPath(duckdb::Binder& binder, ViewFastPath out,
                             const ViewBody& body) {
  if (const auto& at_clause =
        body.source.Cast<duckdb::BaseTableRef>().at_clause) {
    out.catalog_ref->at_clause = binder.BindAtClause(at_clause->Copy());
  }
  out.function_name = kIcebergScan;
  out.column_aliases = body.source.column_name_alias;
  out.is_glob = true;
  out.pk_spec = PkSpec::FileIndexPlusRowNumber;
  out.supports_filters = true;
  out.supports_delta = !body.has_limit;
  return out;
}

std::optional<ViewFastPath> ExternalColumnKeyFastPath(
  ViewFastPath out, std::vector<ExternalKeyColumn> keys) {
  if (keys.empty()) {
    return std::nullopt;
  }
  out.pk_spec = PkSpec::ExternalColumnKey;
  out.key_columns = std::move(keys);
  return out;
}

std::optional<ViewFastPath> ExternalFastPath(
  duckdb::TableCatalogEntry& table, ViewFastPath out,
  std::span<const std::string> key_columns) {
  if (!key_columns.empty()) {
    // WITH (key_columns = '...') takes precedence over the connector default.
    // Unknown column -> no fast path.
    return ExternalColumnKeyFastPath(std::move(out),
                                     FindKeyColumns(table, key_columns));
  }
  if (table.ParentCatalog().GetCatalogType() == "postgres") {
    // Postgres: key on ctid (the duckdb rowid) -- universal, no PRIMARY KEY
    // needed, unique within the index snapshot. The lookup's `rowid IN (...)`
    // is pushed down as a `ctid IN (...)` TID scan.
    out.pk_spec = PkSpec::ExternalPostgresCtid;
    return out;
  }
  // ClickHouse: part+offset ids die on merges, so key on the engine's PK
  // metadata -- the whole MergeTree key in order, whatever its arity and
  // types, since composite keys are the norm there. That key is a sorting
  // prefix and not a uniqueness constraint, so duplicate keys each index
  // their own document and a re-fetch returns every row sharing a key.
  const auto pk = table.GetPrimaryKey();
  if (!pk) {
    return std::nullopt;
  }
  return ExternalColumnKeyFastPath(
    std::move(out),
    FindKeyColumns(table,
                   pk->Cast<duckdb::UniqueConstraint>().GetColumnNames()));
}

std::optional<ViewFastPath> ResolveTableSource(
  duckdb::Binder& binder, ViewBody body,
  std::span<const std::string> key_columns) {
  auto& retriever = binder.EntryRetriever();
  auto name = body.source.Cast<duckdb::BaseTableRef>().GetQualifiedName();
  duckdb::Binder::BindSchemaOrCatalog(binder.context, name);
  if (!name.Catalog().empty() && !name.Schema().empty()) {
    auto catalog = duckdb::Catalog::GetCatalogEntry(retriever, name.Catalog());
    if (catalog && catalog->GetCatalogType() == "iceberg") {
      return IcebergFastPath(
        binder, CatalogFastPath(*catalog, name.Schema(), name.Name(), body),
        body);
    }
  }
  SDB_IF_FAILURE("view_index_source_lookup") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  auto entry = retriever.GetEntry(
    duckdb::AclMode::NoRights,
    duckdb::EntryLookupInfo{duckdb::CatalogType::TABLE_ENTRY, name},
    duckdb::OnEntryNotFound::RETURN_NULL);
  if (!entry || entry->type != duckdb::CatalogType::TABLE_ENTRY) {
    return std::nullopt;
  }
  auto& table = entry->Cast<duckdb::TableCatalogEntry>();
  auto& catalog = table.ParentCatalog();
  if (catalog.IsTemporaryCatalog()) {
    return std::nullopt;
  }
  auto out = CatalogFastPath(catalog, table.ParentSchema(binder.context).name,
                             table.name, body);
  const auto cat_type = catalog.GetCatalogType();
  if (cat_type == "iceberg") {
    return IcebergFastPath(binder, std::move(out), body);
  }
  if (cat_type == "postgres" || cat_type == "clickhouse") {
    if (body.all_columns && !body.source.column_name_alias.empty()) {
      out.projection_columns.clear();
    }
    return ExternalFastPath(table, std::move(out), key_columns);
  }
  return std::nullopt;
}

std::optional<ViewFastPath> ResolveFunctionSource(duckdb::Binder& binder,
                                                  ViewBody body) {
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
    const auto reader =
      duckdb::Catalog::GetBuiltinEntry<duckdb::TableFunctionCatalogEntry>(
        binder.context, duckdb::Identifier{std::string{name}},
        duckdb::OnEntryNotFound::RETURN_NULL);
    if (!reader || reader->functions.Size() == 0) {
      return std::nullopt;
    }
    row_ids = DeriveReaderRowIds(*reader->functions.GetFunctionByOffset(0));
  }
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
    duckdb::TableFunctionBinder arg_binder(binder, binder.context,
                                           std::string{name});
    auto bound = arg_binder.Bind(child);
    if (bound->HasParameter() || !bound->IsScalar()) {
      return std::nullopt;
    }
    auto value =
      duckdb::ExpressionExecutor::EvaluateScalar(binder.context, *bound, true);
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
  out.fixed_columns = row_ids.fixed_columns;
  out.args = std::move(args);
  out.named_params = std::move(named_params);
  out.is_glob =
    duckdb::FileSystem::HasGlob(out.args[0].GetValue<std::string>());
  out.projection_columns = std::move(body.projection_columns);
  out.column_kinds = std::move(body.column_kinds);
  out.column_casts = std::move(body.column_casts);
  out.column_aliases = body.source.column_name_alias;
  out.pk_spec =
    out.is_glob ? GlobPkSpec(row_ids.single_pk_spec) : row_ids.single_pk_spec;
  out.supports_filters = row_ids.supports_filters;
  out.supports_delta = IsGlobPK(out.pk_spec) &&
                       !out.named_params.contains("union_by_name") &&
                       !body.has_limit;
  return out;
}

}  // namespace

std::optional<ViewFastPath> ResolveViewFastPath(
  duckdb::ClientContext& context, duckdb::Catalog& view_catalog,
  const duckdb::CreateViewInfo& view, bool as_owner,
  std::span<const std::string> key_columns) {
  auto binder = duckdb::Binder::CreateBinder(context);
  binder->SetBodySearchPath(view_catalog, view.GetQualifiedName().Schema(),
                            as_owner);
  auto body = GetViewBody(*binder, view);
  if (!body) {
    return std::nullopt;
  }
  if (body->source.type == duckdb::TableReferenceType::BASE_TABLE) {
    return ResolveTableSource(*binder, std::move(*body), key_columns);
  }
  if (body->source.type == duckdb::TableReferenceType::TABLE_FUNCTION) {
    return ResolveFunctionSource(*binder, std::move(*body));
  }
  return std::nullopt;
}

std::vector<duckdb::Identifier> ViewFastPath::SourceNames(
  const std::vector<duckdb::Identifier>& names) const {
  auto source_names = duckdb::BindContext::AliasColumnNames(
    duckdb::Identifier{function_name}, names, column_aliases);
  duckdb::QueryResult::DeduplicateColumns(source_names);
  return source_names;
}

duckdb::LogicalType ViewFastPath::GeneratedPkType() const {
  switch (pk_spec) {
    case PkSpec::FileIndexPlusRowNumber:
    case PkSpec::FileIndexPlusOffset:
      return FileIndexRowNumberStructType();
    case PkSpec::FileRowNumber:
    case PkSpec::FileOffset:
      return duckdb::LogicalType::BIGINT;
    case PkSpec::ExternalPostgresCtid:
      return irs::pg::CTID();
    case PkSpec::ExternalColumnKey:
      return ExternalKeyStructType(key_columns);
  }
  SDB_UNREACHABLE();
}

std::vector<duckdb::column_t> BackfillPkVirtualColumns(const ViewFastPath& fp) {
  switch (fp.pk_spec) {
    // Postgres ctid: the key is the virtual rowid, not a real column.
    case PkSpec::ExternalPostgresCtid:
      return {duckdb::COLUMN_IDENTIFIER_ROW_ID};
    // Project the key columns in resolution order: the sink packs them into one
    // struct in that order, and the re-fetch matches on it positionally.
    case PkSpec::ExternalColumnKey: {
      std::vector<duckdb::column_t> columns;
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

void EnableIcebergSort(duckdb::FunctionData* bind_data) noexcept {
  auto* multi_bd = dynamic_cast<duckdb::MultiFileBindData*>(bind_data);
  if (!multi_bd) {
    return;
  }
  if (auto* iceberg_list = dynamic_cast<duckdb::IcebergMultiFileList*>(
        multi_bd->file_list.get())) {
    iceberg_list->GetScanPlanner().SortFilesByPath();
  }
}

namespace {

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

duckdb::EntryLookupInfo LookupOf(const CatalogTableRef& table) {
  return {duckdb::CatalogType::TABLE_ENTRY,
          duckdb::QualifiedName(duckdb::Identifier{table.catalog},
                                duckdb::Identifier{table.schema},
                                duckdb::Identifier{table.table}),
          table.at_clause.get(), duckdb::QueryErrorContext{}};
}

duckdb::TableCatalogEntry& FindCatalogTable(
  duckdb::ClientContext& context, const duckdb::EntryLookupInfo& lookup) {
  SDB_IF_FAILURE("view_index_source_lookup") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  return duckdb::Catalog::GetEntry(duckdb::NoCheck, context, lookup)
    .Cast<duckdb::TableCatalogEntry>();
}

std::unique_ptr<duckdb::LogicalGet> BindCatalogSource(
  duckdb::ClientContext& context, const ViewFastPath& fp) {
  const auto lookup = LookupOf(*fp.catalog_ref);
  return BindTableScan(context, FindCatalogTable(context, lookup), lookup);
}

struct ReaderCall {
  duckdb::BoundTableFunction function;
  std::vector<duckdb::Value> parameters;
  duckdb::named_argument_map_t named_parameters;
};

ReaderCall BindReaderCall(duckdb::ClientContext& context,
                          const ViewFastPath& fp) {
  SDB_ASSERT(!fp.args.empty());
  auto& reader =
    duckdb::Catalog::GetBuiltinEntry<duckdb::TableFunctionCatalogEntry>(
      context, duckdb::Identifier{fp.function_name});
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
  duckdb::ErrorData error;
  const auto index =
    function_binder.BindFunction(reader.name, reader.functions, positional,
                                 named, parameters, named_parameters, error);
  if (!index.IsValid()) {
    error.Throw();
  }
  duckdb::BoundTableFunction function{
    reader.functions.GetFunctionByOffset(index.GetIndex())};
  function.SetCallArguments(parameters, named_parameters);
  return {.function = std::move(function),
          .parameters = std::move(parameters),
          .named_parameters = std::move(named_parameters)};
}

std::unique_ptr<duckdb::LogicalGet> BindReaderSource(
  duckdb::ClientContext& context, const ViewFastPath& fp, ReaderCall call,
  std::shared_ptr<duckdb::MultiFileList> files) {
  auto& [function, parameters, named_parameters] = call;
  std::vector<duckdb::LogicalType> input_table_types;
  std::vector<duckdb::Identifier> input_table_names;
  duckdb::TableFunctionRef ref;
  duckdb::TableFunctionBindInput input(
    parameters, named_parameters, input_table_types, input_table_names,
    function.function_info.get(), nullptr, function, ref);
  input.add_generated_columns = !files || !fp.NamesReaderColumns();
  input.file_list = std::move(files);
  std::vector<duckdb::LogicalType> types;
  std::vector<duckdb::Identifier> names;
  auto bind_data = function.bind(context, input, types, names);
  return MakeSourceGet(context, std::move(function), std::move(bind_data),
                       std::move(types), std::move(names));
}

}  // namespace

std::unique_ptr<duckdb::LogicalGet> BindTableScan(
  duckdb::ClientContext& context, duckdb::TableCatalogEntry& table,
  const duckdb::EntryLookupInfo& lookup) {
  std::unique_ptr<duckdb::FunctionData> bind_data;
  auto function = table.GetScanFunction(context, bind_data, lookup);
  std::vector<duckdb::LogicalType> types;
  std::vector<duckdb::Identifier> names;
  types.reserve(table.GetColumns().LogicalColumnCount());
  names.reserve(table.GetColumns().LogicalColumnCount());
  for (const auto& column : table.GetColumns().Logical()) {
    types.push_back(column.Type());
    names.push_back(column.Name());
  }
  return MakeSourceGet(context, duckdb::BoundTableFunction{function},
                       std::move(bind_data), std::move(types),
                       std::move(names));
}

std::unique_ptr<duckdb::LogicalGet> BindFastPathSource(
  duckdb::ClientContext& context, const ViewFastPath& fp,
  std::shared_ptr<duckdb::MultiFileList> files) {
  auto get = fp.catalog_ref
               ? BindCatalogSource(context, fp)
               : BindReaderSource(context, fp, BindReaderCall(context, fp),
                                  std::move(files));
  if (fp.ReadsIceberg()) {
    EnableIcebergSort(get->bind_data.get());
  }
  return get;
}

std::unique_ptr<duckdb::LogicalGet> BindIcebergFiles(
  duckdb::ClientContext& context, ViewFastPath fp,
  std::shared_ptr<duckdb::MultiFileList> files,
  std::shared_ptr<IcebergFilesInfo> info) {
  if (fp.catalog_ref) {
    FindCatalogTable(context, LookupOf(*fp.catalog_ref))
      .Cast<duckdb::IcebergTableSchemaVersion>()
      .PrepareIcebergScanFromEntry(context);
    fp.args = {duckdb::Value{files->GetFirstFile().path}};
  }
  auto call = BindReaderCall(context, fp);
  call.function.function_info = std::move(info);
  call.function.get_multi_file_reader = IcebergFilesReader::Create;
  call.function.get_virtual_columns = nullptr;
  return BindReaderSource(context, fp, std::move(call), std::move(files));
}

duckdb::MultiFileOptions ReaderFileOptions(duckdb::ClientContext& context,
                                           const ViewFastPath& fp) {
  duckdb::MultiFileOptions options;
  if (!fp.catalog_ref) {
    duckdb::MultiFileReader reader;
    for (const auto& [name, value] :
         BindReaderCall(context, fp).named_parameters) {
      reader.ParseOption(name, value, options, context);
    }
  }
  if (fp.ReadsIceberg()) {
    options.auto_detect_hive_partitioning = false;
    options.hive_partitioning = false;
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
    case PkSpec::ExternalPostgresCtid:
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
