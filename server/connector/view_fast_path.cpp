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
#include <ranges>

#include "iresearch/iceberg/planning/iceberg_multi_file_list.hpp"
#include "iresearch/postgres/storage/postgres_schema_entry.hpp"
#include "iresearch/postgres/storage/postgres_table_entry.hpp"
#include "iresearch/postgres/storage/postgres_table_set.hpp"
#include "iresearch/postgres/storage/postgres_transaction.hpp"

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

std::vector<ExternalKeyColumn> PrimaryKeyColumns(
  const duckdb::TableCatalogEntry& table,
  const duckdb::TableCatalogEntry& defined) {
  const auto pk = defined.GetPrimaryKey();
  if (!pk) {
    return {};
  }
  return FindKeyColumns(table,
                        pk->Cast<duckdb::UniqueConstraint>().GetColumnNames());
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
  std::vector<bool> casts;
  bool all_columns = false;
  bool has_limit = false;
};

std::optional<ViewBody> GetViewBody(const duckdb::CreateViewInfo& view) {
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
  // DISTINCT would collapse base rows -- we'd lose dedupe at materialisation.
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
  std::vector<bool> casts;
  bool all_columns = false;
  if (select_node.select_list.size() == 1 &&
      select_node.select_list[0]->GetExpressionClass() ==
        duckdb::ExpressionClass::STAR) {
    const auto& star =
      select_node.select_list[0]->Cast<duckdb::StarExpression>();
    all_columns = star.ExcludeList().empty() && !star.Expression();
    if (star.RenameList().empty() && star.GetAlias().empty() &&
        select_node.from_table->column_name_alias.empty()) {
      absl::c_transform(
        view.names, std::back_inserter(projection_columns),
        [](const auto& name) { return name.GetIdentifierName(); });
    }
    if (!star.ReplaceList().empty()) {
      absl::c_transform(
        view.names, std::back_inserter(casts),
        [&](const auto& name) { return star.ReplaceList().contains(name); });
    }
  } else {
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
      casts.push_back(cur != item.get());
    }
  }
  return ViewBody{.source = *select_node.from_table,
                  .projection_columns = std::move(projection_columns),
                  .casts = std::move(casts),
                  .all_columns = all_columns,
                  .has_limit = has_limit};
}

bool FollowTable(const duckdb::ColumnList& table,
                 duckdb::CreateViewInfo& view) {
  const auto& select_node = view.query->node->Cast<duckdb::SelectNode>();
  const auto& selected = *select_node.select_list[0];
  if (selected.GetExpressionClass() != duckdb::ExpressionClass::STAR) {
    return false;
  }
  const auto& star = selected.Cast<duckdb::StarExpression>();
  const auto& pattern = star.GetAlias().GetIdentifierName();
  if (!pattern.empty() && (star.Expression() || !star.ReplaceList().empty())) {
    return false;
  }
  const auto& source = select_node.from_table->Cast<duckdb::BaseTableRef>();
  const auto& source_name =
    source.alias.empty() ? source.Table() : source.alias;
  if (!star.RelationName().empty() && star.RelationName() != source_name) {
    return false;
  }
  std::vector<duckdb::Identifier> names;
  names.reserve(table.LogicalColumnCount());
  for (const auto& column : table.Logical()) {
    names.push_back(column.Name());
  }
  names = duckdb::BindContext::AliasColumnNames(source_name, names,
                                                source.column_name_alias);
  duckdb::identifier_set_t picked;
  if (star.Expression()) {
    picked.insert(view.names.begin(), view.names.end());
  }
  std::erase_if(names, [&](const auto& name) {
    return star.ExcludeList().contains(name) ||
           (star.Expression() && !picked.contains(name));
  });
  for (auto& name : names) {
    if (!pattern.empty()) {
      name = duckdb::Identifier{duckdb::Binder::ReplaceColumnsAlias(
        pattern, name.GetIdentifierName(), nullptr)};
      continue;
    }
    const auto renamed = star.RenameList().find(name);
    if (renamed != star.RenameList().end()) {
      name = renamed->second;
    }
  }
  duckdb::QueryResult::DeduplicateColumns(names);
  if (names == view.names || names.size() < view.aliases.size()) {
    return false;
  }
  std::vector<duckdb::LogicalType> types(names.size());
  if (!star.ReplaceList().empty()) {
    for (size_t i = 0; i < names.size(); ++i) {
      const auto kept = absl::c_find(view.names, names[i]);
      if (kept != view.names.end()) {
        types[i] = view.types[kept - view.names.begin()];
      }
    }
  }
  view.names = std::move(names);
  view.types = std::move(types);
  return true;
}

std::vector<duckdb::LogicalType> CurrentTypes(
  const duckdb::ColumnList& source, const duckdb::CreateViewInfo& view,
  std::span<const std::string> source_names, const std::vector<bool>& casts) {
  auto types = view.types;
  for (size_t i = 0; i < types.size(); ++i) {
    if (!casts.empty() && casts[i]) {
      continue;
    }
    if (source_names.empty()) {
      if (i < source.LogicalColumnCount()) {
        types[i] = source.GetColumn(duckdb::LogicalIndex{i}).GetType();
      }
      continue;
    }
    const duckdb::Identifier name{source_names[i]};
    if (source.ColumnExists(name)) {
      types[i] = source.GetColumn(name).GetType();
    }
  }
  return types;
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
  out.casts = std::move(body.casts);
  return out;
}

ViewFastPath IcebergFastPath(ViewFastPath out, const ViewBody& body) {
  if (body.all_columns) {
    out.projection_columns.clear();
  }
  out.function_name = kIcebergScan;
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
  std::span<const std::string> key_columns,
  const duckdb::LogicalType& stored_key) {
  const bool postgres = table.ParentCatalog().GetCatalogType() == "postgres";
  const bool unique_ctid =
    postgres && table.Cast<duckdb::PostgresTableEntry>().unique_ctid;
  if (unique_ctid && stored_key == irs::pg::TID()) {
    out.pk_spec = PkSpec::ExternalPostgresCtid;
    return out;
  }
  if (stored_key.id() == duckdb::LogicalTypeId::STRUCT) {
    auto keys = FindKeyColumns(
      table, std::views::keys(duckdb::StructType::GetChildTypes(stored_key)));
    if (!keys.empty() && ExternalKeyStructType(keys) == stored_key) {
      return ExternalColumnKeyFastPath(std::move(out), std::move(keys));
    }
  }
  if (!key_columns.empty()) {
    // WITH (key_columns = '...') takes precedence over the connector default.
    // Unknown column -> no fast path.
    return ExternalColumnKeyFastPath(std::move(out),
                                     FindKeyColumns(table, key_columns));
  }
  out.key_columns = PrimaryKeyColumns(table, table);
  if (!postgres && out.key_columns.empty()) {
    return std::nullopt;
  }
  out.pk_spec = unique_ctid && out.key_columns.empty()
                  ? PkSpec::ExternalPostgresCtid
                  : PkSpec::ExternalColumnKey;
  return out;
}

std::optional<ViewFastPath> ResolveTableSource(
  duckdb::Binder& binder, duckdb::CreateViewInfo& view, ViewBody body,
  std::span<const std::string> key_columns,
  const duckdb::LogicalType& stored_key) {
  auto& retriever = binder.EntryRetriever();
  auto name = body.source.Cast<duckdb::BaseTableRef>().GetQualifiedName();
  duckdb::Binder::BindSchemaOrCatalog(binder.context, name);
  if (!name.Catalog().empty() && !name.Schema().empty()) {
    auto catalog = duckdb::Catalog::GetCatalogEntry(retriever, name.Catalog());
    if (catalog && catalog->GetCatalogType() == "iceberg") {
      return IcebergFastPath(
        CatalogFastPath(*catalog, name.Schema(), name.Name(), body), body);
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
  const auto cat_type = catalog.GetCatalogType();
  const bool attached = cat_type == "postgres" || cat_type == "clickhouse";
  if (attached && FollowTable(table.GetColumns(), view)) {
    return ResolveTableSource(binder, view, *GetViewBody(view), key_columns,
                              stored_key);
  }
  auto out = CatalogFastPath(catalog, table.ParentSchema(binder.context).name,
                             table.name, body);
  if (cat_type == "iceberg") {
    return IcebergFastPath(std::move(out), body);
  }
  if (attached) {
    view.types =
      CurrentTypes(table.GetColumns(), view, out.projection_columns, out.casts);
    return ExternalFastPath(table, std::move(out), key_columns, stored_key);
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
  out.args = std::move(args);
  out.named_params = std::move(named_params);
  out.is_glob =
    duckdb::FileSystem::HasGlob(out.args[0].GetValue<std::string>());
  if (!body.all_columns || name != kIcebergScan) {
    out.projection_columns = std::move(body.projection_columns);
  }
  out.casts = std::move(body.casts);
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
  duckdb::CreateViewInfo& view, bool as_owner,
  std::span<const std::string> key_columns,
  const duckdb::LogicalType& stored_key) {
  auto body = GetViewBody(view);
  if (!body) {
    return std::nullopt;
  }
  auto binder = duckdb::Binder::CreateBinder(context);
  binder->SetBodySearchPath(view_catalog, view.GetQualifiedName().Schema(),
                            as_owner);
  if (body->source.type == duckdb::TableReferenceType::BASE_TABLE) {
    return ResolveTableSource(*binder, view, std::move(*body), key_columns,
                              stored_key);
  }
  if (body->source.type == duckdb::TableReferenceType::TABLE_FUNCTION) {
    return ResolveFunctionSource(*binder, std::move(*body));
  }
  return std::nullopt;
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
      return irs::pg::TID();
    case PkSpec::ExternalColumnKey:
      return ExternalKeyStructType(key_columns);
  }
  SDB_UNREACHABLE();
}

void ViewFastPath::RequireKey() const {
  if (pk_spec != PkSpec::ExternalColumnKey || !key_columns.empty()) {
    return;
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
    ERR_MSG("\"", catalog_ref->table,
            "\" has no known primary key to find its rows by"),
    ERR_DETAIL("The ctid identifies a row only in a table without partitions "
               "and child tables."),
    ERR_HINT("Name the columns of a unique key in CREATE INDEX ... WITH "
             "(key_columns = '...')."));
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

duckdb::TableCatalogEntry& FindCatalogTable(duckdb::ClientContext& context,
                                            const CatalogTableRef& table) {
  return duckdb::Catalog::GetEntry(
           context, duckdb::CatalogType::TABLE_ENTRY,
           duckdb::QualifiedName(duckdb::Identifier{table.catalog},
                                 duckdb::Identifier{table.schema},
                                 duckdb::Identifier{table.table}))
    .Cast<duckdb::TableCatalogEntry>();
}

std::unique_ptr<duckdb::LogicalGet> BindCatalogSource(
  duckdb::ClientContext& context, const ViewFastPath& fp) {
  SDB_IF_FAILURE("view_index_source_lookup") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  auto& entry = FindCatalogTable(context, *fp.catalog_ref);
  std::optional<duckdb::BoundAtClause> at_clause;
  if (fp.pinned_iceberg_snapshot_id != 0) {
    at_clause.emplace("version",
                      duckdb::Value::BIGINT(fp.pinned_iceberg_snapshot_id));
  }
  return BindTableScan(
    context, entry,
    duckdb::EntryLookupInfo{
      duckdb::CatalogType::TABLE_ENTRY,
      duckdb::QualifiedName(duckdb::Identifier{fp.catalog_ref->table}),
      at_clause ? &*at_clause : nullptr, duckdb::QueryErrorContext{}});
}

std::unique_ptr<duckdb::LogicalGet> BindReaderSource(
  duckdb::ClientContext& context, const ViewFastPath& fp) {
  SDB_ASSERT(!fp.args.empty());
  auto& reader =
    duckdb::Catalog::GetBuiltinEntry<duckdb::TableFunctionCatalogEntry>(
      context, duckdb::Identifier{fp.function_name});
  const bool pin_snapshot =
    fp.pinned_iceberg_snapshot_id != 0 && fp.function_name == "iceberg_scan";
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
      std::make_unique<duckdb::BoundConstantExpression>(duckdb::Value::UBIGINT(
        static_cast<uint64_t>(fp.pinned_iceberg_snapshot_id))));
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

void ViewFastPath::ReadKey(duckdb::ClientContext& context) {
  auto& table = FindCatalogTable(context, *catalog_ref);
  auto& catalog = table.ParentCatalog();
  if (catalog.GetCatalogType() != "postgres") {
    return;
  }
  auto& schema =
    table.ParentSchema(context).Cast<duckdb::PostgresSchemaEntry>();
  const auto info = duckdb::PostgresTableSet::GetTableInfo(
    duckdb::PostgresTransaction::Get(context, catalog), schema,
    catalog_ref->table);
  if (!info) {
    return;
  }
  const duckdb::PostgresTableEntry current{catalog, schema, *info};
  key_columns = PrimaryKeyColumns(table, current);
  pk_spec = current.unique_ctid && key_columns.empty()
              ? PkSpec::ExternalPostgresCtid
              : PkSpec::ExternalColumnKey;
}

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
  duckdb::ClientContext& context, const ViewFastPath& fp) {
  auto get = fp.catalog_ref ? BindCatalogSource(context, fp)
                            : BindReaderSource(context, fp);
  if (fp.function_name == "iceberg_scan") {
    EnableIcebergSort(get->bind_data.get());
  }
  return get;
}

std::string FormatLookupLabel(const ViewFastPath& fp) {
  if (fp.function_name == "iceberg_scan") {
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
