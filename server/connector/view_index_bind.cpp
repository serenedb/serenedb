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

#include "connector/view_index_bind.h"

#include <absl/algorithm/container.h>

#include <duckdb/common/fault_points.hpp>
#include <duckdb/common/multi_file/multi_file_reader.hpp>
#include <duckdb/common/multi_file/multi_file_states.hpp>
#include <duckdb/execution/index/index_type_set.hpp>
#include <duckdb/parser/parsed_data/create_view_info.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression_binder/index_binder.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/logical_operator_visitor.hpp>
#include <duckdb/planner/operator/logical_create_index.hpp>
#include <duckdb/planner/operator/logical_empty_result.hpp>
#include <duckdb/planner/operator/logical_filter.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

#include "catalog/entry/inverted_index.h"
#include "connector/duckdb_physical_create_index.h"
#include "connector/duckdb_reindex_function.h"
#include "connector/file_manifest.h"
#include "connector/inverted_index_bind.h"
#include "connector/view_fast_path.h"
#include "pg/connection_context.h"
#include "pg/types/logical.h"
#include "query/config_variable_names.h"
#include "search/store.h"

namespace sdb::connector {
namespace {

duckdb::unique_ptr<SereneDBCreateIndexInfo> TakeInfo(
  duckdb::CreateStatement& stmt) {
  auto info =
    duckdb::unique_ptr_cast<duckdb::CreateInfo, duckdb::CreateIndexInfo>(
      std::move(stmt.info));
  if (dynamic_cast<SereneDBCreateIndexInfo*>(info.get())) {
    return duckdb::unique_ptr_cast<duckdb::CreateIndexInfo,
                                   SereneDBCreateIndexInfo>(std::move(info));
  }
  return duckdb::make_uniq<SereneDBCreateIndexInfo>(std::move(*info));
}

duckdb::LogicalGet& LeafScan(duckdb::LogicalOperator& op) {
  auto* current = &op;
  while (current->type != duckdb::LogicalOperatorType::LOGICAL_GET) {
    SDB_ASSERT(current->children.size() == 1);
    current = current->children[0].get();
  }
  return current->Cast<duckdb::LogicalGet>();
}

duckdb::ProjectionIndex LeafSlot(duckdb::LogicalGet& leaf,
                                 duckdb::column_t column) {
  const auto& ids = leaf.GetColumnIds();
  for (duckdb::idx_t i = 0; i < ids.size(); ++i) {
    if (ids[i] == duckdb::ColumnIndex(column)) {
      return duckdb::ProjectionIndex(i);
    }
  }
  return leaf.AddColumnId(column);
}

const duckdb::LogicalType& ColumnType(duckdb::LogicalGet& leaf,
                                      duckdb::ProjectionIndex slot) {
  const auto& column = leaf.GetColumnIds()[slot];
  if (column.IsVirtualColumn() &&
      column.GetPrimaryIndex() ==
        duckdb::MultiFileReader::COLUMN_IDENTIFIER_FILE_INDEX &&
      !leaf.virtual_columns.contains(column.GetPrimaryIndex())) {
    leaf.virtual_columns.emplace(
      column.GetPrimaryIndex(),
      duckdb::TableColumn("file_index", duckdb::LogicalType::UBIGINT));
  }
  return leaf.GetColumnType(column);
}

bool Consistent(duckdb::LogicalOperator& op) {
  bool consistent = true;
  duckdb::LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](duckdb::unique_ptr<duckdb::Expression>* expression) {
      consistent = consistent && !duckdb::ChangesBetweenQueries(
                                   (*expression)->GetStability());
    });
  return consistent && absl::c_all_of(op.children, [](const auto& child) {
           return Consistent(*child);
         });
}

duckdb::ColumnBinding CarryUp(duckdb::LogicalOperator& op,
                              duckdb::ColumnBinding binding,
                              const duckdb::LogicalType& type) {
  if (op.type == duckdb::LogicalOperatorType::LOGICAL_GET) {
    return binding;
  }
  SDB_ASSERT(op.children.size() == 1);
  auto below = CarryUp(*op.children[0], binding, type);
  if (op.type != duckdb::LogicalOperatorType::LOGICAL_PROJECTION) {
    return below;
  }
  auto& projection = op.Cast<duckdb::LogicalProjection>();
  projection.expressions.emplace_back(
    duckdb::make_uniq<duckdb::BoundColumnRefExpression>(type, below));
  return {projection.table_index,
          duckdb::ProjectionIndex(projection.expressions.size() - 1)};
}

}  // namespace

bool IndexNameTaken(duckdb::ClientContext& context,
                    const duckdb::CreateIndexInfo& info,
                    duckdb::CatalogEntry& relation) {
  if (info.on_conflict != duckdb::OnCreateConflict::IGNORE_ON_CONFLICT) {
    return false;
  }
  auto& schema = relation.ParentSchema(context);
  return schema.GetNameHolder(schema.GetCatalogTransaction(context),
                              duckdb::CatalogType::INDEX_ENTRY,
                              info.GetIndexName()) != nullptr;
}

duckdb::unique_ptr<duckdb::LogicalOperator> BindCreateIndexOnView(
  duckdb::Binder& binder, duckdb::CreateStatement& stmt,
  duckdb::ViewCatalogEntry& view,
  duckdb::unique_ptr<duckdb::LogicalOperator> plan) {
  auto& context = binder.context;
  auto info = TakeInfo(stmt);
  const bool taken = IndexNameTaken(context, *info, view);
  if (info->index_type != catalog::kInvertedIndexTypeName) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("plain indexes on views are not supported; use an "
                            "inverted index instead"));
  }
  bool checked = info->source_index.empty() || view.immutable_indexes;
  SDB_IF_FAILURE("view_index_definition_unchecked") { checked = false; }
  const auto calls = binder.GetStatementProperties().function_stability;
  if (checked &&
      (duckdb::ChangesBetweenQueries(calls) || !Consistent(*plan))) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
      ERR_MSG("functions in the definition of an indexed view must be marked "
              "IMMUTABLE"),
      ERR_DETAIL("View \"", view.name.GetIdentifierName(),
                 "\" calls a function whose result depends on the session or "
                 "the query, so its index would hold one reader's rows."));
  }

  auto view_info = view.GetInfo();
  auto& view_base = view_info->Cast<duckdb::CreateViewInfo>();
  const auto fp = ResolveViewFastPath(context, view.ParentCatalog(), view_base,
                                      view.BindsAsOwner(),
                                      catalog::ParseKeyColumns(info->options));
  duckdb::optional_ptr<duckdb::LogicalGet> leaf;
  std::vector<duckdb::unique_ptr<duckdb::Expression>> pk_refs;
  std::optional<std::pair<size_t, duckdb::ProjectionIndex>> file_index;
  if (fp) {
    leaf = &LeafScan(*plan);
    EnableIcebergSort(leaf->bind_data);
    const auto vcols = BackfillPkVirtualColumns(*fp);
    pk_refs.reserve(vcols.size());
    for (size_t i = 0; i < vcols.size(); ++i) {
      const auto slot = LeafSlot(*leaf, vcols[i]);
      if (fp->pk_spec == PkSpec::ExternalPostgresCtid) {
        leaf->virtual_columns.insert_or_assign(
          vcols[i], duckdb::TableColumn("rowid", pg::CTID()));
      }
      const auto& type = ColumnType(*leaf, slot);
      pk_refs.emplace_back(duckdb::make_uniq<duckdb::BoundColumnRefExpression>(
        type,
        CarryUp(*plan, duckdb::ColumnBinding(leaf->table_index, slot), type)));
      if (vcols[i] == duckdb::MultiFileReader::COLUMN_IDENTIFIER_FILE_INDEX) {
        file_index.emplace(i, slot);
      }
    }
    if (!taken && !info->manifest && IsFilePkSpec(fp->pk_spec)) {
      info->manifest = std::make_shared<search::FileManifest>(CaptureManifest(
        context, leaf->bind_data->Cast<duckdb::MultiFileBindData>()));
    }
    if (info->generated_pk_type.id() == duckdb::LogicalTypeId::INVALID) {
      info->generated_pk_type = fp->GeneratedPkType();
    }
  }

  const auto kept_index = binder.GenerateTableIndex();
  duckdb::vector<duckdb::ColumnIndex> kept;
  auto kept_binder = duckdb::Binder::CreateBinder(context, &binder);
  kept_binder->bind_context.AddTableFunction(
    kept_index, view.name, view_base.names, view_base.types, kept, nullptr,
    duckdb::virtual_column_map_t{});

  auto& dependencies = info->dependencies;
  auto& catalog = view.ParentCatalog();
  duckdb::catalog_entry_callback_t lookup_callback =
    [&dependencies, &catalog](duckdb::CatalogEntry& entry) {
      if (&catalog == &entry.ParentCatalog()) {
        dependencies.AddDependency(entry);
      }
    };
  duckdb::IndexBinder index_binder(*kept_binder, context);
  index_binder.SetCatalogLookupCallback(lookup_callback);
  duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> expressions;
  expressions.reserve(info->expressions.size());
  for (auto& expr : info->expressions) {
    expressions.emplace_back(index_binder.BindKey(expr));
  }
  duckdb::unique_ptr<duckdb::Expression> bound_where;
  if (info->where_clause) {
    duckdb::IndexBinder where_binder(*kept_binder, context);
    where_binder.target_type = duckdb::LogicalType::BOOLEAN;
    where_binder.SetCatalogLookupCallback(lookup_callback);
    auto where_copy = info->where_clause->Copy();
    bound_where = checked ? where_binder.BindKey(where_copy)
                          : where_binder.Bind(where_copy);
  }

  const auto top = plan->GetColumnBindings();
  duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> select_list;
  select_list.reserve(kept.size() + pk_refs.size());
  for (const auto& column : kept) {
    const auto position = column.GetPrimaryIndex();
    info->column_ids.emplace_back(position);
    info->scan_types.emplace_back(view_base.types[position]);
    select_list.emplace_back(
      duckdb::make_uniq<duckdb::BoundColumnRefExpression>(
        view_base.types[position], top[position]));
  }
  for (auto& ref : pk_refs) {
    select_list.emplace_back(std::move(ref));
  }
  info->scan_types.emplace_back(duckdb::LogicalType::ROW_TYPE);
  info->names = view_base.names;
  auto qualification =
    view.ParentSchemaPath(view.ParentCatalog().GetCatalogTransaction(context));
  qualification.insert(qualification.begin(), view.ParentCatalog().GetName());
  info->SetQualifiedName(
    info->GetQualifiedName().WithQualification(std::move(qualification)));

  auto projection = duckdb::make_uniq<duckdb::LogicalProjection>(
    kept_index, std::move(select_list));
  projection->AddChild(std::move(plan));
  if (info->Pass() == SereneDBCreateIndexInfo::ReindexPass::Delta) {
    SDB_ASSERT(leaf && file_index);
    NarrowScanToDelta(*leaf, *info, file_index->second);
    AddDeltaFileBase(binder, *projection,
                     duckdb::ProjectionIndex(kept.size() + file_index->first),
                     info->delta_file_base);
  }
  duckdb::unique_ptr<duckdb::LogicalOperator> input = std::move(projection);
  if (bound_where) {
    auto filter =
      duckdb::make_uniq<duckdb::LogicalFilter>(std::move(bound_where));
    filter->AddChild(std::move(input));
    input = std::move(filter);
  }

  for (auto& expr : expressions) {
    duckdb::ExpressionIterator::VisitExpressionMutable<
      duckdb::BoundColumnRefExpression>(
      expr, [](duckdb::BoundColumnRefExpression& ref,
               duckdb::unique_ptr<duckdb::Expression>& child) {
        child = ref.WithBinding(
          {duckdb::TableIndex{0}, ref.Binding().column_index});
      });
  }

  auto result = duckdb::make_uniq<duckdb::LogicalCreateIndex>(
    std::move(info), std::move(expressions), view, nullptr);
  result->children.emplace_back(std::move(input));
  return std::move(result);
}

duckdb::unique_ptr<duckdb::LogicalOperator> BindCreateIndexOnSearchTable(
  duckdb::Binder& binder, duckdb::CreateStatement& stmt,
  catalog::SearchTableEntry& table,
  duckdb::unique_ptr<duckdb::LogicalOperator> plan, bool plain) {
  auto& context = binder.context;
  auto info = TakeInfo(stmt);
  if (info->index_type != catalog::kInvertedIndexTypeName) {
    if (!duckdb::DBConfig::GetConfig(context).GetIndexTypes().FindByName(
          info->index_type)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
        ERR_MSG("access method \"", info->index_type, "\" does not exist"));
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("only inverted indexes are supported on a table"));
  }
  auto& home = table.ParentSchema(context);
  for (size_t i = 0; i < info->expressions.size(); ++i) {
    binder.QualifyUserFunctions(home, *info->expressions[i]);
    binder.QualifyUserFunctions(home, *info->parsed_expressions[i]);
  }
  if (info->where_clause) {
    binder.QualifyUserFunctions(home, *info->where_clause);
  }
  auto& dependencies = info->dependencies;
  auto& catalog = table.ParentCatalog();
  duckdb::catalog_entry_callback_t lookup_callback =
    [&dependencies, &catalog](duckdb::CatalogEntry& entry) {
      if (&catalog == &entry.ParentCatalog()) {
        dependencies.AddDependency(entry);
      } else if (!entry.internal &&
                 (entry.type == duckdb::CatalogType::MACRO_ENTRY ||
                  entry.type == duckdb::CatalogType::TABLE_MACRO_ENTRY)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("cross-database references are not implemented: \"",
                  entry.ParentCatalog().GetName().GetIdentifierName(), ".",
                  entry.ParentSchemaName().GetIdentifierName(), ".",
                  entry.name.GetIdentifierName(), "\""));
      }
    };
  duckdb::IndexBinder index_binder(binder, context, &table, info.get());
  index_binder.SetCatalogLookupCallback(lookup_callback);
  duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> expressions;
  expressions.reserve(info->expressions.size());
  for (auto& expr : info->expressions) {
    expressions.emplace_back(index_binder.BindKey(expr));
  }
  if (plain) {
    info->column_opclasses.resize(expressions.size());
    info->column_opclass_options.resize(expressions.size());
    for (size_t i = 0; i < expressions.size(); ++i) {
      if (info->column_opclasses[i].empty() &&
          !TermDictIndexable(expressions[i]->GetReturnType())) {
        info->column_opclasses[i] = catalog::kPlainKind;
        info->column_opclass_options[i].emplace();
      }
    }
  }
  if (info->where_clause) {
    if (info->constraint_type == duckdb::IndexConstraintType::UNIQUE) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("partial unique indexes are not supported on a table"));
    }
    duckdb::IndexBinder where_binder(binder, context, &table, info.get());
    where_binder.target_type = duckdb::LogicalType::BOOLEAN;
    where_binder.SetCatalogLookupCallback(lookup_callback);
    auto where_copy = info->where_clause->Copy();
    where_binder.BindKey(where_copy);
  }

  auto& get = plan->Cast<duckdb::LogicalGet>();
  for (const auto& column_id : get.GetColumnIds()) {
    const auto position = column_id.GetPrimaryIndex();
    info->column_ids.emplace_back(position);
    info->scan_types.emplace_back(get.returned_types[position]);
  }
  info->scan_types.emplace_back(duckdb::LogicalType::ROW_TYPE);
  info->names = get.names;
  auto qualification = table.ParentSchemaPath(
    table.ParentCatalog().GetCatalogTransaction(context));
  qualification.insert(qualification.begin(), table.ParentCatalog().GetName());
  info->SetQualifiedName(
    info->GetQualifiedName().WithQualification(std::move(qualification)));
  plan = duckdb::make_uniq<duckdb::LogicalEmptyResult>(std::move(plan));
  auto result = duckdb::make_uniq<duckdb::LogicalCreateIndex>(
    std::move(info), std::move(expressions), table, nullptr);
  result->children.emplace_back(std::move(plan));
  return std::move(result);
}

}  // namespace sdb::connector
