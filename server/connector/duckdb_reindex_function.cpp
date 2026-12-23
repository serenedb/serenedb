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

#include "connector/duckdb_reindex_function.h"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/status/statusor.h>
#include <absl/strings/str_cat.h>

#include <functional>
#include <iresearch/catalog/catalog.hpp>
#include <iresearch/catalog/catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/view_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry_retriever.hpp>
#include <iresearch/catalog/catalog_search_path.hpp>
#include <iresearch/catalog/catalog_transaction.hpp>
#include <iresearch/catalog/permissions.hpp>
#include <iresearch/common/error_data.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/multi_file/multi_file_reader.hpp>
#include <iresearch/common/multi_file/multi_file_states.hpp>
#include <iresearch/common/string_util.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/types/timestamp.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/function/function_binder.hpp>
#include <iresearch/function/table_function.hpp>
#include <iresearch/main/attached_database.hpp>
#include <iresearch/main/client_data.hpp>
#include <iresearch/main/config.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/main/database_manager.hpp>
#include <iresearch/main/settings.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/comparison_expression.hpp>
#include <iresearch/parser/expression/conjunction_expression.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/parser/expression/operator_expression.hpp>
#include <iresearch/parser/expression/star_expression.hpp>
#include <iresearch/parser/expression/subquery_expression.hpp>
#include <iresearch/parser/parsed_data/create_index_info.hpp>
#include <iresearch/parser/parsed_data/create_view_info.hpp>
#include <iresearch/parser/parser.hpp>
#include <iresearch/parser/query_node/select_node.hpp>
#include <iresearch/parser/statement/create_statement.hpp>
#include <iresearch/parser/statement/select_statement.hpp>
#include <iresearch/parser/tableref/basetableref.hpp>
#include <iresearch/parser/tableref/column_data_ref.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/expression/bound_cast_expression.hpp>
#include <iresearch/planner/expression/bound_comparison_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <iresearch/planner/expression/bound_operator_expression.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/planner/operator/logical_get.hpp>
#include <iresearch/planner/operator/logical_projection.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/log.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>

#include "catalog/catalog.h"
#include "catalog/cluster.h"
#include "catalog/entry/inverted_index.h"
#include "catalog/entry/role.h"
#include "connector/duckdb_physical_create_index.h"
#include "connector/file_manifest.h"
#include "connector/reindex_removes.h"
#include "connector/view_fast_path.h"
#include "iresearch/iceberg/catalog/rest/catalog_entry/schema/iceberg_schema_entry.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "iresearch/iceberg/catalog/rest/iceberg_catalog.hpp"
#include "iresearch/iceberg/core/deletes/iceberg_equality_delete.hpp"
#include "iresearch/iceberg/planning/iceberg_multi_file_list.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "pg/connection_context.h"
#include "pg/progress_registry.h"
#include "query/config.h"
#include "search/store.h"
#include "search/task.h"
#include "utils/run_history.h"

namespace sdb::connector {
namespace {

[[noreturn]] void ThrowSourceMoved() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                  ERR_MSG("REINDEX delta: the source moved during the pass"));
}

enum class ReindexAction {
  UpToDate,
  Delta,
  Rebuild,
};

std::string ActionName(ReindexAction action) {
  switch (action) {
    case ReindexAction::UpToDate:
      return "up_to_date";
    case ReindexAction::Delta:
      return "delta";
    case ReindexAction::Rebuild:
      return "rebuild";
  }
  return {};
}

struct ReindexOutcome {
  ReindexAction action = ReindexAction::Rebuild;
  int64_t files_added = 0;
  int64_t files_changed = 0;
  int64_t files_removed = 0;
  // changed - rescanned = files refreshed in place (masks / removes).
  int64_t files_rescanned = 0;
};

struct ReindexRun {
  duckdb::idx_t database_oid = 0;
  duckdb::idx_t index_oid = 0;
  duckdb::Identifier catalog;
  duckdb::Identifier schema;
  duckdb::Identifier name;
  bool manual = false;
  duckdb::timestamp_t start;
  duckdb::timestamp_t finish;
  ReindexOutcome outcome;
};

utils::RunHistory<ReindexRun>& ReindexHistory() {
  static auto& history = *new utils::RunHistory<ReindexRun>();
  return history;
}

size_t ReindexHistorySize(duckdb::ClientContext& context) {
  return GetGlobalSetting(duckdb::DBConfig::GetConfig(context),
                          "sdb_reindex_history_size")
    .GetValue<uint64_t>();
}

struct ReindexTarget {
  std::string name;
  std::string database;
  std::vector<duckdb::Identifier> schema_path;
  duckdb::idx_t database_id;
  // Every pass reads the index's configuration and its storage off the entry,
  // which owns both.
  duckdb::optional_ptr<const catalog::InvertedIndexEntry> index;
  std::unique_ptr<duckdb::CreateViewInfo> view_info;
  bool view_as_owner = false;
  std::string relation_name;
  duckdb::idx_t relation_id = 0;
  duckdb::idx_t relation_owner = 0;
};

duckdb::QualifiedName QualifiedIn(const ReindexTarget& target,
                                  duckdb::Identifier name) {
  return duckdb::QualifiedName::FromCatalogSchema(
    duckdb::Identifier{target.database}, target.schema_path, std::move(name));
}

// Resolution plus every REINDEX precondition error.
ReindexTarget ResolveTarget(duckdb::ClientContext& context,
                            const std::string& name,
                            std::vector<duckdb::Identifier> schema_path,
                            const std::string& catalog_p) {
  if (name.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("sdb_reindex requires an index name"));
  }
  ReindexTarget target;
  target.name = name;
  target.database =
    catalog_p.empty()
      ? duckdb::DatabaseManager::GetDefaultDatabase(context).GetIdentifierName()
      : catalog_p;
  auto database = duckdb::Catalog::GetCatalogEntry(
    context, duckdb::Identifier{target.database});
  if (!database) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_CATALOG_NAME),
      ERR_MSG("database \"", target.database, "\" does not exist"));
  }
  target.database_id = database->GetOid();
  target.schema_path = std::move(schema_path);
  auto index_entry = duckdb::CatalogEntryRetriever{context}.GetEntry(
    duckdb::AclMode::NoRights,
    duckdb::EntryLookupInfo{duckdb::CatalogType::INDEX_ENTRY,
                            QualifiedIn(target, duckdb::Identifier{name})},
    duckdb::OnEntryNotFound::RETURN_NULL);
  if (!index_entry || !catalog::IsInvertedIndex(
                        index_entry->Cast<duckdb::IndexCatalogEntry>())) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                    ERR_MSG("index \"", name, "\" does not exist"));
  }
  target.index = &index_entry->Cast<catalog::InvertedIndexEntry>();
  const auto transaction = target.index->catalog.GetCatalogTransaction(context);
  target.schema_path = target.index->ParentSchemaPath(transaction);
  // Views and tables share one catalog set, so the type has to be checked
  // rather than assumed from the lookup that found the entry.
  auto relation = target.index->GetRelation(transaction);
  if (!relation || relation->type != duckdb::CatalogType::VIEW_ENTRY) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("REINDEX is only supported for view-backed inverted indexes"));
  }
  auto& view = relation->Cast<duckdb::ViewCatalogEntry>();
  // PG semantics: REINDEX needs MAINTAIN (same as VACUUM). Enforced here --
  // the passes run on internal connections and reach no other gate.
  const duckdb::StatementNaming index_naming{.noun = "index",
                                             .name = {&target.index->name, 1}};
  duckdb::Check<duckdb::AclMode::Maintain>(context, duckdb::Role(context), view)
    .Require(index_naming);
  target.relation_name = view.name.GetIdentifierName();
  target.relation_id = view.oid;
  target.relation_owner = view.permissions.owner;
  target.view_info =
    irs::utils::downCast<duckdb::CreateViewInfo>(view.GetInfo());
  target.view_as_owner = view.BindsAsOwner();
  return target;
}

// Internal connection impersonating the caller; notices forward to the
// caller on scope exit.
class PassConnection {
 public:
  PassConnection(duckdb::ClientContext& context, ConnectionContext& caller,
                 const ReindexTarget& target)
    : _system{{.user = caller.user(),
               .system_user = caller.SystemUser(),
               .role = caller.GetRoleId(),
               .database = target.database,
               .database_id = target.database_id,
               .backend_pid = caller.GetBackendPid()},
              {.forward_to = &caller}} {
    _system.conn->context->config.user_settings = context.config.user_settings;
  }

  void RunPass(const ReindexTarget& target,
               std::unique_ptr<SereneDBCreateIndexInfo> info) {
    info->index_type = "inverted";
    irs::containers::ReserveMore(info->expressions,
                                 target.index->parsed_expressions.size());
    irs::containers::ReserveMore(info->parsed_expressions,
                                 target.index->parsed_expressions.size());
    for (const auto& key : target.index->parsed_expressions) {
      info->expressions.emplace_back(key->Copy());
      info->parsed_expressions.emplace_back(key->Copy());
    }
    if (const auto predicate = target.index->where_clause.get()) {
      info->where_clause = predicate->Copy();
    }
    info->table = duckdb::Identifier{target.relation_name};
    info->SetQualifiedName(
      QualifiedIn(target, info->GetQualifiedName().Name()));
    auto statement = std::make_unique<duckdb::CreateStatement>();
    statement->info = std::move(info);
    auto result = _system.conn->Query(std::move(statement));
    if (result->HasError()) {
      SDB_DEBUG(SEARCH, "REINDEX pass for index \"", target.name,
                "\" failed: ", result->GetError());
      result->GetErrorObject().Throw();
    }
  }

  std::unique_ptr<duckdb::QueryResult> Query(
    std::unique_ptr<duckdb::SQLStatement> statement) {
    return _system.conn->Query(std::move(statement));
  }

  void Commit(const ReindexTarget& target, std::vector<uint64_t> files,
              std::vector<IcebergObserve::DeleteMask> masks,
              std::vector<std::pair<uint64_t, int64_t>> rows,
              std::shared_ptr<const search::FileManifest> manifest) {
    auto& context = *_system.conn->context;
    context.RunFunctionInTransaction([&] {
      auto& writes =
        catalog::SessionOf(context, target.index->catalog).SearchTxn();
      const auto& store = target.index->Storage();
      writes.RegisterIndex(store, *target.index);
      auto removed =
        ResolveRemoves(writes.PinnedVersion(context, *store), std::move(files),
                       std::move(masks), std::move(rows));
      if (!removed.Empty()) {
        SDB_PARK_ONCE_ON_FAILURE("reindex_delta_removes_resolved");
        writes.AddRemoval(context, store, std::move(removed));
      }
      writes.SetManifest(store, std::move(manifest));
    });
  }

 private:
  SystemConnection _system;
};

bool CollectDeadRows(duckdb::ClientContext& context,
                     ConnectionContext& conn_ctx, const ReindexTarget& target,
                     std::unique_ptr<duckdb::ParsedExpression> condition,
                     std::vector<std::pair<uint64_t, int64_t>>& rows) {
  // Statement object, no SQL text: values travel verbatim.
  auto select = std::make_unique<duckdb::SelectNode>();
  select->select_list.emplace_back(
    std::make_unique<duckdb::ColumnRefExpression>(
      duckdb::Identifier{"file_index"}));
  select->select_list.emplace_back(
    std::make_unique<duckdb::ColumnRefExpression>(
      duckdb::Identifier{"row_number"}));
  auto table = std::make_unique<duckdb::BaseTableRef>();
  table->SetQualifiedName(QualifiedIn(target, duckdb::Identifier{target.name}));
  select->from_table = std::move(table);
  select->where_clause = std::move(condition);
  auto statement = std::make_unique<duckdb::SelectStatement>();
  statement->node = std::move(select);
  PassConnection pass{context, conn_ctx, target};
  auto result = pass.Query(std::move(statement));
  const auto failed = [&](std::string_view error) {
    // The caller demotes to a full rescan either way; without this the reason
    // is invisible, and a road that cannot be planned looks like one that
    // simply had nothing to remove.
    conn_ctx.AddNotice(SQL_ERROR_DATA(
      ERR_CODE(ERRCODE_WARNING),
      ERR_MSG(
        "reindex \"", target.name,
        "\": removing dead rows by key failed, falling back to a rescan: ",
        error)));
    return false;
  };
  if (result->HasError()) {
    return failed(result->GetError());
  }
  for (;;) {
    auto chunk = result->Fetch();
    if (result->HasError()) {
      return failed(result->GetError());
    }
    if (!chunk || chunk->size() == 0) {
      break;
    }
    auto files = chunk->data[0].Values<uint64_t>();
    auto row_numbers = chunk->data[1].Values<int64_t>();
    for (duckdb::idx_t row = 0; row < chunk->size(); ++row) {
      const auto file = files[row];
      const auto row_number = row_numbers[row];
      if (!file.IsValid() || !row_number.IsValid()) {
        continue;
      }
      rows.emplace_back(file.GetValue(), row_number.GetValue());
    }
  }
  return true;
}

// Delete kind 3 -- equality deletes (iceberg): covered files group by
// their applicable-delete set; ALL groups merge into ONE
// `SELECT file_index, row_number FROM <index> WHERE (<rows> AND <files>) OR
// ...`, whose rows the removal resolves.

// A KEEP filter (col != v / col IS NOT NULL) parsed: view output position
// plus the deleted value (NULL value = IS NULL).
struct EqConjunct {
  uint64_t pos;
  duckdb::Value value;
};
using EqRow = std::vector<EqConjunct>;

// One applicable-delete set and the covered files it applies to.
struct EqGroup {
  std::vector<const IcebergObserve::EqCovered*> files;
  std::vector<std::reference_wrapper<const duckdb::IcebergEqualityDeleteFile>>
    deletes;
};

// Deterministic enumeration order makes the pointer sequence a stable key.
std::vector<EqGroup> GroupCoveredFiles(const IcebergObserve& observe) {
  std::vector<EqGroup> groups;
  irs::containers::FlatHashMap<
    std::vector<const duckdb::IcebergEqualityDeleteFile*>, size_t>
    group_of;
  for (const auto& covered : observe.eq_covered) {
    auto task =
      observe.List().GetScanPlanner().GetScanTask(covered.listing_idx);
    if (!task) {
      continue;
    }
    std::erase_if(task->delete_files, [&](const auto& file) {
      return file.content !=
               duckdb::IcebergManifestEntryContentType::EQUALITY_DELETES ||
             !observe.IsNew(file.sequence_number);
    });
    auto delete_files = observe.List().ProcessDeletes(*task).equality_deletes;
    const size_t total_rows = absl::c_accumulate(
      delete_files, size_t{0},
      [](size_t n, auto& df) { return n + df.get().equality_values.size(); });
    if (total_rows == 0) {
      // Seq moved but nothing applies per the spec (delete landed in the
      // same snapshot as the file).
      continue;
    }
    std::vector<const duckdb::IcebergEqualityDeleteFile*> group_key;
    group_key.reserve(delete_files.size());
    for (const auto& df : delete_files) {
      group_key.push_back(&df.get());
    }
    const auto [it, inserted] =
      group_of.emplace(std::move(group_key), groups.size());
    if (inserted) {
      groups.push_back({{}, std::move(delete_files)});
    }
    groups[it->second].files.push_back(&covered);
  }
  return groups;
}

bool KeepsValues(std::span<const ViewCast> casts,
                 const duckdb::LogicalType& source,
                 const duckdb::LogicalType& target) {
  return casts.empty() ||
         (casts.size() == 1 && !casts.front().try_cast &&
          duckdb::BoundCastExpression::CastIsInvertible(source, target));
}

// Empty = no road (a column outside the view output or changed by a cast, or
// no rows). Only IS-NULL-carrying rows are deduplicated: they become an
// OR branch each; NULL-free rows feed an IN semi-join, repeats can't hurt.
std::vector<EqRow> ParseEqRows(
  const std::vector<std::reference_wrapper<
    const duckdb::IcebergEqualityDeleteFile>>& delete_files,
  const IcebergObserve& observe, const ViewFastPath& fast_path,
  const duckdb::CreateViewInfo& view_info) {
  // Field id -> view output position.
  const auto resolve_view_pos =
    [&](int32_t field_id) -> std::optional<uint64_t> {
    const auto& columns = observe.GlobalColumns();
    const auto source = absl::c_find_if(
      columns, [&](const duckdb::MultiFileColumnDefinition& column) {
        return !column.identifier.IsNull() &&
               column.identifier.GetValue<int32_t>() == field_id;
      });
    if (source == columns.end()) {
      return std::nullopt;
    }
    const uint64_t pos = source - columns.begin();
    if (fast_path.projection_columns.empty()) {
      return pos < view_info.types.size() ? std::optional{pos} : std::nullopt;
    }
    const auto& name = pos < fast_path.column_aliases.size()
                         ? fast_path.column_aliases[pos]
                         : source->name;
    for (uint64_t i = 0; i < fast_path.projection_columns.size(); ++i) {
      if (name == fast_path.projection_columns[i] &&
          KeepsValues(fast_path.CastsOf(i), source->type, view_info.types[i])) {
        return i;
      }
    }
    return std::nullopt;
  };
  std::vector<EqRow> rows;
  irs::containers::FlatHashSet<std::string> seen_null_rows;
  std::string row_key;
  for (const auto& delete_file : delete_files) {
    const auto& file = delete_file.get();
    std::vector<uint64_t> positions;
    positions.reserve(file.equality_ids.size());
    for (const auto field_id : file.equality_ids) {
      const auto pos = resolve_view_pos(field_id);
      if (!pos) {
        return {};
      }
      positions.push_back(*pos);
    }
    const auto& values = file.equality_values;
    for (duckdb::idx_t row = 0; row < values.size(); ++row) {
      EqRow parsed;
      parsed.reserve(positions.size());
      bool has_null = false;
      for (size_t column = 0; column < positions.size(); ++column) {
        auto value = values.GetValue(column, row);
        has_null = has_null || value.IsNull();
        parsed.push_back({positions[column], std::move(value)});
      }
      absl::c_sort(parsed, [](const auto& lhs, const auto& rhs) {
        return lhs.pos < rhs.pos;
      });
      if (has_null) {
        row_key.clear();
        for (const auto& conjunct : parsed) {
          absl::StrAppend(&row_key, conjunct.pos,
                          conjunct.value.IsNull()
                            ? "!null"
                            : absl::StrCat("=", conjunct.value.ToString()),
                          ";");
        }
        if (!seen_null_rows.emplace(row_key).second) {
          continue;
        }
      }
      rows.push_back(std::move(parsed));
    }
  }
  return rows;
}

std::unique_ptr<duckdb::ParsedExpression> CombineExprs(
  duckdb::ExpressionType type,
  std::vector<std::unique_ptr<duckdb::ParsedExpression>> exprs) {
  if (exprs.size() == 1) {
    return std::move(exprs[0]);
  }
  return std::make_unique<duckdb::ConjunctionExpression>(type,
                                                         std::move(exprs));
}

// NULL-free rows ride `(cols...) IN (SELECT * FROM <materialized>)` per
// uniform column set -- one ColumnDataCollection (no per-row expression
// nodes), planned as a hash semi-join. IS-NULL rows cannot ride IN (NULL
// never matches) and stay plain OR branches.
std::unique_ptr<duckdb::ParsedExpression> BuildEqWhere(
  const std::vector<EqRow>& rows, const duckdb::CreateViewInfo& view_info) {
  const auto column_ref = [&](uint64_t pos) {
    return std::make_unique<duckdb::ColumnRefExpression>(view_info.names[pos]);
  };
  std::vector<std::unique_ptr<duckdb::ParsedExpression>> branches;
  std::vector<const EqRow*> in_rows;
  in_rows.reserve(rows.size());
  for (const auto& row : rows) {
    if (absl::c_any_of(row, [](const EqConjunct& conjunct) {
          return conjunct.value.IsNull();
        })) {
      std::vector<std::unique_ptr<duckdb::ParsedExpression>> conjuncts;
      conjuncts.reserve(row.size());
      for (const auto& conjunct : row) {
        if (!conjunct.value.IsNull()) {
          conjuncts.push_back(std::make_unique<duckdb::ComparisonExpression>(
            duckdb::ExpressionType::COMPARE_EQUAL, column_ref(conjunct.pos),
            duckdb::ConstantExpression::FromValue(conjunct.value)));
        } else {
          conjuncts.push_back(std::make_unique<duckdb::OperatorExpression>(
            duckdb::ExpressionType::OPERATOR_IS_NULL,
            column_ref(conjunct.pos)));
        }
      }
      branches.push_back(CombineExprs(duckdb::ExpressionType::CONJUNCTION_AND,
                                      std::move(conjuncts)));
      continue;
    }
    in_rows.push_back(&row);
  }
  // A row's column set IS its position sequence: stable-sort brings equal
  // sets together, every consecutive run becomes one IN branch.
  const auto pos_less = [](const EqConjunct& lhs, const EqConjunct& rhs) {
    return lhs.pos < rhs.pos;
  };
  const auto same_columns = [](const EqRow& lhs, const EqRow& rhs) {
    return absl::c_equal(
      lhs, rhs,
      [](const EqConjunct& l, const EqConjunct& r) { return l.pos == r.pos; });
  };
  absl::c_stable_sort(in_rows, [&](const EqRow* lhs, const EqRow* rhs) {
    return absl::c_lexicographical_compare(*lhs, *rhs, pos_less);
  });
  for (size_t begin = 0; begin < in_rows.size();) {
    const auto& head = *in_rows[begin];
    size_t end = begin + 1;
    while (end < in_rows.size() && same_columns(head, *in_rows[end])) {
      ++end;
    }
    std::vector<duckdb::LogicalType> types;
    std::vector<duckdb::Identifier> names;
    types.reserve(head.size());
    names.reserve(head.size());
    for (const auto& conjunct : head) {
      types.push_back(view_info.types[conjunct.pos]);
      names.push_back(view_info.names[conjunct.pos]);
    }
    auto& allocator = duckdb::Allocator::DefaultAllocator();
    auto collection =
      std::make_unique<duckdb::ColumnDataCollection>(allocator, types);
    duckdb::DataChunk chunk;
    chunk.Initialize(allocator, types);
    for (; begin < end; ++begin) {
      const auto row_idx = chunk.size();
      for (size_t c = 0; c < head.size(); ++c) {
        const auto& value = (*in_rows[begin])[c].value;
        chunk.data[c].SetValue(row_idx, value.type() == types[c]
                                          ? value
                                          : value.DefaultCastAs(types[c]));
      }
      chunk.SetCardinalityUnsafe(row_idx + 1);
      if (chunk.size() == STANDARD_VECTOR_SIZE) {
        collection->Append(chunk);
        chunk.Reset();
      }
    }
    if (chunk.size() != 0) {
      collection->Append(chunk);
    }
    auto values_ref = std::make_unique<duckdb::ColumnDataRef>(
      std::move(collection), std::move(names));
    // The subquery's star expansion qualifies columns by the binding alias;
    // an anonymous ref has none and the binder throws.
    values_ref->alias = duckdb::Identifier{"eq_delete_rows"};
    auto select_node = std::make_unique<duckdb::SelectNode>();
    select_node->select_list.push_back(
      std::make_unique<duckdb::StarExpression>());
    select_node->from_table = std::move(values_ref);
    auto select = std::make_unique<duckdb::SelectStatement>();
    select->node = std::move(select_node);

    std::unique_ptr<duckdb::ParsedExpression> keys;
    if (head.size() == 1) {
      keys = column_ref(head[0].pos);
    } else {
      std::vector<std::unique_ptr<duckdb::ParsedExpression>> parts;
      parts.reserve(head.size());
      for (const auto& conjunct : head) {
        parts.push_back(column_ref(conjunct.pos));
      }
      keys =
        std::make_unique<duckdb::FunctionExpression>("row", std::move(parts));
    }
    auto in_expr = std::make_unique<duckdb::SubqueryExpression>();
    in_expr->GetSubqueryTypeMutable() = duckdb::SubqueryType::ANY;
    in_expr->GetComparisonTypeMutable() = duckdb::ExpressionType::COMPARE_EQUAL;
    in_expr->SubqueryMutable() = std::move(select);
    in_expr->GetChildMutable() = std::move(keys);
    branches.push_back(std::move(in_expr));
  }
  return CombineExprs(duckdb::ExpressionType::CONJUNCTION_OR,
                      std::move(branches));
}

// file_index IN (covered...) -- the pk's flat file half.
std::unique_ptr<duckdb::ParsedExpression> BuildFileScope(
  const std::vector<const IcebergObserve::EqCovered*>& files) {
  std::vector<std::unique_ptr<duckdb::ParsedExpression>> in_children;
  in_children.reserve(files.size() + 1);
  in_children.push_back(std::make_unique<duckdb::ColumnRefExpression>(
    duckdb::Identifier{"file_index"}));
  for (const auto* covered : files) {
    in_children.push_back(duckdb::ConstantExpression::FromValue(
      duckdb::Value::UBIGINT(covered->file_id)));
  }
  return std::make_unique<duckdb::OperatorExpression>(
    duckdb::ExpressionType::COMPARE_IN, std::move(in_children));
}

// False = no road -- the caller demotes the covered files to rescans.
bool RunEqualityRemoves(duckdb::ClientContext& context,
                        ConnectionContext& conn_ctx,
                        const ReindexTarget& target, const Source& src,
                        IcebergObserve& observe,
                        std::vector<std::pair<uint64_t, int64_t>>& dead_rows) {
  const auto& view_info = *target.view_info;
  if (absl::c_any_of(view_info.names, [](const duckdb::Identifier& name) {
        return name == "file_index";
      })) {
    // A real view column shadows the flat pk half the file scope binds by:
    // no eq road, the covered files rescan instead.
    return false;
  }
  std::vector<std::unique_ptr<duckdb::ParsedExpression>> branches;
  for (const auto& group : GroupCoveredFiles(observe)) {
    const auto rows =
      ParseEqRows(group.deletes, observe, src.fast_path, view_info);
    if (rows.empty()) {
      return false;
    }
    branches.push_back(std::make_unique<duckdb::ConjunctionExpression>(
      duckdb::ExpressionType::CONJUNCTION_AND, BuildEqWhere(rows, view_info),
      BuildFileScope(group.files)));
  }
  if (branches.empty()) {
    return true;
  }
  return CollectDeadRows(
    context, conn_ctx, target,
    CombineExprs(duckdb::ExpressionType::CONJUNCTION_OR, std::move(branches)),
    dead_rows);
}

// Every eq-covered file demotes to remove-and-rescan (its masks drop --
// the rescan supersedes them).
void DemoteEqCoveredToRescan(const Source& src, FileDiff& files,
                             IcebergObserve& observe) {
  irs::containers::ReserveMore(files.del_files, observe.eq_covered.size());
  irs::containers::ReserveMore(files.scan, observe.eq_covered.size());
  for (auto& covered : observe.eq_covered) {
    std::erase_if(observe.del_masks, [&](const auto& mask) {
      return mask.file_id == covered.file_id;
    });
    files.del_files.push_back(covered.file_id);
    files.scan.push_back(std::move(covered.live));
  }
  observe.eq_covered.clear();
  // Restore listing order: the pass relies on scan order == assigned-id
  // order.
  irs::containers::FlatHashMap<std::string_view, size_t> listing_pos;
  listing_pos.reserve(src.files.size());
  for (size_t i = 0; i < src.files.size(); ++i) {
    listing_pos.emplace(src.files[i].path, i);
  }
  absl::c_sort(files.scan, [&](const auto& a, const auto& b) {
    return listing_pos.find(a.path)->second < listing_pos.find(b.path)->second;
  });
}

// Old manifest minus dying files, plus fresh ids for the scans: a scan
// file's id is `base + its listing ordinal` (recorded by DiffListing), so
// the pass emits ids as plain `file_index + base`. Ids gap where the
// listing holds unchanged files -- only uniqueness matters. `file_base`
// returns the base for the pass statement.
std::shared_ptr<search::FileManifest> BuildNextManifest(
  const Source& src, const search::FileManifest& manifest, FileDiff& files,
  uint64_t& file_base) {
  auto manifest_next = std::make_shared<search::FileManifest>();
  manifest_next->entries.reserve(manifest.entries.size() + files.scan.size());
  irs::containers::FlatHashSet<uint64_t> dead_ids{files.del_files.begin(),
                                                  files.del_files.end()};
  file_base = 0;
  for (auto& entry : files.renewed) {
    const auto id = entry.file_id;
    if (!dead_ids.contains(id)) {
      manifest_next->entries.emplace(id, std::move(entry));
    }
  }
  for (const auto& [id, entry] : manifest.entries) {
    if (dead_ids.contains(id)) {
      continue;
    }
    file_base = std::max(file_base, id + 1);
    manifest_next->entries.try_emplace(id, entry);
  }
  for (auto& entry : files.scan) {
    entry.file_id += file_base;
    manifest_next->entries.emplace(entry.file_id, entry);
  }
  manifest_next->version = files.version;
  manifest_next->table = src.table;
  return manifest_next;
}

// The three delete kinds, then rescan only the affected files through ONE
// pass into the existing storage; Finalize publishes docs + manifest as
// one flip. The caller holds the reindex claim.
template<typename Observe>
void RunDelta(duckdb::ClientContext& context, ConnectionContext& conn_ctx,
              const ReindexTarget& target, const Source& src, FileDiff& files,
              Observe& observe, const search::FileManifest& manifest) {
  constexpr bool kIceberg = std::is_same_v<Observe, IcebergObserve>;
  std::vector<std::pair<uint64_t, int64_t>> eq_rows;
  if constexpr (kIceberg) {
    // Kind 3 first: a group with no road demotes its covered files into
    // kind 1's input.
    if (!observe.eq_covered.empty() &&
        !RunEqualityRemoves(context, conn_ctx, target, src, observe, eq_rows)) {
      DemoteEqCoveredToRescan(src, files, observe);
    }
  }
  uint64_t file_base = 0;
  auto manifest_next = BuildNextManifest(src, manifest, files, file_base);
  std::vector<IcebergObserve::DeleteMask> masks;
  if constexpr (kIceberg) {
    masks = std::move(observe.del_masks);
  }

  PassConnection pass_conn{context, conn_ctx, target};
  if (files.scan.empty()) {
    // Removes-only tick: no pass, publish directly -- REINDEX returning
    // means the deletions are visible.
    pass_conn.Commit(target, std::move(files.del_files), std::move(masks),
                     std::move(eq_rows), std::move(manifest_next));
    return;
  }

  // Scan road: ONE statement for the whole scan set, bound against the
  // REAL view (the bind hook narrows the leaf's file list, so the reader
  // still applies every delete flavor). The pass commits like an ordinary
  // CREATE INDEX; Finalize publishes manifest_next.
  auto info = std::make_unique<SereneDBCreateIndexInfo>();
  info->source_index = target.index->name;
  info->removed_files = std::move(files.del_files);
  info->removed_masks = std::move(masks);
  info->removed_rows = std::move(eq_rows);
  info->delta_file_base = file_base;
  info->delta_files.reserve(files.scan.size());
  for (const auto& file : files.scan) {
    info->delta_files.push_back(file.path);
  }
  info->manifest = std::move(manifest_next);
  // The narrowed bind would claim a single-file pk: carry the REAL type.
  info->generated_pk_type = src.fast_path.GeneratedPkType();
  pass_conn.RunPass(target, std::move(info));
}

void RunFullRebuild(duckdb::ClientContext& context, ConnectionContext& conn_ctx,
                    const ReindexTarget& target) {
  PassConnection pass_conn{context, conn_ctx, target};
  auto info = std::make_unique<SereneDBCreateIndexInfo>();
  info->source_index = target.index->name;
  pass_conn.RunPass(target, std::move(info));
}

// Diff the listing, then delta or full rebuild. Stat regime diffs on stat
// identity; iceberg diffs against the indexed snapshot's sequence number
// (data files are write-once -- only deletes above the baseline change a
// file) and masks dead rows in place when possible.
template<typename Observe>
ReindexOutcome RunRefresh(duckdb::ClientContext& context,
                          ConnectionContext& conn_ctx,
                          const ReindexTarget& target, const Source& src,
                          const search::FileManifest& manifest,
                          Observe& observe) {
  constexpr bool kIceberg = std::is_same_v<Observe, IcebergObserve>;
  auto files = DiffListing(src, manifest, observe);

  if (files.Empty()) {
    if constexpr (kIceberg) {
      if (files.version != manifest.version || src.table != manifest.table) {
        uint64_t file_base = 0;
        PassConnection{context, conn_ctx, target}.Commit(
          target, {}, {}, {},
          BuildNextManifest(src, manifest, files, file_base));
      }
    }
    return {ReindexAction::UpToDate, files.added, files.changed, files.removed};
  }
  // Delta needs the view's support (recorded at fast-path resolution) and
  // the stored row keys its removals are resolved from (an index without them
  // takes the rebuild road).
  if (src.fast_path.supports_delta &&
      target.index->Config()->pk == catalog::PkColumnKind::Has) {
    RunDelta(context, conn_ctx, target, src, files, observe, manifest);
    return {ReindexAction::Delta, files.added, files.changed, files.removed,
            static_cast<int64_t>(files.scan.size()) - files.added};
  }
  RunFullRebuild(context, conn_ctx, target);
  return {ReindexAction::Rebuild, files.added, files.changed, files.removed,
          static_cast<int64_t>(src.files.size())};
}

// The observe side of the source, resolved against the view's snapshotted
// definition: the fast path, its bind, and the listing identity.
std::optional<Source> ResolveSource(duckdb::ClientContext& context,
                                    const ReindexTarget& target) {
  Source src;
  auto fp = ResolveViewFastPath(
    context,
    duckdb::Catalog::GetCatalog(context, duckdb::Identifier{target.database}),
    *target.view_info, target.view_as_owner,
    catalog::ParseKeyColumns(target.index->options));
  if (!fp) {
    return std::nullopt;
  }
  switch (fp->pk_spec) {
    case PkSpec::FileRowNumber:
    case PkSpec::FileIndexPlusRowNumber:
    case PkSpec::FileOffset:
    case PkSpec::FileIndexPlusOffset:
      break;
    case PkSpec::ExternalPostgresCtid:
    case PkSpec::ExternalColumnKey:
      return std::nullopt;
  }
  if (fp->catalog_ref) {
    auto* ic_catalog = dynamic_cast<duckdb::IcebergCatalog*>(
      duckdb::Catalog::GetCatalogEntry(
        context, duckdb::Identifier{fp->catalog_ref->catalog})
        .get());
    if (!ic_catalog) {
      return std::nullopt;
    }
    if (ic_catalog->attach_options.max_table_staleness_micros.IsValid()) {
      auto schema =
        ic_catalog->GetSchema(ic_catalog->GetCatalogTransaction(context),
                              duckdb::Identifier{fp->catalog_ref->schema},
                              duckdb::OnEntryNotFound::RETURN_NULL);
      if (!schema) {
        return std::nullopt;
      }
      ic_catalog->table_request_cache.Evict(duckdb::IcebergTable::GetTableKey(
        *ic_catalog, schema->Cast<duckdb::IcebergSchemaEntry>().namespace_items,
        fp->catalog_ref->table));
    }
  }
  src.fast_path = std::move(*fp);
  src.bind = std::move(BindFastPathSource(context, src.fast_path)->bind_data);
  if (!src.bind) {
    return std::nullopt;
  }
  auto& mfbd = src.bind->Cast<duckdb::MultiFileBindData>();
  if (!mfbd.file_list) {
    return std::nullopt;
  }
  src.list = mfbd.file_list.get();
  src.iceberg_list = dynamic_cast<duckdb::IcebergMultiFileList*>(src.list);
  if (src.iceberg_list) {
    auto& planner = src.iceberg_list->GetScanPlanner();
    planner.DisableServerSidePlanning();
    if (const auto& info = planner.GetSnapshot(); info.snapshot) {
      src.version = info.snapshot->snapshot_id.value_or(0);
    }
    src.table = TableColumnsOf(src.fast_path, mfbd);
  }
  return src;
}

bool FieldsMoved(const ViewFastPath& fast_path,
                 std::span<const duckdb::MultiFileColumnDefinition> indexed,
                 std::span<const duckdb::MultiFileColumnDefinition> current) {
  const auto same_field = [](const auto& lhs, const auto& rhs) {
    return duckdb::Value::NotDistinctFrom(lhs.identifier, rhs.identifier);
  };
  if (fast_path.projection_columns.empty()) {
    return indexed.size() > current.size() ||
           !absl::c_equal(indexed, current.first(indexed.size()), same_field);
  }
  return absl::c_any_of(indexed, [&](const auto& column) {
    const auto it = absl::c_find_if(current, [&](const auto& candidate) {
      return candidate.name == column.name;
    });
    return it != current.end() && !same_field(*it, column);
  });
}

ReindexOutcome RunPass(duckdb::ClientContext& context,
                       ConnectionContext& conn_ctx, const ReindexTarget& target,
                       const std::shared_ptr<search::Store>& storage) {
  SDB_WAIT_ON_FAILURE("pause_reindex_claimed");
  const auto state = storage->State();
  const auto& manifest = state->manifest;
  std::optional<Source> src;
  if (manifest) {
    src = ResolveSource(context, target);
  }
  // No manifest (external-pk index) or no observable source: full rebuild.
  if (!src) {
    RunFullRebuild(context, conn_ctx, target);
    return {};
  }
  if (manifest->version && manifest->entries.empty() && state->LiveDocs() > 0) {
    RunFullRebuild(context, conn_ctx, target);
    return {};
  }
  const bool same_snapshot = src->version && src->version == manifest->version;
  if (same_snapshot && src->table == manifest->table) {
    // An unmoved pin proves an empty diff (a died pass never advances the
    // manifest version). Most periodic ticks land here.
    return {ReindexAction::UpToDate, 0, 0, 0, 0};
  }
  if (FieldsMoved(src->fast_path, manifest->table.columns,
                  src->table.columns)) {
    RunFullRebuild(context, conn_ctx, target);
    return {};
  }
  if (same_snapshot && !manifest->table.columns.empty()) {
    auto manifest_next = std::make_shared<search::FileManifest>(*manifest);
    manifest_next->table = std::move(src->table);
    PassConnection{context, conn_ctx, target}.Commit(target, {}, {}, {},
                                                     std::move(manifest_next));
    return {ReindexAction::UpToDate, 0, 0, 0, 0};
  }
  src->files = ListSourceFiles(*src->list);
  SDB_PARK_ONCE_ON_FAILURE("pause_reindex_before_pass");
  if (src->iceberg_list) {
    if (manifest->version && src->version &&
        !SnapshotIsAncestor(*src->iceberg_list, manifest->version)) {
      // The indexed snapshot left the table's history: deletes may have
      // been UNDONE, invisible to any seq diff. Only a rebuild converges.
      RunFullRebuild(context, conn_ctx, target);
      return {ReindexAction::Rebuild, 0, 0, 0,
              static_cast<int64_t>(src->files.size())};
    }
    IcebergObserve observe{*src->iceberg_list,
                           src->bind->Cast<duckdb::MultiFileBindData>(),
                           manifest->version};
    return RunRefresh(context, conn_ctx, target, *src, *manifest, observe);
  }
  StatObserve observe{context};
  return RunRefresh(context, conn_ctx, target, *src, *manifest, observe);
}

ReindexOutcome RunClaimed(duckdb::ClientContext& context,
                          ConnectionContext& conn_ctx,
                          const ReindexTarget& target,
                          const std::shared_ptr<search::Store>& storage,
                          bool manual) {
  const auto start = duckdb::Timestamp::GetCurrentTimestamp();
  const auto outcome = RunPass(context, conn_ctx, target, storage);
  const auto& index = *target.index;
  ReindexHistory().Add({.database_oid = index.catalog.GetOid(),
                        .index_oid = index.oid,
                        .catalog = index.catalog.GetName(),
                        .schema = index.ParentSchemaName(),
                        .name = index.name,
                        .manual = manual,
                        .start = start,
                        .finish = duckdb::Timestamp::GetCurrentTimestamp(),
                        .outcome = outcome},
                       ReindexHistorySize(context));
  return outcome;
}

class ReindexSession {
 public:
  ReindexSession(std::string_view user, duckdb::idx_t role_id,
                 std::string_view database, duckdb::idx_t database_id,
                 int32_t backend_pid, ConnectionContext& caller)
    : _system{{.user = user,
               .role = role_id,
               .database = database,
               .database_id = database_id,
               .backend_pid = backend_pid},
              {.forward_to = &caller}} {}

  duckdb::ClientContext& Context() { return *_system.conn->context; }
  ConnectionContext& Conn() { return ConnectionContext::Get(Context()); }
  void Begin() {
    auto& context = Context();
    duckdb::Settings::Set<duckdb::EnableHTTPMetadataCacheSetting>(
      context, duckdb::SetScope::SESSION, duckdb::Value::BOOLEAN(false));
    duckdb::Settings::Set<duckdb::ValidateExternalFileCacheSetting>(
      context, duckdb::SetScope::SESSION, duckdb::Value{"VALIDATE_ALL"});
    _system.conn->BeginTransaction();
  }

 private:
  SystemConnection _system;
};

ReindexOutcome RunReindex(duckdb::ClientContext& context,
                          const std::string& name,
                          std::vector<duckdb::Identifier> schema_path,
                          const std::string& catalog_p) {
  auto& conn_ctx = ConnectionContext::Get(context);
  const auto target =
    ResolveTarget(context, name, std::move(schema_path), catalog_p);
  const auto storage = target.index->Storage();
  if (!storage) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                    ERR_MSG("index \"", name, "\" does not exist"));
  }
  catalog::ThrowIfReadOnly(target.index->catalog, "REINDEX");
  auto& progress = conn_ctx.Progress();
  progress.SetCommand(pg::ProgressCommand::Reindex);
  progress.SetPhase(pg::progress_phase::Reindex::WaitingForReindex);
  pg::ProgressMetrics::Set(progress.relid,
                           static_cast<int64_t>(target.relation_id));
  pg::ProgressMetrics::Set(progress.current_relid,
                           static_cast<int64_t>(target.index->oid));
  const auto claim = storage->ClaimReindex(context);
  progress.SetPhase(pg::progress_phase::Reindex::Refreshing);
  for (uint64_t attempt = 1;; ++attempt) {
    context.InterruptCheck();
    ReindexSession session{conn_ctx.user(),          target.relation_owner,
                           target.database,          target.database_id,
                           conn_ctx.GetBackendPid(), conn_ctx};
    session.Context().config.user_settings = context.config.user_settings;
    session.Begin();
    const auto current = ResolveTarget(session.Context(), target.name,
                                       target.schema_path, target.database);
    if (current.index->Storage() != storage) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                      ERR_MSG("index \"", name, "\" does not exist"));
    }
    try {
      return RunClaimed(session.Context(), session.Conn(), current, storage,
                        conn_ctx.job_depth == 0);
    } catch (const irs::SqlException& ex) {
      if (ex.error().errcode != ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE) {
        throw;
      }
      SDB_DEBUG(SEARCH, "reindex \"", name, "\" attempt ", attempt,
                " retried: ", ex.message());
    }
  }
}

struct ReindexRunsState final : duckdb::GlobalTableFunctionState {
  std::vector<ReindexRun> runs;
  size_t offset = 0;
};

std::unique_ptr<duckdb::FunctionData> ReindexRunsBind(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  const auto add = [&](std::string_view name, duckdb::LogicalType type) {
    names.emplace_back(name);
    return_types.emplace_back(std::move(type));
  };
  add("database_name", duckdb::LogicalType::VARCHAR);
  add("schema_name", duckdb::LogicalType::VARCHAR);
  add("index_name", duckdb::LogicalType::VARCHAR);
  add("trigger", duckdb::LogicalType::VARCHAR);
  add("start_time", duckdb::LogicalType::TIMESTAMP_TZ);
  add("finish_time", duckdb::LogicalType::TIMESTAMP_TZ);
  add("action", duckdb::LogicalType::VARCHAR);
  add("files_added", duckdb::LogicalType::BIGINT);
  add("files_changed", duckdb::LogicalType::BIGINT);
  add("files_removed", duckdb::LogicalType::BIGINT);
  add("files_rescanned", duckdb::LogicalType::BIGINT);
  return nullptr;
}

std::unique_ptr<duckdb::GlobalTableFunctionState> ReindexRunsInit(
  duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input) {
  auto result = std::make_unique<ReindexRunsState>();
  irs::containers::FlatHashMap<duckdb::idx_t, catalog::SereneDBCatalog*>
    databases;
  const auto& role = duckdb::Role(context, input.bound_role);
  const duckdb::CatalogEntryRetriever retriever{context, role};
  for (auto& database :
       duckdb::DatabaseManager::Get(context).GetDatabases(context)) {
    if (catalog::IsSereneDB(database->GetCatalog()) &&
        retriever.Shows(*database)) {
      databases.emplace(
        database->oid,
        &database->GetCatalog().Cast<catalog::SereneDBCatalog>());
    }
  }
  for (auto& run : ReindexHistory().Get(ReindexHistorySize(context))) {
    const auto database = databases.find(run.database_oid);
    if (database == databases.end()) {
      continue;
    }
    if (!role.is_superuser) {
      auto& catalog = *database->second;
      auto index = catalog.FindIn<duckdb::IndexCatalogEntry>(
        catalog.GetCatalogTransaction(context), run.index_oid);
      if (!index || !retriever.Shows(*index)) {
        continue;
      }
    }
    result->runs.emplace_back(std::move(run));
  }
  return result;
}

void ReindexRunsExecute(duckdb::ClientContext& context,
                        duckdb::TableFunctionInput& input,
                        duckdb::DataChunk& output) {
  auto& state = input.global_state->Cast<ReindexRunsState>();
  duckdb::idx_t count = 0;
  while (state.offset < state.runs.size() && count < STANDARD_VECTOR_SIZE) {
    const auto& run = state.runs[state.offset++];
    duckdb::idx_t col = 0;
    output.data[col++].SetValue(count, duckdb::Value{run.catalog});
    output.data[col++].SetValue(count, duckdb::Value{run.schema});
    output.data[col++].SetValue(count, duckdb::Value{run.name});
    output.data[col++].SetValue(count,
                                duckdb::Value{run.manual ? "manual" : "job"});
    output.data[col++].SetValue(
      count, duckdb::Value::TIMESTAMPTZ(duckdb::timestamp_tz_t{run.start}));
    output.data[col++].SetValue(
      count, duckdb::Value::TIMESTAMPTZ(duckdb::timestamp_tz_t{run.finish}));
    output.data[col++].SetValue(count,
                                duckdb::Value{ActionName(run.outcome.action)});
    output.data[col++].SetValue(count,
                                duckdb::Value::BIGINT(run.outcome.files_added));
    output.data[col++].SetValue(
      count, duckdb::Value::BIGINT(run.outcome.files_changed));
    output.data[col++].SetValue(
      count, duckdb::Value::BIGINT(run.outcome.files_removed));
    output.data[col++].SetValue(
      count, duckdb::Value::BIGINT(run.outcome.files_rescanned));
    ++count;
  }
  output.SetCardinalityUnsafe(count);
}

}  // namespace

void NarrowScanToDelta(duckdb::LogicalGet& leaf,
                       const SereneDBCreateIndexInfo& info,
                       duckdb::ProjectionIndex file_index_slot) {
  SDB_ASSERT(leaf.bind_data);
  auto& mfbd = leaf.bind_data->Cast<duckdb::MultiFileBindData>();
  if (const auto* iceberg_list =
        dynamic_cast<const duckdb::IcebergMultiFileList*>(
          mfbd.file_list.get())) {
    const auto& snapshot =
      iceberg_list->GetScanPlanner().GetSnapshot().snapshot;
    const int64_t bound = snapshot ? snapshot->snapshot_id.value_or(0) : 0;
    if (bound != info.manifest->version) {
      ThrowSourceMoved();
    }
  }
  irs::containers::FlatHashMap<std::string_view, uint64_t> id_by_path;
  id_by_path.reserve(info.manifest->entries.size());
  for (const auto& [id, entry] : info.manifest->entries) {
    id_by_path.emplace(entry.path, id);
  }
  const auto files = ListSourceFiles(*mfbd.file_list);
  auto in_expr = std::make_unique<duckdb::BoundOperatorExpression>(
    duckdb::ExpressionType::COMPARE_IN, duckdb::LogicalType::BOOLEAN);
  auto& in_children = in_expr->GetChildrenMutable();
  in_children.push_back(std::make_unique<duckdb::BoundReferenceExpression>(
    duckdb::LogicalType::UBIGINT, 0ULL));
  irs::containers::ReserveMore(in_children, info.delta_files.size());
  for (const auto& path : info.delta_files) {
    const auto it = id_by_path.find(path);
    SDB_ASSERT(it != id_by_path.end() && it->second >= info.delta_file_base);
    const auto ordinal = it->second - info.delta_file_base;
    if (ordinal >= files.size() || files[ordinal].path != path) {
      ThrowSourceMoved();
    }
    in_children.push_back(std::make_unique<duckdb::BoundConstantExpression>(
      duckdb::Value::UBIGINT(ordinal)));
  }
  // First-file stats don't describe the narrowed scan; without this the
  // optimizer folds partial-index predicates from them.
  mfbd.initial_reader.reset();
  leaf.table_filters.PushFilter(
    file_index_slot,
    std::make_unique<duckdb::ExpressionFilter>(std::move(in_expr)));
}

void AddDeltaFileBase(duckdb::Binder& binder, duckdb::LogicalProjection& proj,
                      duckdb::ProjectionIndex file_index_slot,
                      uint64_t delta_file_base) {
  auto& slot = proj.expressions[file_index_slot.GetIndex()];
  std::vector<std::unique_ptr<duckdb::Expression>> args;
  args.emplace_back(std::move(slot));
  args.emplace_back(std::make_unique<duckdb::BoundConstantExpression>(
    duckdb::Value::UBIGINT(delta_file_base)));
  duckdb::FunctionBinder function_binder{binder};
  duckdb::ErrorData error;
  slot = function_binder.BindScalarFunction(duckdb::Identifier{DEFAULT_SCHEMA},
                                            duckdb::Identifier{"+"},
                                            std::move(args), error, true);
  SDB_ASSERT(slot, error.Message());
}

void Reindex(duckdb::ClientContext& context, duckdb::Catalog& database,
             const duckdb::QualifiedName& index) {
  const auto& parts = index.Path();
  std::vector<duckdb::Identifier> schema_path;
  for (size_t i = 1; i + 1 < parts.size(); ++i) {
    if (!parts[i].empty()) {
      schema_path.push_back(parts[i]);
    }
  }
  RunReindex(context, index.Name().GetIdentifierName(), std::move(schema_path),
             database.GetName().GetIdentifierName());
}

void RegisterReindexFunction(duckdb::DatabaseInstance& db) {
  duckdb::BuiltinFunctions loader(db);
  loader.AddFunction(duckdb::TableFunction{"sdb_reindex_runs",
                                           {},
                                           ReindexRunsExecute,
                                           ReindexRunsBind,
                                           ReindexRunsInit});
}

}  // namespace sdb::connector
