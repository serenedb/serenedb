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

#include "server/storage/vacuum.hpp"

#include <absl/functional/function_ref.h>
#include <absl/strings/str_cat.h>

#include "server/catalog/catalog.hpp"
#include "server/catalog/entry/index.hpp"
#include "server/catalog/entry/schema.hpp"
#include "server/catalog/entry/table.hpp"
#include "server/catalog/entry_retriever.hpp"
#include "server/catalog/permissions.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "server/storage/merge_executor.hpp"
#include "server/database/attached_database.hpp"
#include "server/parser/parsed_data/vacuum_info.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/index/compaction_policy.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/session/settings/read.hpp"
#include "iresearch/utils/system_compiler.hpp"

#include "server/catalog/store/catalog.hpp"
#include "server/catalog/entry/inverted_index.hpp"
#include "server/catalog/entry/search_table.hpp"
#include "server/catalog/system/oids.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/settings/config.hpp"
#include "server/storage/engine.hpp"
#include "server/storage/store.hpp"

namespace sdb::connector {
namespace {

void CompactInvertedStorage(
  search::Store& inverted,
  const std::shared_ptr<const irs::IndexFieldOptions>& field_options,
  duckdb::ClientContext& context, pg::ProgressMetrics& progress) {
  static const auto kPolicy = irs::index_utils::MakePolicy(
    irs::index_utils::CompactionCount{std::numeric_limits<size_t>::max()});
  const irs::MergeProgress tick = [&context, &progress] {
    pg::ProgressMetrics::Add(progress.step, 1);
    return !context.InterruptPending();
  };
  const auto merge = search::MergeWorkersOf(context);
  const auto workers =
    search::GetSearchEngine().BackgroundWorkers(merge.threads);

  for (size_t pass = 0; pass < 8; ++pass) {
    bool empty_compaction = false;
    bool contended = false;
    const irs::CompactionPolicy policy =
      [&contended](irs::Compaction& candidates,
                   std::span<const irs::SegmentView> reader,
                   const irs::CompactingSegments& busy) {
        for (size_t i = 0; i < reader.size() && !contended; ++i) {
          contended = busy.contains(reader[i].Base().Id());
        }
        kPolicy(candidates, reader, busy);
      };
    // The merge encodes against the index definition the step captured, which
    // the step holds for the whole call.
    const auto res = inverted
                       .CompactUnsafe(policy, tick, empty_compaction,
                                      field_options, workers, merge)
                       .res;
    context.InterruptCheck();
    if (!res.ok()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("compact_index: compaction failed: ", res.message()));
    }
    if (contended) {
      inverted.AwaitMerges(context);
      continue;
    }
    if (empty_compaction) {
      break;
    }
  }
}

struct InvertedStep {
  std::shared_ptr<search::Store> storage;
  // Owned for the whole pass, not aliased into the index: a concurrent DROP
  // INDEX destroys the bound index, and a merge that started against this
  // encoding has to finish against it.
  std::shared_ptr<const irs::IndexFieldOptions> field_options;
  std::shared_ptr<search::Store> search_data;
  std::string name;
};

// Every base table and view of `database`, or of one schema of it when `schema`
// is set.
std::vector<std::reference_wrapper<duckdb::CatalogEntry>>
CollectMaintainTargets(
  duckdb::ClientContext& context, duckdb::Catalog& database,
  duckdb::optional_ptr<duckdb::SchemaCatalogEntry> schema) {
  std::vector<std::reference_wrapper<duckdb::CatalogEntry>> out;
  const duckdb::CatalogEntryRetriever retriever{context};
  const auto collect = [&](duckdb::SchemaCatalogEntry& tables) {
    const auto view = retriever.View(tables);
    tables.Scan(context, duckdb::CatalogType::TABLE_ENTRY,
                [&](duckdb::CatalogEntry& entry) {
                  if ((entry.type != duckdb::CatalogType::TABLE_ENTRY &&
                       entry.type != duckdb::CatalogType::VIEW_ENTRY) ||
                      entry.internal || !retriever.Shows(entry, view)) {
                    return;
                  }
                  out.emplace_back(entry);
                });
  };
  if (schema) {
    collect(*schema);
    return out;
  }
  for (auto& schema_ref : database.GetSchemas(context)) {
    collect(schema_ref.get());
  }
  return out;
}

void CollectInvertedSteps(duckdb::ClientContext& context,
                          const duckdb::CatalogEntry& relation,
                          std::vector<InvertedStep>& steps) {
  relation.ParentSchema(context).Scan(
    context, duckdb::CatalogType::INDEX_ENTRY,
    [&](duckdb::CatalogEntry& entry) {
      auto& index = entry.Cast<duckdb::IndexCatalogEntry>();
      if (!catalog::IsInvertedIndex(index) || index.table_oid != relation.oid) {
        return;
      }
      const auto& inverted = index.Cast<catalog::InvertedIndexEntry>();
      if (inverted.Storage()) {
        steps.emplace_back(inverted.Storage(), inverted.Config(), nullptr,
                           index.name.GetIdentifierName());
      }
    });
  if (const auto* search =
        dynamic_cast<const catalog::SearchTableEntry*>(&relation)) {
    steps.emplace_back(nullptr, nullptr, search->Storage(),
                       relation.name.GetIdentifierName());
  }
}

bool MayMaintain(ConnectionContext& conn_ctx,
                 const duckdb::CatalogEntry& relation, std::string_view name,
                 std::string_view verb) {
  if (duckdb::Check<duckdb::AclMode::Maintain>(conn_ctx, duckdb::Role(conn_ctx),
                                               relation)) {
    return true;
  }
  conn_ctx.AddNotice(SQL_ERROR_DATA(
    ERR_CODE(ERRCODE_WARNING),
    ERR_MSG("permission denied to ", verb, " \"", name, "\", skipping it")));
  return false;
}

void ForEachRelation(duckdb::ClientContext& context, duckdb::Catalog& database,
                     duckdb::VacuumScope scope,
                     duckdb::optional_ptr<duckdb::CatalogEntry> target,
                     absl::FunctionRef<void(duckdb::CatalogEntry&)> visit) {
  auto walk = [&](duckdb::optional_ptr<duckdb::SchemaCatalogEntry> schema) {
    for (duckdb::CatalogEntry& relation :
         CollectMaintainTargets(context, database, schema)) {
      visit(relation);
    }
  };

  switch (scope) {
    case duckdb::VacuumScope::TABLE:
      visit(*target);
      break;
    case duckdb::VacuumScope::SCHEMA:
      walk(&target->Cast<duckdb::SchemaCatalogEntry>());
      break;
    case duckdb::VacuumScope::DATABASE:
    case duckdb::VacuumScope::ALL:
      walk(nullptr);
      break;
    case duckdb::VacuumScope::INDEX:
      SDB_UNREACHABLE();
  }
}

void DispatchStores(duckdb::ClientContext& context, ConnectionContext& conn_ctx,
                    duckdb::Catalog& database,
                    const duckdb::VacuumOptions& options,
                    duckdb::optional_ptr<duckdb::CatalogEntry> target,
                    pg::ProgressMetrics& progress) {
  std::vector<InvertedStep> steps;

  const auto action = options.maintenance;
  const std::string_view verb =
    action == duckdb::VacuumMaintenance::FLUSH     ? "flush"
    : action == duckdb::VacuumMaintenance::COMPACT ? "compact"
                                                   : "pack";
  if (options.scope == duckdb::VacuumScope::INDEX) {
    auto& index = target->Cast<duckdb::IndexCatalogEntry>();
    const auto* inverted =
      dynamic_cast<const catalog::InvertedIndexEntry*>(&index);
    const auto relation =
      inverted ? index.GetRelation(index.catalog.GetCatalogTransaction(context))
               : nullptr;
    if (!relation || (!inverted->Storage() && !inverted->SearchStore())) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                      ERR_MSG("relation \"", index.name.GetIdentifierName(),
                              "\" does not exist"));
    }
    if (!MayMaintain(conn_ctx, *relation, index.name.GetIdentifierName(),
                     verb)) {
      return;
    }
    if (inverted->Storage()) {
      steps.emplace_back(inverted->Storage(), inverted->Config(), nullptr,
                         index.name.GetIdentifierName());
    } else {
      steps.emplace_back(nullptr, nullptr, inverted->SearchStore(),
                         index.name.GetIdentifierName());
    }
  } else {
    ForEachRelation(
      context, database, options.scope, target,
      [&](duckdb::CatalogEntry& relation) {
        const auto& name = relation.name.GetIdentifierName();
        if (action == duckdb::VacuumMaintenance::PACK &&
            !relation.ParentCatalog().InMemory()) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
            ERR_MSG("\"", name, "\" is not an in-memory table"),
            ERR_DETAIL("VACUUM (PACK_TABLE) applies to temporary tables."));
        }
        const auto collected = steps.size();
        CollectInvertedSteps(context, relation, steps);
        const bool indexed = steps.size() != collected;
        if ((indexed || relation.type == duckdb::CatalogType::TABLE_ENTRY) &&
            !MayMaintain(conn_ctx, relation, name, verb)) {
          steps.resize(collected);
        }
      });
  }

  pg::ProgressMetrics::Set(progress.items_total,
                           static_cast<int64_t>(steps.size()));
  progress.SetPhase(pg::progress_phase::Vacuum::VacuumingIndexes);
  for (auto& step : steps) {
    context.InterruptCheck();
    if (action == duckdb::VacuumMaintenance::FLUSH) {
      if (step.search_data) {
        step.search_data->Settle();
      }
    } else if (action == duckdb::VacuumMaintenance::PACK) {
      step.search_data->Pack();
    } else if (step.storage) {
      CompactInvertedStorage(*step.storage, step.field_options, context,
                             progress);
    } else if (const auto& search = step.search_data) {
      const auto status = search->VacuumCompact(
        context, irs::GetIntSetting(context, "sdb_compact_target_segments"));
      if (!status.ok()) {
        context.InterruptCheck();
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("failed to compact table \"", step.name,
                                "\": ", status.message()));
      }
    }
    pg::ProgressMetrics::Add(progress.items_processed, 1);
    for (const auto* store : {step.storage.get(), step.search_data.get()}) {
      if (store) {
        store->AwaitStorage();
      }
    }
    SDB_WAIT_ON_FAILURE("pause_vacuum_mid_walk");
  }
}

}  // namespace

void Vacuum(duckdb::ClientContext& context, duckdb::Catalog& database,
            const duckdb::VacuumOptions& options,
            duckdb::optional_ptr<duckdb::CatalogEntry> target) {
  if (options.scope == duckdb::VacuumScope::ALL) {
    if (database.GetAttached().IsReadOnly()) {
      return;
    }
  } else {
    catalog::ThrowIfReadOnly(
      database, "VACUUM (",
      duckdb::VacuumMaintenanceOption(options.maintenance, options.scope), ")");
  }
  auto& conn_ctx = ConnectionContext::Get(context);
  auto& progress = conn_ctx.Progress();
  progress.SetCommand(pg::ProgressCommand::Vacuum);
  progress.SetPhase(pg::progress_phase::Vacuum::Initializing);
  pg::ProgressMetrics::Set(
    progress.relid,
    static_cast<int64_t>(options.scope == duckdb::VacuumScope::TABLE
                           ? target->oid
                           : irs::pg::kInvalidOid));
  DispatchStores(context, conn_ctx, database, options, target, progress);
}

}  // namespace sdb::connector
